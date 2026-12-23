package brokerkit

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

func waitForSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	waitSignal(t, signal, 2*time.Second, what)
}

func assertReturns(t *testing.T, done <-chan error, what string) error {
	t.Helper()
	return waitCh(t, done, time.Second, what)
}

type admissionProducer struct {
	stubProducer
	firstCloseErr error
	closed        atomic.Bool
}

func (p *admissionProducer) Close(ctx context.Context) error {
	_ = p.stubProducer.Close(ctx)
	if p.closes() == 1 && p.firstCloseErr != nil {
		return p.firstCloseErr
	}
	p.closed.Store(true)
	return nil
}

func (p *admissionProducer) counts() (publish, closes int) {
	return len(p.published()), p.closes()
}

func newAdmissionClient(t *testing.T, conn *stubConn, opts ...Option) *Client {
	t.Helper()
	client, err := New(context.Background(), testClientConfig(t), append([]Option{WithDriver(&stubDriver{name: "producer-admission-test", conn: conn})}, opts...)...)
	require.NoError(t, err)
	return client
}

func TestPublishProducerBuildAdmission(t *testing.T) {
	t.Run("does not hold client lock", func(t *testing.T) {
		buildStarted, buildRelease := make(chan struct{}), make(chan struct{})
		built := &admissionProducer{}
		var once sync.Once
		conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
			once.Do(func() { close(buildStarted) })
			<-buildRelease
			return built, nil
		}}
		client := newAdmissionClient(t, conn)
		publishDone, finished := make(chan error, 1), make(chan struct{})
		var relOnce sync.Once
		release := func() { relOnce.Do(func() { close(buildRelease) }) }
		t.Cleanup(func() {
			release()
			waitSignal(t, finished, time.Second, "publish cleanup")
			_ = client.Close(context.Background())
		})
		go func() {
			defer close(finished)
			publishDone <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
		}()
		waitForSignal(t, buildStarted, "producer construction")
		healthDone, closeDone, limitsDone := make(chan error, 1), make(chan error, 1), make(chan struct{})
		go func() { healthDone <- client.Health(context.Background()) }()
		require.NoError(t, waitCh(t, healthDone, time.Second, "Health"))
		go func() { _ = client.Limits(); close(limitsDone) }()
		waitSignal(t, limitsDone, time.Second, "Limits")
		go func() { closeDone <- client.Close(context.Background()) }()
		require.NoError(t, waitCh(t, closeDone, time.Second, "Close"))
		release()
		require.Error(t, waitCh(t, publishDone, time.Second, "publish"))
		p, cl := built.counts()
		require.Equal(t, [2]int{0, 1}, [2]int{p, cl})
	})
	t.Run("concurrent first publishes install one and close loser", func(t *testing.T) {
		for _, batch := range []bool{false, true} {
			name := "single"
			if batch {
				name = "batch"
			}
			t.Run(name, func(t *testing.T) {
				built, release := make(chan struct{}, 2), make(chan struct{})
				var producers []*admissionProducer
				var mu sync.Mutex
				conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
					p := &admissionProducer{}
					mu.Lock()
					producers = append(producers, p)
					mu.Unlock()
					built <- struct{}{}
					<-release
					return p, nil
				}}
				client := newAdmissionClient(t, conn)
				results := make(chan error, 2)
				var relOnce sync.Once
				releaseBuild := func() { relOnce.Do(func() { close(release) }) }
				var wg sync.WaitGroup
				t.Cleanup(func() {
					releaseBuild()
					done := make(chan struct{})
					go func() { wg.Wait(); close(done) }()
					waitSignal(t, done, time.Second, "publishers cleanup")
					_ = client.Close(context.Background())
				})
				for range 2 {
					wg.Go(func() {
						if batch {
							res, err := client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "c"}})
							if err == nil && (len(res.Results) != 1 || res.Results[0].ID == "") {
								err = errors.New("bad batch result")
							}
							results <- err
						} else {
							results <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
						}
					})
				}
				waitForSignal(t, built, "first build")
				waitForSignal(t, built, "second build")
				releaseBuild()
				require.NoError(t, waitCh(t, results, time.Second, "first"))
				require.NoError(t, waitCh(t, results, time.Second, "second"))
				require.Len(t, conn.producers(), 2)
				client.mu.Lock()
				winner := client.producerHandle.(*admissionProducer)
				client.mu.Unlock()
				for _, p := range producers {
					pub, cl := p.counts()
					if p == winner {
						require.Equal(t, [2]int{2, 0}, [2]int{pub, cl})
					} else {
						require.Equal(t, [2]int{0, 1}, [2]int{pub, cl})
					}
				}
				if !batch {
					require.NoError(t, publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"}))
					require.Len(t, conn.producers(), 2)
					pub, cl := winner.counts()
					require.Equal(t, [2]int{3, 0}, [2]int{pub, cl})
				}
			})
		}
	})
	t.Run("rejects producer when close or epoch swap wins", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			swap      bool
			wantErr   string
			transient bool
		}{
			{"close wins", false, "brokerkit: client is closed", false},
			{"retired connection", true, "reconnecting", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				built := &admissionProducer{}
				var client *Client
				conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
					if tc.swap {
						client.mu.Lock()
						client.current = currentConnection{conn: &stubConn{}, epoch: client.current.epoch + 1}
						client.mu.Unlock()
					} else {
						setClientLifecycle(client, lifecycle.Closed)
					}
					return built, nil
				}}
				client = newAdmissionClient(t, conn)
				defer func() { _ = client.Close(context.Background()) }()
				err := publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
				require.ErrorContains(t, err, tc.wantErr)
				if tc.transient {
					k, ok := driver.Classify(err)
					require.True(t, ok && k == driver.KindTransient)
				}
				p, cl := built.counts()
				require.Equal(t, [2]int{0, 1}, [2]int{p, cl})
			})
		}
	})
}

func TestPublishBatchAdmission(t *testing.T) {
	t.Run("creates producer and returns IDs", func(t *testing.T) {
		built := &admissionProducer{}
		conn := &stubConn{producer: &stubProducer{}}
		conn.onProducer = func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return built, nil }
		client := newAdmissionClient(t, conn)
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		res, err := client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "1"}, {EventType: "orders.created", Payload: "2"}})
		require.NoError(t, err)
		require.Len(t, res.Results, 2)
		for _, m := range res.Results {
			require.NotEmpty(t, m.ID)
			require.NoError(t, m.Err)
		}
		p, cl := built.counts()
		require.Equal(t, [2]int{1, 0}, [2]int{p, cl})
		require.Len(t, conn.producers(), 1)
	})
	t.Run("build does not hold lock and rejects stale epoch", func(t *testing.T) {
		for _, stale := range []bool{false, true} {
			name := "live"
			if stale {
				name = "stale"
			}
			t.Run(name, func(t *testing.T) {
				built := &admissionProducer{}
				started, release := make(chan struct{}), make(chan struct{})
				var sOnce, rOnce sync.Once
				rel := func() { rOnce.Do(func() { close(release) }) }
				conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
					sOnce.Do(func() { close(started) })
					<-release
					return built, nil
				}}
				client := newAdmissionClient(t, conn)
				t.Cleanup(func() { rel(); _ = client.Close(context.Background()) })
				type resp struct {
					r   BatchResult
					err error
				}
				done := make(chan resp, 1)
				go func() {
					r, err := client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "x"}})
					done <- resp{r, err}
				}()
				waitForSignal(t, started, "batch build")
				healthDone := make(chan error, 1)
				go func() { healthDone <- client.Health(context.Background()) }()
				require.NoError(t, waitCh(t, healthDone, time.Second, "Health"))
				if stale {
					client.mu.Lock()
					client.current = currentConnection{conn: &stubConn{}, epoch: client.current.epoch + 1}
					client.mu.Unlock()
				}
				rel()
				got := waitCh(t, done, time.Second, "PublishBatch")
				if stale {
					require.ErrorContains(t, got.err, "reconnecting")
					k, ok := driver.Classify(got.err)
					require.True(t, ok && k == driver.KindTransient)
					require.Equal(t, []MessageResult{{}}, got.r.Results)
					p, cl := built.counts()
					require.Equal(t, [2]int{0, 1}, [2]int{p, cl})
				} else {
					require.NoError(t, got.err)
					p, cl := built.counts()
					require.Equal(t, [2]int{1, 0}, [2]int{p, cl})
				}
			})
		}
	})
	t.Run("rejects reconnect in flight and preserves closed and stored errors", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(400, 0))
		recorded := &recordingClock{Fake: fake}
		client := newReconnectTestClient(t, &reconnectTestDriver{created: make(chan *reconnectTestConsumer, 1)}, recorded, 0)
		client.reconnectRandom = func() float64 { return 1 }
		require.NoError(t, client.requestReconnect(errors.New("batch reconnect"), 0))
		waitReconnectCondition(t, func() bool { return recorded.sleepCount() == 1 })
		res, err := client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "r"}})
		require.ErrorIs(t, err, errClientReconnecting)
		require.Equal(t, []MessageResult{{}}, res.Results)
		fake.BlockUntil(1)
		fake.Advance(500 * time.Millisecond)
		waitReconnectCondition(t, func() bool { return !client.isReconnecting() })
		require.NoError(t, client.Health(context.Background()))

		setClientLifecycle(client, lifecycle.Aborted)
		res, err = client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "c"}})
		require.ErrorContains(t, err, "client is closed")
		require.Equal(t, []MessageResult{{}}, res.Results)

		setClientLifecycle(client, lifecycle.Ready)
		storedErr := errors.New("stored reconnect failure")
		client.mu.Lock()
		client.reconnectErr = storedErr
		client.mu.Unlock()
		res, err = client.Publisher().PublishBatch(context.Background(), []Message{{EventType: "orders.created", Payload: "e"}})
		require.ErrorIs(t, err, storedErr)
		require.Equal(t, []MessageResult{{}}, res.Results)
	})
}

func TestDiscardedProducerRetirements(t *testing.T) {
	t.Run("returns after close timeout", func(t *testing.T) {
		fake := clock.NewFake(time.Unix(0, 0))
		started, release := make(chan struct{}), make(chan struct{})
		built := &admissionProducer{}
		built.onClose = func(context.Context) error { close(started); <-release; return nil }
		var client *Client
		conn := &stubConn{onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
			setClientLifecycle(client, lifecycle.Closed)
			return built, nil
		}}
		cfg := testClientConfig(t)
		cfg.Lifecycle.CloseTimeout = time.Second
		var err error
		client, err = New(context.Background(), cfg, WithDriver(&stubDriver{conn: conn}), withClock(fake))
		require.NoError(t, err)
		done, finished := make(chan error, 1), make(chan struct{})
		t.Cleanup(func() {
			close(release)
			waitForSignal(t, finished, "caller cleanup")
			_ = client.Close(context.Background())
		})
		go func() {
			defer close(finished)
			done <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
		}()
		waitForSignal(t, started, "discarded producer close")
		waitUntil(t, time.Second, func() bool {
			if fake.NumWaiters() > 0 {
				fake.Advance(cfg.Lifecycle.CloseTimeout + time.Nanosecond)
			}
			select {
			case err := <-done:
				require.EqualError(t, err, "brokerkit: client is closed")
				return true
			default:
				return false
			}
		})
		p, cl := built.counts()
		require.Equal(t, [2]int{0, 1}, [2]int{p, cl})
	})
	t.Run("failure retried before connection close", func(t *testing.T) {
		closeErr := errors.New("discarded producer first close failed")
		producers := []*admissionProducer{{firstCloseErr: closeErr}, {firstCloseErr: closeErr}}
		built, release := make(chan struct{}, 2), make(chan struct{})
		var relOnce sync.Once
		rel := func() { relOnce.Do(func() { close(release) }) }
		t.Cleanup(rel)
		var calls atomic.Int32
		conn := &stubConn{
			onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) {
				i := calls.Add(1) - 1
				built <- struct{}{}
				<-release
				return producers[i], nil
			},
			onClose: func(context.Context) error {
				for _, p := range producers {
					if !p.closed.Load() {
						return driver.ErrResourcesOutstanding
					}
				}
				return nil
			},
		}
		client := newAdmissionClient(t, conn, withClock(clock.NewFake(time.Unix(950, 0))))
		results := make(chan error, 2)
		var wg sync.WaitGroup
		t.Cleanup(func() {
			rel()
			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			waitForSignal(t, done, "publishes cleanup")
			_ = client.Close(context.Background())
		})
		for range 2 {
			wg.Go(func() {
				results <- publishMessages(client, context.Background(), driver.OutboundMessage{Destination: "orders.created"})
			})
		}
		waitForSignal(t, built, "first build")
		waitForSignal(t, built, "second build")
		rel()
		require.NoError(t, waitCh(t, results, time.Second, "first"))
		require.NoError(t, waitCh(t, results, time.Second, "second"))
		var loser, winner *admissionProducer
		for _, p := range producers {
			pub, cl := p.counts()
			if pub == 0 && cl == 1 {
				loser = p
			} else if pub == 2 && cl == 0 {
				winner = p
			}
		}
		require.NotNil(t, loser)
		require.NotNil(t, winner)
		// Only the discarded producer may fail its close, so a failure below means its ownership
		// was lost.
		winner.firstCloseErr = nil
		require.NoError(t, client.Close(context.Background()))
		require.Equal(t, 2, loser.closes())
		require.Equal(t, 1, conn.closes())
		require.True(t, loser.closed.Load() && winner.closed.Load())
	})
	t.Run("during draining retries before conn close", func(t *testing.T) {
		discarded := &admissionProducer{firstCloseErr: errors.New("discarded producer close failed")}
		conn := &stubConn{onClose: func(context.Context) error {
			if !discarded.closed.Load() {
				return driver.ErrResourcesOutstanding
			}
			return nil
		}}
		logs := newLevelRecorder()
		client := newAdmissionClient(t, conn, withClock(clock.NewFake(time.Unix(960, 0))), WithLogger(slog.New(logs)))
		client.mu.Lock()
		_ = client.lifecycle.Transition(lifecycle.Draining)
		client.producerTeardown = true
		client.mu.Unlock()
		closeDiscardedProducer(client, discarded, 1, context.Background())
		require.Len(t, recordsWithMessage(logs.snapshot(), "brokerkit discarded producer close failed"), 1)
		client.mu.Lock()
		require.Len(t, client.retirements, 1)
		client.mu.Unlock()
		require.NoError(t, client.closeConnection(context.Background(), conn, nil))
		require.Equal(t, 2, discarded.closes())
		require.True(t, discarded.closed.Load())
		require.Equal(t, 1, conn.closes())
	})
	t.Run("during conn close does not orphan retirement", func(t *testing.T) {
		discarded := &admissionProducer{}
		client := newAdmissionClient(t, &stubConn{}, withClock(clock.NewFake(time.Unix(961, 0))))
		t.Cleanup(func() { _ = client.Close(context.Background()) })
		client.mu.Lock()
		_ = client.lifecycle.Transition(lifecycle.Draining)
		client.producerTeardown = true
		client.connCloseWait = make(chan error)
		client.mu.Unlock()
		closeDiscardedProducer(client, discarded, 1, context.Background())
		client.mu.Lock()
		re := len(client.retirements)
		client.connCloseWait = nil
		_ = client.lifecycle.Transition(lifecycle.Aborted)
		client.mu.Unlock()
		require.Zero(t, re)
		require.True(t, discarded.closed.Load())
	})
}
