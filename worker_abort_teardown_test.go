package brokerkit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
	"github.com/bktrung/brokerkit/internal/lifecycle"
)

type abortTeardownConsumer struct {
	messages chan driver.InboundMessage
	errors   chan error
	opened   chan struct{}
	released chan struct{}

	mu                   sync.Mutex
	stopErr              error
	releaseErr           error
	stopCalls            int
	releaseCalls         int
	stopUntilContextDone bool
	// A refused release leaves the consumer on the connection.
	releaseRefusals         int
	releaseUntilContextDone int
	releaseOnce             sync.Once
	openedOnce              sync.Once
}

var errAbortTeardownReleaseRefused = errors.New("consumer release refused")

func newAbortTeardownConsumer(stopErr, releaseErr error) *abortTeardownConsumer {
	return &abortTeardownConsumer{
		messages:   make(chan driver.InboundMessage, 1),
		errors:     make(chan error, 1),
		opened:     make(chan struct{}),
		released:   make(chan struct{}),
		stopErr:    stopErr,
		releaseErr: releaseErr,
	}
}

func (c *abortTeardownConsumer) Messages() <-chan driver.InboundMessage { return c.messages }
func (c *abortTeardownConsumer) Errors() <-chan error                   { return c.errors }
func (*abortTeardownConsumer) Pause(...string) error                    { return nil }
func (*abortTeardownConsumer) Resume(...string) error                   { return nil }
func (*abortTeardownConsumer) Drain(context.Context) error              { return nil }
func (*abortTeardownConsumer) Lag(context.Context) (map[string]int64, error) {
	return nil, driver.ErrUnsupported
}

func (c *abortTeardownConsumer) Stop(ctx context.Context) error {
	c.mu.Lock()
	c.stopCalls++
	waitCtx, stopErr := c.stopUntilContextDone, c.stopErr
	c.mu.Unlock()
	if waitCtx {
		<-ctx.Done()
		return ctx.Err()
	}
	return stopErr
}

func (c *abortTeardownConsumer) Release(ctx context.Context) error {
	c.mu.Lock()
	c.releaseCalls++
	err := c.releaseErr
	refused := c.releaseRefusals > 0
	if refused {
		c.releaseRefusals--
	}
	waitCtx := c.releaseUntilContextDone > 0
	if waitCtx {
		c.releaseUntilContextDone--
	}
	c.mu.Unlock()
	if waitCtx {
		<-ctx.Done()
		return ctx.Err()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if refused {
		if err == nil {
			err = errAbortTeardownReleaseRefused
		}
		return err
	}
	c.releaseOnce.Do(func() {
		close(c.released)
		close(c.messages)
		close(c.errors)
	})
	return err
}

func (c *abortTeardownConsumer) calls() (stop, release int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopCalls, c.releaseCalls
}

func newAbortTeardownClient(t *testing.T, consumer *abortTeardownConsumer, openGate chan struct{}, cfg Config, opts ...Option) *Client {
	t.Helper()
	conn := &stubConn{
		info:  driver.BrokerInfo{Kind: "test"},
		admin: &stubAdmin{},
		onConsume: func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) {
			consumer.openedOnce.Do(func() { close(consumer.opened) })
			if openGate != nil {
				<-openGate
			}
			return consumer, nil
		},
		onClose: func(context.Context) error {
			select {
			case <-consumer.released:
				return nil
			default:
				return fmt.Errorf("connection still carries a consumer: %w", driver.ErrResourcesOutstanding)
			}
		},
	}
	client, err := New(context.Background(), cfg, append([]Option{WithDriver(&stubDriver{name: "abort-test", conn: conn})}, opts...)...)
	require.NoError(t, err)
	return client
}

func abortTeardownSub() Subscription {
	return Subscription{
		Name:           "orders",
		Topics:         []string{"orders.created"},
		Concurrency:    1,
		Prefetch:       1,
		Priorities:     []Priority{PriorityMedium},
		Retry:          RetryConfig{MaxAttempts: 1},
		HandlerTimeout: time.Millisecond,
	}
}

func outstandingStopError(count int) error {
	return &driver.Error{
		Driver: "abort-test",
		Op:     "stop",
		K:      driver.KindFatal,
		Err:    fmt.Errorf("%w: %d outstanding messages", driver.ErrResourcesOutstanding, count),
	}
}

func TestAbandonedReleaseIsBoundedByCloseTimeout(t *testing.T) {
	fake := clock.NewFake(time.Unix(950, 0))
	consumer := newAbortTeardownConsumer(nil, nil)
	consumer.releaseUntilContextDone = 1
	cfg := testClientConfig(t)
	cfg.Lifecycle.CloseTimeout = 5 * time.Second
	client := newAbortTeardownClient(t, consumer, nil, cfg, withClock(fake))
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	runner := &Runner{client: client, consumer: consumer, consumerEpoch: 1, lifecycle: lifecycle.New()}

	abandoned := make(chan error, 1)
	go func() { abandoned <- runner.abandonForReconnect(context.Background()) }()
	waitUntil(t, time.Second, func() bool { _, rel := consumer.calls(); return rel == 1 })
	waitUntil(t, time.Second, func() bool { return fake.NumWaiters() >= 1 })
	fake.Advance(cfg.Lifecycle.CloseTimeout)
	require.ErrorIs(t, waitCh(t, abandoned, time.Second, "abandonForReconnect"), context.DeadlineExceeded)
}

// TestCloseRetriesAConsumerReleaseThatFailed pins that a consumer whose Release failed stays with
// the client. Otherwise every later Close would fail with outstanding resources and nothing left to
// release. The first Close reports the refused release and the second retries it.
func TestCloseRetriesAConsumerReleaseThatFailed(t *testing.T) {
	consumer := newAbortTeardownConsumer(outstandingStopError(1), nil)
	consumer.releaseRefusals = 1
	cfg := testClientConfig(t)
	cfg.Lifecycle.DrainTimeout = 20 * time.Millisecond
	cfg.Lifecycle.HandlerGrace = 0
	cfg.Lifecycle.CloseTimeout = time.Second
	client := newAbortTeardownClient(t, consumer, nil, cfg)
	runner, err := client.Subscribe(context.Background(), abortTeardownSub())
	require.NoError(t, err)
	runCtx, cancelRun := context.WithCancel(context.Background())
	t.Cleanup(func() { cancelRun(); _ = client.Close(context.Background()) })
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(runCtx) }()
	waitSignal(t, consumer.opened, time.Second, "consumer did not open")
	waitUntil(t, time.Second, func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		return runner.consumer == consumer
	})
	runner.mu.Lock()
	inflight := &runner.inflight
	runner.mu.Unlock()
	require.NotNil(t, inflight)
	inflight.Add()

	require.ErrorIs(t, client.Close(context.Background()), errAbortTeardownReleaseRefused)
	require.NoError(t, client.Close(context.Background()))
	_, rel := consumer.calls()
	require.Equal(t, 2, rel)
	require.ErrorIs(t, waitCh(t, runDone, time.Second, "runner.Run"), driver.ErrResourcesOutstanding)
}

func TestStopRunnerConsumerTeardownCases(t *testing.T) {
	releaseErr := errors.New("consumer release failed")
	transientStop := &driver.Error{Driver: "abort-teardown", Op: "drain", K: driver.KindTransient, Err: errors.New("leave group: connection refused")}
	for _, tc := range []struct {
		name        string
		stopErr     error
		releaseErr  error
		wantRelease int
		wantErrs    []error
		wantSubstr  string
	}{
		{name: "stop_refuses_releases", stopErr: outstandingStopError(3), wantRelease: 1, wantErrs: []error{driver.ErrResourcesOutstanding}, wantSubstr: "3 outstanding messages"},
		{name: "stop_and_release_fail", stopErr: outstandingStopError(3), releaseErr: releaseErr, wantRelease: 1, wantErrs: []error{driver.ErrResourcesOutstanding, releaseErr}, wantSubstr: "3 outstanding messages"},
		{name: "any_stop_failure_releases", stopErr: transientStop, wantRelease: 1, wantErrs: []error{transientStop}},
		{name: "settled_stop_does_not_release", releaseErr: errors.New("must not be called"), wantRelease: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			consumer := newAbortTeardownConsumer(tc.stopErr, tc.releaseErr)
			err := stopRunnerConsumer(&Runner{consumer: consumer}, context.Background())
			stopCalls, releaseCalls := consumer.calls()
			require.Equal(t, 1, stopCalls)
			require.Equal(t, tc.wantRelease, releaseCalls)
			if len(tc.wantErrs) == 0 {
				require.NoError(t, err)
			} else {
				for _, want := range tc.wantErrs {
					require.ErrorIs(t, err, want)
				}
			}
			if tc.wantSubstr != "" {
				require.ErrorContains(t, err, tc.wantSubstr)
			}
		})
	}
}

func TestAbortedDrainJoinsTheStopRefusalIntoTheDrainError(t *testing.T) {
	for _, viaDrain := range []bool{false, true} {
		name := "run canceled"
		if viaDrain {
			name = "drain requested"
		}
		t.Run(name, func(t *testing.T) {
			consumer := newAbortTeardownConsumer(outstandingStopError(1), nil)
			cfg := testClientConfig(t)
			cfg.Lifecycle.DrainTimeout = 20 * time.Millisecond
			cfg.Lifecycle.HandlerGrace = 0
			cfg.Lifecycle.CloseTimeout = time.Second
			client := newAbortTeardownClient(t, consumer, nil, cfg)
			defer func() { require.NoError(t, client.Close(context.Background())) }()
			runner, err := client.Subscribe(context.Background(), abortTeardownSub())
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			runDone := make(chan error, 1)
			go func() { runDone <- runner.Run(ctx) }()
			waitSignal(t, consumer.opened, time.Second, "consumer did not open")
			runner.mu.Lock()
			inflight := &runner.inflight
			runner.mu.Unlock()
			require.NotNil(t, inflight)
			inflight.Add()

			var drainErr error
			if viaDrain {
				drainErr = runner.Drain(context.Background())
			} else {
				cancel()
			}
			runErr := waitCh(t, runDone, time.Second, "runner.Run")
			require.ErrorIs(t, runErr, context.DeadlineExceeded)
			require.ErrorIs(t, runErr, driver.ErrResourcesOutstanding)
			require.ErrorContains(t, runErr, "1 outstanding messages")
			if viaDrain {
				require.ErrorIs(t, drainErr, driver.ErrResourcesOutstanding)
			}
			stopCalls, releaseCalls := consumer.calls()
			require.Equal(t, 1, stopCalls)
			require.Equal(t, 1, releaseCalls)
		})
	}
}

func TestAbortedDrainReleasesConsumerAfterStopTimeout(t *testing.T) {
	consumer := newAbortTeardownConsumer(nil, nil)
	consumer.stopUntilContextDone = true
	cfg := testClientConfig(t)
	cfg.Lifecycle.DrainTimeout = 20 * time.Millisecond
	cfg.Lifecycle.HandlerGrace = 0
	cfg.Lifecycle.CloseTimeout = 20 * time.Millisecond
	client := newAbortTeardownClient(t, consumer, nil, cfg)
	runner, err := client.Subscribe(context.Background(), abortTeardownSub())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); _ = client.Close(context.Background()) })
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	waitSignal(t, consumer.opened, time.Second, "consumer did not open")
	waitUntil(t, time.Second, func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		return runner.consumer == consumer
	})
	runner.mu.Lock()
	inflight := &runner.inflight
	runner.mu.Unlock()
	require.NotNil(t, inflight)
	inflight.Add()
	cancel()

	require.ErrorIs(t, waitCh(t, runDone, time.Second, "runner.Run"), context.DeadlineExceeded)
	stopCalls, releaseCalls := consumer.calls()
	require.Equal(t, 1, stopCalls)
	require.Equal(t, 1, releaseCalls)
	require.NoError(t, client.Close(context.Background()))
}

func TestCloseReleasesAConsumerThatOpenedDuringDrainAndRefusedItsRelease(t *testing.T) {
	consumer := newAbortTeardownConsumer(nil, nil)
	consumer.releaseRefusals = 1
	openGate := make(chan struct{})
	cfg := testClientConfig(t)
	cfg.Lifecycle.CloseTimeout = time.Second
	client := newAbortTeardownClient(t, consumer, openGate, cfg)
	runner, err := client.Subscribe(context.Background(), abortTeardownSub())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	go func() { _ = runner.Run(context.Background()) }()
	waitSignal(t, consumer.opened, time.Second, "consumer open did not start")
	drainDone := make(chan error, 1)
	go func() { drainDone <- runner.Drain(context.Background()) }()
	waitUntil(t, time.Second, func() bool {
		runner.mu.Lock()
		defer runner.mu.Unlock()
		return runner.draining
	})
	// Lets the drain request reach the owner before the open completes.
	time.Sleep(20 * time.Millisecond)
	close(openGate)
	require.ErrorIs(t, waitCh(t, drainDone, 2*time.Second, "runner.Drain"), errAbortTeardownReleaseRefused)
	require.NoError(t, client.Close(context.Background()))
}
