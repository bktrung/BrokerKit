package brokerkit

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit/driver"
)

const (
	containmentSubscription = "orders"
	containmentTopic        = "orders.created"
	containmentSource       = "/test/orders"
	containmentRetryID      = "containment-retry"
	containmentTerminalID   = "containment-terminal"
	containmentTimeout      = 3 * time.Second
)

func containmentRetryDest() string {
	return retryDestinationFor(containmentSource, containmentTopic, PriorityHigh, 1, containmentSubscription)
}

func containmentDLQDest() string {
	return deadLetterDestinationFor(containmentSource, containmentTopic, containmentSubscription)
}

func containmentDeliveryDest() string {
	return publishEntryPoint(containmentSource, containmentTopic, PriorityHigh)
}

func containmentEnv(id string) Envelope {
	return Envelope{SpecVersion: "1.0", ID: id, Source: containmentSource, Type: containmentTopic + ".v1", Priority: PriorityHigh, Attempt: 1}
}

type destRefusal struct {
	dest  string
	kind  driver.Kind
	cause error
}

type successorContainment struct {
	client   *Client
	runner   *Runner
	consumer *dispatchConsumer
	producer *dispatchProducer
	recorder *errorHandlerRecorder
	handled  chan string
	accepted chan struct{}
	runDone  chan error
	cancel   context.CancelFunc
	mu       sync.Mutex
	refused  []string
}

func newContainment(t *testing.T, headerMax int, refusals ...destRefusal) *successorContainment {
	t.Helper()
	cfg := testClientConfig(t)
	if headerMax > 0 {
		cfg.Codec.MaxHeaderBytes = headerMax
	}
	refusalMap := map[string]destRefusal{}
	for _, r := range refusals {
		refusalMap[r.dest] = r
	}
	sc := &successorContainment{
		consumer: newDispatchConsumer(),
		producer: &dispatchProducer{},
		recorder: newErrorHandlerRecorder(),
		handled:  make(chan string, 8),
		accepted: make(chan struct{}, 8),
		runDone:  make(chan error, 1),
	}
	prod := &stubProducer{onPublish: func(ctx context.Context, msgs ...driver.OutboundMessage) error {
		failed := map[int]error{}
		for i, m := range msgs {
			if r, ok := refusalMap[m.Destination]; ok {
				sc.mu.Lock()
				sc.refused = append(sc.refused, m.Destination)
				sc.mu.Unlock()
				failed[i] = &driver.Error{Driver: "inmem", Op: "publish", K: r.kind, Err: r.cause}
				continue
			}
			if err := sc.producer.Publish(ctx, m); err != nil {
				failed[i] = err
				continue
			}
			select {
			case sc.accepted <- struct{}{}:
			default:
			}
		}
		if len(failed) == 0 {
			return nil
		}
		return &driver.PublishError{Failed: failed}
	}}
	conn := &stubConn{
		onProducer: func(context.Context, driver.ProducerConfig) (driver.Producer, error) { return prod, nil },
		onConsume:  func(context.Context, driver.ConsumerConfig) (driver.Consumer, error) { return sc.consumer, nil },
	}
	client, err := New(context.Background(), cfg, WithDriver(&stubDriver{name: "inmem", conn: conn}), WithErrorHandler(sc.recorder.handle))
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	require.Equal(t, containmentSource, client.source)
	sc.client = client
	runner, err := client.Subscribe(context.Background(), Subscription{
		Name: containmentSubscription, Topics: []string{containmentTopic}, Priorities: []Priority{PriorityHigh},
		Retry: RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}}, HandlerTimeout: time.Second,
		Handlers: map[string]Handler{containmentTopic + ".v1": HandlerFunc(func(_ context.Context, e *Event) error {
			switch e.ID() {
			case containmentTerminalID:
				return Terminal(errors.New("handler will not retry"))
			case containmentRetryID:
				return errors.New("handler failed")
			default:
				sc.handled <- e.ID()
				return nil
			}
		})},
	})
	require.NoError(t, err)
	sc.runner = runner
	ctx, cancel := context.WithCancel(context.Background())
	sc.cancel = cancel
	go func() { sc.runDone <- runner.Run(ctx) }()
	return sc
}

func (c *successorContainment) refusedDests() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Compact(slices.Sorted(slices.Values(c.refused)))
}

func (c *successorContainment) deliver(t *testing.T, env Envelope) *stubDelivery {
	t.Helper()
	acked := make(chan struct{}, 1)
	s := &stubDelivery{onAck: func(context.Context) error {
		select {
		case acked <- struct{}{}:
		default:
		}
		return nil
	}}
	msg := retryBridgeMessage(t, env, s)
	timer := time.NewTimer(containmentTimeout)
	defer timer.Stop()
	select {
	case c.consumer.messages <- msg:
	case <-timer.C:
		t.Fatal("subscription did not accept delivery")
	}
	return s
}

func (c *successorContainment) requireContainmentContinues(t *testing.T, tag string) {
	t.Helper()
	c.deliver(t, containmentEnv("after-"+tag))
	require.Equal(t, "after-"+tag, waitCh(t, c.handled, containmentTimeout, "follow-up event"))
	require.NoError(t, c.client.Health(context.Background()))
	c.cancel()
	require.NoError(t, waitCh(t, c.runDone, containmentTimeout, "Run stop"))
}

func (c *successorContainment) waitReport(t *testing.T) (*Event, error) {
	t.Helper()
	c.recorder.waitForCall(t, containmentTimeout)
	c.recorder.mu.Lock()
	defer c.recorder.mu.Unlock()
	return c.recorder.calls[0].event, c.recorder.calls[0].err
}

// TestSuccessorContainmentDropsAndContinues pins that a copy which can never be published is
// dropped and reported and its original acked, so one message cannot stop the subscription.
func TestSuccessorContainmentDropsAndContinues(t *testing.T) {
	t.Parallel()
	cause := errors.New("message body exceeds the broker size limit")

	t.Run("oversized retry copy dead-lettered", func(t *testing.T) {
		t.Parallel()
		sc := newContainment(t, 0, destRefusal{containmentRetryDest(), driver.KindTooLarge, cause})
		s := sc.deliver(t, containmentEnv(containmentRetryID))
		waitSignal(t, sc.accepted, containmentTimeout, "DLQ publish")
		sc.producer.mu.Lock()
		pub := sc.producer.messages[len(sc.producer.messages)-1]
		sc.producer.mu.Unlock()
		require.Equal(t, containmentDLQDest(), pub.Destination)
		require.Equal(t, ReasonTerminal.String(), headerValue(pub.Headers, "brokerkitdeathreason"))
		require.Equal(t, []string{containmentRetryDest()}, sc.refusedDests())
		waitUntil(t, containmentTimeout, func() bool { return s.acks() == 1 })
		require.Empty(t, s.nacks())
		require.Zero(t, sc.recorder.count())
		sc.requireContainmentContinues(t, "oversized-retry")
	})

	for _, tc := range []struct {
		name      string
		headerMax int
		refusals  []destRefusal
		eventID   string
		wantErr   error
		wantRef   []string
		wantSub   []string
	}{
		{"oversized dead-letter", 0, []destRefusal{{containmentDLQDest(), driver.KindTooLarge, cause}}, containmentTerminalID, cause, []string{containmentDLQDest()}, []string{containmentTerminalID, containmentDeliveryDest(), "death reason " + ReasonTerminal.String(), cause.Error()}},
		{"unencodable dead-letter", 512, nil, containmentTerminalID, ErrEnvelopeTooLarge, nil, []string{containmentTerminalID, containmentDeliveryDest(), "cannot be encoded", "death reason " + ReasonTerminal.String()}},
		{"retry and dead-letter both too large drop once", 0, []destRefusal{{containmentRetryDest(), driver.KindTooLarge, cause}, {containmentDLQDest(), driver.KindTooLarge, cause}}, containmentRetryID, cause, []string{containmentDLQDest(), containmentRetryDest()}, []string{containmentDeliveryDest(), "death reason terminal"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sc := newContainment(t, tc.headerMax, tc.refusals...)
			env := containmentEnv(tc.eventID)
			if tc.headerMax > 0 {
				// The partition key is never shed from the headers, so this copy cannot fit the cap
				// on any redelivery.
				env.PartitionKey = strings.Repeat("k", 2000)
			}
			s := sc.deliver(t, env)
			ev, err := sc.waitReport(t)
			require.Equal(t, tc.eventID, ev.ID())
			require.True(t, strings.HasPrefix(err.Error(), "brokerkit: message dropped: event_id="), err.Error())
			require.ErrorIs(t, err, tc.wantErr)
			for _, sub := range tc.wantSub {
				require.Contains(t, err.Error(), sub)
			}
			require.Equal(t, 1, sc.recorder.count())
			require.Equal(t, tc.wantRef, sc.refusedDests())
			waitUntil(t, containmentTimeout, func() bool { return s.acks() == 1 })
			require.Empty(t, s.nacks())
			sc.producer.mu.Lock()
			require.Empty(t, sc.producer.messages)
			sc.producer.mu.Unlock()
			sc.requireContainmentContinues(t, tc.name)
		})
	}
}

// TestTransientSuccessorRefusalStillStopsTheSubscription pins that a refusal which can heal is a
// problem of the destination and not of the message: stop and report it, never drop.
func TestTransientSuccessorRefusalStillStopsTheSubscription(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, dest, id string }{
		{"dead-letter copy", containmentDLQDest(), containmentTerminalID},
		{"retry copy", containmentRetryDest(), containmentRetryID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cause := errors.New("broker refused the publish")
			sc := newContainment(t, 0, destRefusal{tc.dest, driver.KindTransient, cause})
			s := sc.deliver(t, containmentEnv(tc.id))
			runErr := waitCh(t, sc.runDone, containmentTimeout, "Run stop")
			require.ErrorIs(t, runErr, cause)
			h := sc.client.Health(context.Background())
			require.ErrorIs(t, h, cause)
			require.Contains(t, h.Error(), "subscription "+containmentSubscription+" failed")
			require.Zero(t, s.acks())
			require.Empty(t, s.nacks())
			sc.consumer.mu.Lock()
			released := sc.consumer.released
			sc.consumer.mu.Unlock()
			require.True(t, released)
			require.Equal(t, []string{tc.dest}, sc.refusedDests())
			_, callErr := sc.waitReport(t)
			_, ok := errors.AsType[*driver.Error](callErr)
			require.True(t, ok)
			require.False(t, strings.HasPrefix(callErr.Error(), "brokerkit: message dropped: event_id="))
			require.Equal(t, 1, sc.recorder.count())
		})
	}
}
