package brokerkit_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

const (
	// A topic the subscription does not consume. A delivery handed over during Close could be
	// stranded in the wrapper's relay (see recordingMessages) and make Stop refuse.
	closeOrderPublishTopic = "orders.audit"
	// Keeps the retry copy from becoming due during the drain and adding a second delivery.
	closeOrderRetryInterval = time.Hour
	// Bounds the checks that watch for a forbidden event while its cause is still held. Reading the
	// log after the release would race the scheduler and could miss the violation.
	closeOrderSettleWindow   = 100 * time.Millisecond
	closeOrderMessageKey     = "close-order"
	closeOrderApplicationKey = "close-order-second"
	// Short because this handler never returns: the core gives up on it after a multiple of this
	// timeout and settles the delivery itself.
	closeAbandonedHandlerTimeout = 30 * time.Millisecond
	closeAbandonedKey            = "close-abandoned"
	closeReleasedKey             = "close-released"
)

// TestCloseDrainsBeforeItClosesTheProducerAndConnection holds two publishes, each pinning one half
// of the order. The held retry copy keeps the runner's drain open, and the held application publish
// keeps the publish-idle wait open. A producer closed before either ends would be closed under work
// that still needs it.
func TestCloseDrainsBeforeItClosesTheProducerAndConnection(t *testing.T) {
	ctx := t.Context()
	fixture := newRecordingFixture(t, brokerkit.WithPublishTopics("orders.created", closeOrderPublishTopic))
	successorPublish := fixture.gate.hold(2)
	applicationPublish := fixture.gate.hold(3)
	// A fatal assertion while a publish is held would block the fixture's own Close and turn the
	// failure into a test timeout. letGo is idempotent.
	t.Cleanup(func() { successorPublish.letGo(); applicationPublish.letGo() })
	var attempts atomic.Int32
	startRecordingRunner(t, fixture, recordingSubscription(
		brokerkit.RetryConfig{MaxAttempts: 2, InitialInterval: closeOrderRetryInterval},
		brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
			if attempts.Add(1) == 1 {
				fixture.log.record(eventHandlerFailed, "first attempt")
				return errors.New("first attempt fails")
			}
			fixture.log.record(eventHandlerHandled, "handled")
			return nil
		}),
	))

	_, err := fixture.client.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": "close-order"}, brokerkit.WithKey(closeOrderMessageKey))
	require.NoError(t, err)
	waitForChannel(t, fixture.log, successorPublish.started, "the retry copy was never published")

	applicationDone := make(chan error, 1)
	go func() {
		_, err := fixture.client.Publisher().Publish(ctx, closeOrderPublishTopic+".v1", map[string]string{"id": "close-order-second"}, brokerkit.WithKey(closeOrderApplicationKey))
		applicationDone <- err
	}()
	waitForChannel(t, fixture.log, applicationPublish.started, "the application publish never reached the driver")

	closeDone := make(chan error, 1)
	go func() { closeDone <- fixture.client.Close(ctx) }()

	waitForChannelWithout(t, fixture.log, fixture.log.observed(eventConsumerDrained), eventProducerClosed,
		"Producer.Close ran before Close drained the runner that still owned a delivery")
	requirePending(t, fixture.log, closeDone, "Close")

	successorPublish.letGo()
	waitForChannel(t, fixture.log, fixture.log.observed(eventConsumerStopped), "the runner never finished draining")
	requirePending(t, fixture.log, closeDone, "Close")
	requireNoEventWithin(t, fixture.log, eventProducerClosed, closeOrderSettleWindow,
		"Producer.Close ran while an application publish was still in flight")

	applicationPublish.letGo()
	require.NoError(t, waitForResult(t, fixture.log, closeDone, "Close"))
	require.NoError(t, waitForResult(t, fixture.log, applicationDone, "the application publish"))

	drain := requireEntry(t, fixture.log, eventConsumerDrained, 0, "the runner drain")
	settled := requireEntry(t, fixture.log, eventSettled, 0, "the original delivery")
	successor := requireSuccessorPublish(t, fixture.log, settled, "the retry copy")
	stop := requireEntry(t, fixture.log, eventConsumerStopped, 0, "the consumer teardown")
	application := requirePublishOfKey(t, fixture.log, closeOrderApplicationKey, "the application publish")
	producerClose := requireEntry(t, fixture.log, eventProducerClosed, 0, "the producer close")
	connClose := requireEntry(t, fixture.log, eventConnClosed, 0, "the connection close")

	requireOrdered(t, fixture.log,
		"Close must release the consumer, wait out the publishes it owns, and only then close the producer and the connection",
		drain, successor, settled, stop, application, producerClose, connClose)
	inFlight, closes := fixture.gate.producerCloseSnapshot()
	require.NotZero(t, closes)
	require.Zero(t, inFlight)
}

// TestCloseFinishesARunnerWhileItsHandlerStillRuns uses a handler that ignores its context, so the
// core abandons the delivery and requeues it. Close must wait for that settlement, because Stop
// refuses while a delivery is outstanding, but it must not wait for the handler.
func TestCloseFinishesARunnerWhileItsHandlerStillRuns(t *testing.T) {
	ctx := t.Context()
	fixture := newRecordingFixture(t, brokerkit.WithPublishTopics("orders.created"))
	abandonedSettle := fixture.calls.holdNext(eventNacked)
	t.Cleanup(abandonedSettle.letGo)

	handlerStarted, handlerRelease := make(chan struct{}), make(chan struct{})
	handlerDone := make(chan error, 1)
	t.Cleanup(func() { close(handlerRelease) })
	var started sync.Once
	var attempts atomic.Int32
	subscription := recordingSubscription(
		brokerkit.RetryConfig{MaxAttempts: 2, InitialInterval: time.Hour},
		brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error {
			attempts.Add(1)
			started.Do(func() { close(handlerStarted) })
			<-handlerRelease
			handlerDone <- nil
			return nil
		}),
	)
	subscription.HandlerTimeout = closeAbandonedHandlerTimeout
	startRecordingRunner(t, fixture, subscription)

	_, err := fixture.client.Publisher().Publish(ctx, "orders.created.v1", map[string]string{"id": "close-abandoned"}, brokerkit.WithKey(closeAbandonedKey))
	require.NoError(t, err)
	waitForChannel(t, fixture.log, handlerStarted, "the handler never started")

	closeDone := make(chan error, 1)
	go func() { closeDone <- fixture.client.Close(ctx) }()
	waitForChannel(t, fixture.log, abandonedSettle.started, "the abandoned delivery was never settled")
	requireNoEventWithin(t, fixture.log, eventConsumerStopped, closeOrderSettleWindow,
		"the consumer was stopped while the abandoned delivery's settle was still in flight")
	requirePending(t, fixture.log, closeDone, "Close")
	requirePending(t, fixture.log, handlerDone, "the handler")

	abandonedSettle.letGo()
	require.NoError(t, waitForResult(t, fixture.log, closeDone, "Close"))
	requirePending(t, fixture.log, handlerDone, "the handler")

	published := requirePublishOfKey(t, fixture.log, closeAbandonedKey, "the application publish")
	abandoned := requireEntry(t, fixture.log, eventNacked, 0, "the abandoned delivery")
	requireSameMessage(t, fixture.log, abandoned, published, "the abandoned delivery")
	stop := requireEntry(t, fixture.log, eventConsumerStopped, 0, "the consumer teardown")
	producerClose := requireEntry(t, fixture.log, eventProducerClosed, 0, "the producer close")
	connClose := requireEntry(t, fixture.log, eventConnClosed, 0, "the connection close")

	requireOrdered(t, fixture.log,
		"Close must settle the delivery it abandoned before it stops the consumer, and close the producer and the connection last",
		abandoned, stop, producerClose, connClose)
	require.Empty(t, fixture.log.entries(eventSettled))
	require.Empty(t, fixture.log.entries(eventConsumerReleased))
	require.Equal(t, int32(1), attempts.Load())
}

// TestCloseDrainsARunnerThatReleasedItsConsumer starts Close while a runner repairs itself: it has
// released its consumer, and the open of the replacement is held here. A drain that read a released
// consumer as nothing left to do would close the producer and the connection under that runner.
func TestCloseDrainsARunnerThatReleasedItsConsumer(t *testing.T) {
	ctx := t.Context()
	fixture := newRecordingFixture(t, brokerkit.WithPublishTopics("orders.created", closeOrderPublishTopic))
	startRecordingRunner(t, fixture, recordingSubscription(
		brokerkit.RetryConfig{MaxAttempts: 2, InitialInterval: time.Hour},
		brokerkit.HandlerFunc(func(context.Context, *brokerkit.Event) error { return nil }),
	))
	_, err := fixture.client.Publisher().Publish(ctx, closeOrderPublishTopic+".v1", map[string]string{"id": "close-released"}, brokerkit.WithKey(closeReleasedKey))
	require.NoError(t, err)

	replacement := fixture.calls.holdNext(eventConsumerCreated)
	t.Cleanup(replacement.letGo)
	fixture.injectError(errors.New("the consumer failed"))
	waitForChannel(t, fixture.log, fixture.log.observed(eventConsumerReleased), "the runner never released its consumer")
	waitForChannel(t, fixture.log, replacement.started, "the runner never opened a replacement consumer")
	// The replacement ends with Release if the runner saw the drain before adopting it and with
	// Stop if after. Both are correct.
	teardown := fixture.calls.holdNext(eventConsumerReleased, eventConsumerStopped)
	t.Cleanup(teardown.letGo)

	closeDone := make(chan error, 1)
	go func() { closeDone <- fixture.client.Close(ctx) }()
	requireNoEventWithin(t, fixture.log, eventProducerClosed, closeOrderSettleWindow,
		"the producer was closed while the runner that had released its consumer was still opening its replacement")

	replacement.letGo()
	waitForChannel(t, fixture.log, teardown.started, "the runner never tore its replacement consumer down")
	requirePending(t, fixture.log, closeDone, "Close")
	teardown.letGo()
	require.NoError(t, waitForResult(t, fixture.log, closeDone, "Close"))

	release := requireEntry(t, fixture.log, eventConsumerReleased, 0, "the release the runner made")
	replacementCreated := requireEntry(t, fixture.log, eventConsumerCreated, 1, "the replacement consumer")
	producerClose := requireEntry(t, fixture.log, eventProducerClosed, 0, "the producer close")
	connClose := requireEntry(t, fixture.log, eventConnClosed, 0, "the connection close")

	requireOrdered(t, fixture.log,
		"Close must drain the runner that had released its consumer, replacement and all, before it closes the producer and the connection",
		release, replacementCreated, producerClose, connClose)
}
