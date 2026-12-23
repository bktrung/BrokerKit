package brokerkit

import (
	"errors"

	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// workKind identifies an operation checked by Client.admit. Each kind exists
// because its call site needs a different combination of the client's state.
type workKind uint8

const (
	// workPublishEntry gates PublishBatch before counting in-flight publishes. It
	// needs a Ready client: once Close begins, a new application publish is refused
	// even while the producer still stands.
	workPublishEntry workKind = iota
	// workPublish gates shared-producer publishes. It admits while the producer
	// stands, so a Close that is draining does not stop the retry or dead-letter
	// copy a runner needs to settle the delivery it holds.
	workPublish
	// workSubscribe gates Client.Subscribe before and after resolving config.
	workSubscribe
	// workRun gates Runner.Run before it owns a consumer. It admits a connection
	// that is being rebuilt, because the consumer open waits that attempt out.
	workRun
	// workConsumerAdmission gates attaching a newly opened consumer to a live epoch.
	workConsumerAdmission
	// workReconnect gates Client.requestReconnect.
	workReconnect
	// workHealth gates Client.Health. It reports a connection fault ahead of a
	// shutdown in progress.
	workHealth
)

// connState is the derived connection axis of Client state.
type connState uint8

const (
	connNone connState = iota
	connFailed
	connReconnecting
	connLive
)

func (c *Client) lifecycleLocked() lifecycle.State {
	return c.lifecycle.State()
}

// connStateLocked derives the connection axis. Absent connection takes
// precedence over a retained reconnect error. Caller holds c.mu.
func (c *Client) connStateLocked() connState {
	switch {
	case c.current.conn == nil:
		return connNone
	case c.reconnectErr != nil:
		return connFailed
	case c.conn == connReconnecting:
		return connReconnecting
	default:
		return connLive
	}
}

// staleClaimLocked reports whether epoch differs from the current connection
// incarnation. Zero means the caller captured no epoch. Caller holds c.mu.
func (c *Client) staleClaimLocked(epoch uint64) bool {
	return epoch != 0 && epoch != c.current.epoch
}

// admit checks whether kind may proceed under Client's independent lifecycle,
// producerTeardown, and connection axes. A non-zero epoch rejects stale claims
// after a connection swap. Caller holds c.mu.
//
// No axis implies another, so the axes cannot be folded into one state: a Close
// that timed out after the producer teardown leaves producerTeardown set with the
// lifecycle back in Aborted, and an exhausted reconnect leaves reconnectErr set
// with the lifecycle still Ready.
//
// Publishing and subscribing differ on purpose. A successor publish is admitted
// while Draining or Aborted, which lets a runner settle what it holds. A
// subscribe is refused as soon as shutdown begins, because nothing would drain
// the work it creates.
func (c *Client) admit(kind workKind, epoch uint64) error {
	conn := c.connStateLocked()
	life := c.lifecycleLocked()
	switch kind {
	case workPublishEntry:
		if life != lifecycle.Ready || conn == connNone {
			return errors.New("brokerkit: client is closed")
		}
		// The producer check would refuse these later with the same errors.
		// Refusing here keeps them out of the in-flight count, which a
		// reconnect waits to drain before it replaces the connection: callers
		// retrying in a loop would otherwise hold that count above zero.
		if conn == connFailed {
			return c.reconnectErr
		}
		if conn == connReconnecting {
			return c.reconnectingError("publish")
		}
	case workPublish:
		if life == lifecycle.Closed || c.producerTeardown || conn == connNone {
			return errors.New("brokerkit: client is closed")
		}
		if conn == connFailed {
			return c.reconnectErr
		}
		if conn == connReconnecting {
			return c.reconnectingError("publish")
		}
		if c.staleClaimLocked(epoch) {
			return c.reconnectingError("publish")
		}
	case workSubscribe:
		if life == lifecycle.Closed || conn == connNone {
			return errors.New("brokerkit: client is closed")
		}
		if life != lifecycle.Ready {
			return errors.New("brokerkit: client is closing")
		}
	case workRun:
		if life != lifecycle.Ready || conn == connNone {
			return errors.New("brokerkit: client is closing")
		}
	case workConsumerAdmission:
		// The stored connection axis is read here as the attempt flag it
		// replaced, rather than the derived axis. The derived axis puts a
		// retained reconnect decision before an attempt, which is the order a
		// publish needs, and the attempt still owns the client while that
		// decision is being recorded: reading the derived axis would admit a
		// consumer in that window, and abandonRunners has already run by then,
		// so nothing would release it at the swap.
		if c.conn == connReconnecting {
			return c.reconnectingError("consume")
		}
		if c.staleClaimLocked(epoch) {
			return c.reconnectingError("consume")
		}
	case workReconnect:
		if life != lifecycle.Ready {
			return errors.New("brokerkit: client is closing")
		}
		if conn == connFailed {
			return c.reconnectErr
		}
	case workHealth:
		if life == lifecycle.Closed {
			return errors.New("brokerkit: client is closed")
		}
		switch conn {
		case connFailed:
			return c.reconnectErr
		case connNone:
			return errors.New("brokerkit: client is not connected")
		case connReconnecting:
			return errors.New("brokerkit: client is reconnecting")
		}
		if life != lifecycle.Ready {
			return errors.New("brokerkit: client is closing")
		}
	}
	return nil
}
