package brokerkit

import (
	"errors"

	"github.com/bktrung/brokerkit/internal/lifecycle"
)

// workKind identifies an operation checked by Client.admit.
type workKind uint8

const (
	// workPublishEntry gates PublishBatch before counting in-flight publishes.
	workPublishEntry workKind = iota
	// workPublish gates shared-producer publishes, including retry/DLQ copies during drain.
	workPublish
	// workSubscribe gates Client.Subscribe before and after resolving config.
	workSubscribe
	// workRun gates Runner.Run before it owns a consumer.
	workRun
	// workConsumerAdmission gates attaching a newly opened consumer to a live epoch.
	workConsumerAdmission
	// workReconnect gates Client.requestReconnect.
	workReconnect
	// workHealth gates Client.Health.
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
