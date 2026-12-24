package kafka

import (
	"errors"
	"fmt"
	"sync"

	"github.com/bktrung/brokerkit/driver"
)

var (
	// ErrRevoked reports that a settlement targeted a dropped partition assignment.
	ErrRevoked = fmt.Errorf("kafka: partition assignment revoked: %w", driver.ErrDeliveryLost)

	errAckTrackerAlreadySettled = errors.New("kafka: offset already acknowledged")
)

// ackTracker is the committed cursor for one owned partition. Drop permanently
// rejects settlements from the ownership that created the tracker.
type ackTracker struct {
	mu       sync.Mutex
	commitMu sync.Mutex
	base     int64
	revoked  bool
}

func newAckTracker(base int64) *ackTracker {
	return &ackTracker{base: base}
}

// Ack commits offset+1 and then advances the cursor. It may skip offsets
// franz-go did not deliver, and refuses offsets below the cursor.
func (t *ackTracker) Ack(offset int64, commit func(int64) error) error {
	t.commitMu.Lock()
	defer t.commitMu.Unlock()
	switch {
	case t.IsRevoked():
		return ErrRevoked
	case offset < t.CommitPoint():
		return errAckTrackerAlreadySettled
	}
	// Advance only after the commit confirms so CommitPoint never exposes an
	// unconfirmed offset while Drop or commitSettledPrefix runs.
	if err := commit(offset + 1); err != nil {
		if t.IsRevoked() {
			return ErrRevoked
		}
		return err
	}
	t.mu.Lock()
	t.base = offset + 1
	t.mu.Unlock()
	return nil
}

// Drop revokes this tracker without waiting for an in-flight commit. It only rejects later
// settlements: CommitPoint still reports what this ownership settled, which the revoke then
// commits.
func (t *ackTracker) Drop() {
	t.mu.Lock()
	t.revoked = true
	t.mu.Unlock()
}

// IsRevoked reports whether this tracker has been dropped.
func (t *ackTracker) IsRevoked() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.revoked
}

// CommitPoint returns the next offset this tracker has not committed.
func (t *ackTracker) CommitPoint() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.base
}
