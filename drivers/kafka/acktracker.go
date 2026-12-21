package kafka

import (
	"errors"
	"sync"
)

var (
	// ErrRevoked reports that a settlement targeted a dropped partition assignment.
	ErrRevoked = errors.New("kafka: partition assignment revoked")

	errAckTrackerAlreadySettled = errors.New("kafka: offset already acknowledged")
)

// ackTracker is the committed cursor for one owned partition. Ack advances the
// cursor one offset at a time; Drop permanently rejects settlements from the
// ownership that created the tracker.
type ackTracker struct {
	mu       sync.Mutex
	commitMu sync.Mutex
	base     int64
	revoked  bool
}

func newAckTracker(base int64) *ackTracker {
	return &ackTracker{base: base}
}

// Ack commits offset+1 only when offset is the next unsettled cursor.
// The cursor advances only after commit succeeds (and is not dropped).
func (t *ackTracker) Ack(offset int64, commit func(int64) error) error {
	return t.ack(offset, ackModeContiguous, commit)
}

// AckOwn lets the admitted delivery skip offsets franz-go did not deliver.
// It rejects offsets below the cursor and advances the cursor only after
// commit succeeds. Callers must use it only on the tracker that admitted the
// delivery.
func (t *ackTracker) AckOwn(offset int64, commit func(int64) error) error {
	return t.ack(offset, ackModeOwn, commit)
}

type ackMode uint8

const (
	ackModeContiguous ackMode = iota
	ackModeOwn
)

func (t *ackTracker) ack(offset int64, mode ackMode, commit func(int64) error) error {
	t.commitMu.Lock()
	defer t.commitMu.Unlock()

	t.mu.Lock()
	if t.revoked {
		t.mu.Unlock()
		return ErrRevoked
	}
	if offset < t.base || (mode == ackModeContiguous && offset != t.base) {
		t.mu.Unlock()
		return errAckTrackerAlreadySettled
	}
	if commit == nil {
		t.base = offset + 1
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()

	// Advance t.base only after commit confirms so CommitPoint never exposes an
	// unconfirmed or failed offset while Drop or commitSettledPrefix runs.
	if err := commit(offset + 1); err != nil {
		t.mu.Lock()
		revoked := t.revoked
		t.mu.Unlock()
		if revoked {
			return ErrRevoked
		}
		return err
	}
	t.mu.Lock()
	t.base = offset + 1
	t.mu.Unlock()
	return nil
}

// Drop revokes this tracker without waiting for an in-flight commit.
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
