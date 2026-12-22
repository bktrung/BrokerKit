package rabbitmq

import (
	"sync"

	"github.com/bktrung/brokerkit/driver"
)

const maxSevereErrors = 4

type errorTier uint8

const (
	tierFatal errorTier = iota + 1
	tierSevere
	tierRecovery
	tierNote
)

type errorEntry struct {
	err error
	seq uint64
}

// errorBuffer coalesces consumer errors by severity so notifications and severe
// non-fatal reports can never evict fatal errors or the sole recovery signal.
// Pending tiers are delivered in order: fatal, severe non-fatal, recovery, notification.
// The relay goroutine starts lazily only when out is full and errors remain queued.
type errorBuffer struct {
	out chan error

	mu          sync.Mutex
	fatal       errorEntry
	fatalSeen   bool
	severe      []errorEntry
	recovery    errorEntry
	note        errorEntry
	seq         uint64
	closed      bool
	started     bool
	relayActive bool
	wake        chan struct{}
	stop        chan struct{}
	done        chan struct{}
}

func newErrorBuffer() *errorBuffer {
	return &errorBuffer{
		out:  make(chan error, 1),
		wake: make(chan struct{}, 1),
		stop: make(chan struct{}),
		done: make(chan struct{}),
	}
}

func (c *consumer) sendError(err error) {
	c.errors.send(err)
}

func (b *errorBuffer) send(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.addLocked(err)
	if !b.relayActive {
		if entry, tier := b.peekLocked(); entry.err != nil {
			select {
			case b.out <- entry.err:
				b.consumeLocked(entry.seq, tier)
			default:
			}
		}
		if next, _ := b.peekLocked(); next.err != nil {
			b.relayActive = true
			if !b.started {
				b.started = true
				go b.run()
			}
			select {
			case b.wake <- struct{}{}:
			default:
			}
		}
		return
	}
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *errorBuffer) close() {
	b.mu.Lock()
	alreadyClosed, started := b.closed, b.started
	if !alreadyClosed {
		b.closed = true
		if started {
			close(b.stop)
		} else {
			close(b.out)
		}
	}
	b.mu.Unlock()
	if started {
		<-b.done
	}
}

func (b *errorBuffer) run() {
	defer close(b.done)
	defer close(b.out)
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return
		}
		if !b.relayActive {
			b.mu.Unlock()
			select {
			case <-b.wake:
			case <-b.stop:
				return
			}
			continue
		}
		entry, tier := b.peekLocked()
		if entry.err == nil {
			b.relayActive = false
			b.mu.Unlock()
			continue
		}
		b.mu.Unlock()
		select {
		case b.out <- entry.err:
			b.mu.Lock()
			b.consumeLocked(entry.seq, tier)
			b.mu.Unlock()
		case <-b.wake:
		case <-b.stop:
			return
		}
	}
}

func (b *errorBuffer) addLocked(err error) {
	b.seq++
	entry := errorEntry{err: err, seq: b.seq}
	kind, classified := driver.Classify(err)
	switch {
	case classified && kind == driver.KindFatal:
		b.fatalSeen = true
		if b.fatal.err == nil {
			b.fatal = entry
		}
	case classified && (kind == driver.KindNotFound || kind == driver.KindPermission || kind == driver.KindTooLarge):
		if len(b.severe) < maxSevereErrors {
			b.severe = append(b.severe, entry)
		}
	case classified && kind == driver.KindNotification:
		b.note = entry
	default:
		// Unclassified, KindTransient, or any unknown kind acts as a recovery signal.
		if !b.fatalSeen && b.recovery.err == nil {
			b.recovery = entry
		}
	}
}

func (b *errorBuffer) peekLocked() (errorEntry, errorTier) {
	switch {
	case b.fatal.err != nil:
		return b.fatal, tierFatal
	case len(b.severe) > 0:
		return b.severe[0], tierSevere
	case b.recovery.err != nil:
		return b.recovery, tierRecovery
	case b.note.err != nil:
		return b.note, tierNote
	default:
		return errorEntry{}, 0
	}
}

func (b *errorBuffer) consumeLocked(seq uint64, tier errorTier) {
	switch tier {
	case tierFatal:
		if b.fatal.seq == seq {
			b.fatal = errorEntry{}
		}
	case tierSevere:
		if len(b.severe) > 0 && b.severe[0].seq == seq {
			b.severe[0] = errorEntry{}
			b.severe = b.severe[1:]
			if len(b.severe) == 0 {
				b.severe = nil
			}
		}
	case tierRecovery:
		if b.recovery.seq == seq {
			b.recovery = errorEntry{}
		}
	case tierNote:
		if b.note.seq == seq {
			b.note = errorEntry{}
		}
	}
}
