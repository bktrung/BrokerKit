package kafkastress

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// scope is the set of records an ordering runs one at a time.
type scope int

const (
	scopeRecord scope = iota // no order, but one record still never runs twice at once
	scopeKey
	scopePartition
)

type partition struct {
	topic string
	id    int32
}

func (p partition) String() string { return fmt.Sprintf("%s/%d", p.topic, p.id) }

type position struct {
	partition partition
	index     int
}

// partitionLog holds the offsets a consumer sees. They have gaps where transaction markers and
// compacted records are.
type partitionLog struct {
	offsets  []int64
	index    map[int64]int
	finished []int // completed handler runs per record
	prefix   int   // records before this index are all finished
	judged   int64 // highest offset a member has asked the broker to commit
}

type handlerRun struct {
	member    *member
	started   time.Time
	abandoned bool
}

// ledger is the record of what handlers did, kept apart from the driver. It judges commits and
// handler starts against that record only, so it does not repeat the driver's own mistakes.
type ledger struct {
	mu         sync.Mutex
	scope      scope
	drainBound time.Duration
	logs       map[partition]*partitionLog
	keys       map[string][]position // per topic and key, in log order
	keyNext    map[string]int
	running    map[string][]*handlerRun
	violations map[string]int
	examples   map[string]string

	handled, unique, hot, early, overruns, commits int
}

func newLedger(s scope, drainBound time.Duration) *ledger {
	return &ledger{
		scope: s, drainBound: drainBound,
		logs: map[partition]*partitionLog{}, keys: map[string][]position{}, keyNext: map[string]int{},
		running: map[string][]*handlerRun{}, violations: map[string]int{}, examples: map[string]string{},
	}
}

func keyID(topic, key string) string { return topic + "\x00" + key }

func (l *ledger) logLocked(p partition) *partitionLog {
	log := l.logs[p]
	if log == nil {
		log = &partitionLog{index: map[int64]int{}}
		l.logs[p] = log
	}
	return log
}

// expect adds a record that a consumer must see. Members may already be running, so a commit can
// have passed the record before the ledger knew of it.
func (l *ledger) expect(p partition, offset int64, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	log := l.logLocked(p)
	if offset < log.judged {
		l.flagLocked(ruleCommitPastWork, "%s commit %d, but offset %d was not handled yet", p, log.judged, offset)
	}
	log.index[offset] = len(log.offsets)
	l.keys[keyID(p.topic, key)] = append(l.keys[keyID(p.topic, key)], position{p, len(log.offsets)})
	log.offsets = append(log.offsets, offset)
	log.finished = append(log.finished, 0)
}

func (l *ledger) flagLocked(rule, format string, args ...any) {
	l.violations[rule]++
	if l.examples[rule] == "" {
		l.examples[rule] = fmt.Sprintf(format, args...)
	}
}

const (
	ruleCommitPastWork = "commit past unfinished work"
	ruleStaleOwner     = "commit by a member that does not own the partition"
	ruleOverlap        = "two handlers at once in one ordering scope"
	ruleKeyOrder       = "a key's record started before an earlier one finished"
	ruleLost           = "record never handled"
	ruleShortCommit    = "committed offset does not cover the finished records"
	ruleUnknown        = "delivery of a record that is not in the log"
	ruleSpan           = "record started too far above the stored position"
	ruleEarly          = "delayed record delivered before it was due"
)

// awaitKnown waits for a record the producer has written but not yet reported. It returns with
// l.mu held.
func (l *ledger) awaitKnown(p partition, offset int64) {
	deadline := time.Now().Add(5 * time.Second)
	for {
		l.mu.Lock()
		if _, known := l.logLocked(p).index[offset]; known || time.Now().After(deadline) {
			return
		}
		l.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
}

// begin records a handler start. The caller passes the returned run to end.
func (l *ledger) begin(m *member, p partition, offset int64, key string) *handlerRun {
	l.awaitKnown(p, offset)
	defer l.mu.Unlock()
	now := time.Now()
	run := &handlerRun{member: m, started: now}
	if _, known := l.logs[p].index[offset]; !known {
		l.flagLocked(ruleUnknown, "%s offset %d", p, offset)
		return run
	}
	id := l.scopeID(p, offset, key)
	for _, other := range l.running[id] {
		// A handler may outlive its member's crash, its core's patience, or the revoke wait. Only
		// the last of these depends on time: a revoke must give a handler the whole drain bound.
		// Without an order, the partition may even come back to the same member meanwhile.
		outlived := now.Sub(other.started) >= l.drainBound && (other.member != m || l.scope == scopeRecord)
		if other.abandoned || other.member.dead.Load() || outlived {
			l.overruns++
			continue
		}
		l.flagLocked(ruleOverlap, "%s offset %d key %q in %s while %s has run one for %s", p, offset, key, m.name, other.member.name, now.Sub(other.started))
	}
	l.running[id] = append(l.running[id], run)
	if l.scope == scopeRecord {
		return run
	}

	kid := keyID(p.topic, key)
	list := l.keys[kid]
	for l.keyNext[kid] < len(list) && l.logs[list[l.keyNext[kid]].partition].finished[list[l.keyNext[kid]].index] > 0 {
		l.keyNext[kid]++
	}
	if next := l.keyNext[kid]; next < len(list) {
		if first := l.logs[p].offsets[list[next].index]; first < offset {
			l.flagLocked(ruleKeyOrder, "%s key %q offset %d before %d", p, key, offset, first)
		}
	}
	return run
}

func (l *ledger) scopeID(p partition, offset int64, key string) string {
	switch l.scope {
	case scopePartition:
		return p.String()
	case scopeKey:
		return keyID(p.topic, key)
	default:
		return fmt.Sprintf("%s/%d", p, offset)
	}
}

// abandon marks a run whose record went back to the driver while its handler still runs.
func (l *ledger) abandon(run *handlerRun) {
	l.mu.Lock()
	run.abandoned = true
	l.mu.Unlock()
}

// end removes a run, and counts its record as finished when ok.
func (l *ledger) end(run *handlerRun, p partition, offset int64, key string, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	id := l.scopeID(p, offset, key)
	l.running[id] = slices.DeleteFunc(l.running[id], func(r *handlerRun) bool { return r == run })
	if !ok || run.member.dead.Load() {
		return
	}
	log := l.logLocked(p)
	i, known := log.index[offset]
	if !known {
		return // begin flagged it
	}
	l.handled++
	if key == hotKey {
		l.hot++
	}
	if log.finished[i] == 0 {
		l.unique++
	}
	log.finished[i]++
}

func (l *ledger) flagEarly(p partition, offset int64, by time.Duration) {
	l.mu.Lock()
	l.flagLocked(ruleEarly, "%s offset %d was %s early", p, offset, by)
	l.mu.Unlock()
}

func (log *partitionLog) advance() {
	for log.prefix < len(log.offsets) && log.finished[log.prefix] > 0 {
		log.prefix++
	}
}

// commitTarget is the lowest offset that covers every record of the finished prefix.
func (log *partitionLog) commitTarget() int64 {
	log.advance()
	if log.prefix == 0 {
		return -1
	}
	return log.offsets[log.prefix-1] + 1
}

// judgeCommit checks one partition of an OffsetCommit the broker is about to handle. owner tells
// whether the sending member may commit it, and is nil when the broker will refuse the request.
func (l *ledger) judgeCommit(req *kmsg.OffsetCommitRequest, p partition, offset int64, owner func(partition) (string, bool)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.commits++
	log := l.logLocked(p)
	log.judged = max(log.judged, offset)
	log.advance()
	if log.prefix < len(log.offsets) && log.offsets[log.prefix] < offset {
		l.flagLocked(ruleCommitPastWork, "%s commit %d by %q, but offset %d never finished", p, offset, req.MemberID, log.offsets[log.prefix])
	}
	if owner != nil {
		if name, ok := owner(p); !ok {
			l.flagLocked(ruleStaleOwner, "%s commit %d by %q, owned by %q", p, offset, req.MemberID, name)
		}
	}
}

func (l *ledger) judgeSpan(p partition, offset, stored int64, span int) {
	l.awaitKnown(p, offset)
	defer l.mu.Unlock()
	log := l.logs[p]
	first, _ := slices.BinarySearch(log.offsets, stored)
	if ahead := log.index[offset] - first; ahead >= span {
		l.flagLocked(ruleSpan, "%s offset %d is %d records above the stored position %d", p, offset, ahead, stored)
	}
}

func (l *ledger) total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.totalLocked()
}

func (l *ledger) totalLocked() int {
	n := 0
	for _, log := range l.logs {
		n += len(log.offsets)
	}
	return n
}

func (l *ledger) remaining() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.totalLocked() - l.unique
}

// shortCommits returns the partitions whose stored offset does not cover their finished prefix.
func (l *ledger) shortCommits(committed func(partition) int64) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var short []string
	for p, log := range l.logs {
		if want := log.commitTarget(); want >= 0 && committed(p) < want {
			short = append(short, fmt.Sprintf("%s committed %d, want %d", p, committed(p), want))
		}
	}
	slices.Sort(short)
	return short
}

func (l *ledger) flagUnhandled() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for p, log := range l.logs {
		for i, n := range log.finished {
			if n == 0 {
				l.flagLocked(ruleLost, "%s offset %d", p, log.offsets[i])
			}
		}
	}
}

func (l *ledger) flagShort(short []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range short {
		l.flagLocked(ruleShortCommit, "%s", s)
	}
}

func (l *ledger) report() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var b strings.Builder
	for _, rule := range slices.Sorted(maps.Keys(l.violations)) {
		fmt.Fprintf(&b, "%s (%d times): %s\n", rule, l.violations[rule], l.examples[rule])
	}
	return b.String()
}
