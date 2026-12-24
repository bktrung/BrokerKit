package kafkastress

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// TestLedgerRules drives the ledger by hand, one case per rule it judges, so a rule that can never
// fire does not pass for a driver that never breaks it.
func TestLedgerRules(t *testing.T) {
	p := partition{"orders", 0}
	a, b := &member{name: "a"}, &member{name: "b"}
	request := &kmsg.OffsetCommitRequest{MemberID: "a"}
	handle := func(l *ledger, offset int64, key string) { l.end(l.begin(a, p, offset, key), p, offset, key, true) }
	committed := func(offset int64) func(partition) int64 { return func(partition) int64 { return offset } }

	for name, c := range map[string]struct {
		scope scope
		want  string
		run   func(l *ledger)
	}{
		"clean run": {scopeKey, "", func(l *ledger) {
			for _, offset := range []int64{0, 1, 3} { // offset 2 is a marker
				handle(l, offset, "k")
			}
			l.judgeCommit(request, p, 4, func(partition) (string, bool) { return "a", true })
			l.flagShort(l.shortCommits(committed(4)))
			l.flagUnhandled()
		}},
		"commit past an unfinished record": {scopeRecord, ruleCommitPastWork, func(l *ledger) {
			handle(l, 1, "k")
			l.judgeCommit(request, p, 2, nil)
		}},
		"commit past a record written later": {scopeRecord, ruleCommitPastWork, func(l *ledger) {
			for _, offset := range []int64{0, 1, 3} {
				handle(l, offset, "k")
			}
			l.judgeCommit(request, p, 6, nil)
			l.expect(p, 5, "k")
		}},
		"commit by a stale owner": {scopeRecord, ruleStaleOwner, func(l *ledger) {
			handle(l, 0, "k")
			l.judgeCommit(request, p, 1, func(partition) (string, bool) { return "b", false })
		}},
		"stored offset behind the finished records": {scopeRecord, ruleShortCommit, func(l *ledger) {
			handle(l, 0, "k")
			l.flagShort(l.shortCommits(committed(0)))
		}},
		"record never handled": {scopeRecord, ruleLost, func(l *ledger) { l.flagUnhandled() }},
		"key out of order": {scopeKey, ruleKeyOrder, func(l *ledger) {
			handle(l, 1, "k")
		}},
		"one record twice at once": {scopeRecord, ruleOverlap, func(l *ledger) {
			l.begin(a, p, 0, "k")
			l.begin(a, p, 0, "k")
		}},
		"two records at once without order": {scopeRecord, "", func(l *ledger) {
			l.begin(a, p, 1, "k")
			l.begin(b, p, 0, "k")
		}},
		"one key twice at once": {scopeKey, ruleOverlap, func(l *ledger) {
			l.begin(a, p, 0, "k")
			l.begin(b, p, 0, "k")
		}},
		"one partition twice at once": {scopePartition, ruleOverlap, func(l *ledger) {
			l.begin(a, p, 0, "k")
			l.begin(a, p, 1, "other")
		}},
		"record that is not in the log": {scopeRecord, ruleUnknown, func(l *ledger) { l.begin(a, p, 2, "k") }},
		"start too far above the stored position": {scopeRecord, ruleSpan, func(l *ledger) {
			l.judgeSpan(p, 1, 0, 2)
			l.judgeSpan(p, 3, 1, 2)
			l.judgeSpan(p, 3, -1, 2)
		}},
		"early delivery": {scopeRecord, ruleEarly, func(l *ledger) { l.flagEarly(p, 0, time.Second) }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLedger(c.scope, drainBound)
			for _, offset := range []int64{0, 1, 3} {
				l.expect(p, offset, "k")
			}
			c.run(l)
			for rule := range l.violations {
				if rule != c.want {
					t.Errorf("unexpected violation: %s", l.report())
				}
			}
			if c.want != "" && l.violations[c.want] == 0 {
				t.Errorf("violations = %q, want %q", l.report(), c.want)
			}
		})
	}
}
