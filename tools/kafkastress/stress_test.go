package kafkastress

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"
)

type scenario struct {
	scope      scope
	partitions int32
	topics     []string
	compact    bool
	corpus     corpus
	faults     faultPlan
	member     memberConfig
	churn      bool
	bound      time.Duration
}

func rough() load {
	return load{
		base: 10 * time.Millisecond, slow: 300 * time.Millisecond, slowShare: 0.01,
		hang: 2500 * time.Millisecond, hangShare: 0.001, requeueShare: 0.003, abandonShare: 0.001,
	}
}

func runScenario(t *testing.T, s scenario) *ledger {
	t.Helper()
	l := newLedger(s.scope, drainBound)
	b := newBroker(t, l, s.partitions, s.compact, s.topics...)
	b.fill(s.corpus)
	if s.compact {
		b.Compact()
	}
	b.learn()
	b.watch(s.faults)

	start := time.Now()
	members := []*member{join(t, b, "a", s.member), join(t, b, "b", s.member)}
	random := rand.New(rand.NewSource(s.corpus.seed))
	var cleanup sync.WaitGroup
	joins, crashes := 0, 0
	for l.remaining() > 0 && time.Since(start) < s.bound {
		if !s.churn {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		joins++
		m := join(t, b, fmt.Sprintf("c%d", joins), s.member)
		for until := time.Now().Add(time.Duration(3500+random.Intn(1500)) * time.Millisecond); time.Now().Before(until) && l.remaining() > 0; {
			time.Sleep(20 * time.Millisecond)
		}
		if random.Intn(2) == 0 {
			crashes++
			m.crash(&cleanup)
		} else {
			m.stop()
			members = append(members, m)
		}
	}
	elapsed := time.Since(start)
	if n := l.remaining(); n > 0 && s.member.fault == faultNone {
		t.Errorf("%d records still not handled after %s", n, s.bound)
	}
	short := b.awaitCommits(8 * time.Second)
	l.flagShort(short)
	l.flagUnhandled()

	var reopens int64
	for _, m := range members[:2] {
		if s.member.fault == faultNeverAck {
			m.release() // the record it keeps would hold up a stop
			continue
		}
		m.stop()
	}
	for _, m := range members {
		reopens += m.reopens.Load()
		if m.stopErr != nil {
			t.Errorf("%s: stop: %v", m.name, m.stopErr)
		}
	}
	cleanup.Wait()
	t.Logf("%d records in %.1fs, %d repeats, %d joins, %d crashes, %d commits, %d overruns, %d reopened consumers",
		l.total(), elapsed.Seconds(), l.handled-l.unique, joins, crashes, l.commits, l.overruns, reopens)
	return l
}

func TestStress(t *testing.T) {
	base := scenario{
		scope: scopePartition, partitions: 8, topics: []string{"orders"},
		corpus: corpus{records: 5000, perTxn: 100, keys: 1000, hotShare: 0.05, seed: 1},
		faults: faultPlan{commitDelay: 2 * time.Millisecond, failOneIn: 60},
		member: memberConfig{workers: 32, prefetch: 64, load: rough()},
		churn:  true, bound: 80 * time.Second,
	}
	for name, change := range map[string]func(*scenario){
		"one topic":         func(*scenario) {},
		"static membership": func(s *scenario) { s.member.static = true },
		"compacted log": func(s *scenario) {
			s.compact = true
			s.corpus.hotShare = 0
			s.corpus.records = 8000
			s.corpus.keys = 5000
		},
		"two topics and a delay": func(s *scenario) {
			s.topics = []string{"orders", "orders.retry"}
			s.corpus.records = 2500
			s.member.delays = map[string]time.Duration{"orders.retry": 3 * time.Second}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := base
			change(&s)
			if report := runScenario(t, s).report(); report != "" {
				t.Error(report)
			}
		})
	}
}

// TestLedgerCatchesBrokenMembers proves the checks in TestStress can fail.
func TestLedgerCatchesBrokenMembers(t *testing.T) {
	for broken, rule := range map[fault]string{
		faultAckEarly: ruleCommitPastWork,
		faultDrop:     ruleLost,
		faultOverlap:  ruleOverlap,
		faultNeverAck: ruleLost,
	} {
		t.Run(string(broken), func(t *testing.T) {
			t.Parallel()
			l := runScenario(t, scenario{
				scope: scopePartition, partitions: 4, topics: []string{"orders"},
				corpus: corpus{records: 800, perTxn: 50, keys: 100, seed: 1},
				member: memberConfig{workers: 8, prefetch: 16, load: load{base: 5 * time.Millisecond}, fault: broken},
				bound:  8 * time.Second,
			})
			if !strings.Contains(l.report(), rule) {
				t.Errorf("violations = %q, want %q", l.report(), rule)
			}
		})
	}
}
