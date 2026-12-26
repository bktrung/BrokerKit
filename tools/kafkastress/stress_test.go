package kafkastress

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/driver"
)

type scenario struct {
	scope      scope
	partitions int32
	topics     []string
	compact    bool
	corpus     corpus
	faults     faultPlan
	member     memberConfig
	churn      int // members that join and leave again, each after another round of records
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
	b.fill(s.corpus, 0, false)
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
	for ; joins < s.churn; joins++ {
		// Every round has records of its own, written while its member joins and leaves. A fast
		// driver would otherwise be done before the group ever rebalances.
		var publishing sync.WaitGroup
		publishing.Go(func() { b.fill(s.corpus, joins+1, true) })
		m := join(t, b, fmt.Sprintf("c%d", joins+1), s.member)
		time.Sleep(time.Duration(3500+random.Intn(1500)) * time.Millisecond)
		if joins%2 == 0 {
			crashes++
			m.crash(&cleanup)
		} else {
			m.stop()
			members = append(members, m)
		}
		publishing.Wait()
	}
	for l.remaining() > 0 && time.Since(start) < s.bound {
		time.Sleep(20 * time.Millisecond)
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
	t.Parallel()
	base := scenario{
		scope: scopeRecord, partitions: 8, topics: []string{"orders"},
		corpus: corpus{records: 2000, perTxn: 25, keys: 1000, hotShare: 0.05, seed: 1, pace: 100 * time.Millisecond},
		faults: faultPlan{commitDelay: 2 * time.Millisecond, failOneIn: 60},
		member: memberConfig{ordering: driver.OrderingNone, workers: 32, prefetch: 64, load: rough()},
		churn:  6, bound: 80 * time.Second,
	}
	byKey := func(s *scenario) { s.scope, s.member.ordering = scopeKey, driver.OrderingKey }
	twoTopics := func(s *scenario) {
		s.topics = []string{"orders", "orders.retry"}
		s.corpus.records = 1000
		s.member.delays = map[string]time.Duration{"orders.retry": 3 * time.Second}
	}
	for name, change := range map[string]func(*scenario){
		"no order":     func(*scenario) {},
		"order by key": byKey,
		"order by partition": func(s *scenario) {
			s.scope, s.member.ordering = scopePartition, driver.OrderingPartition
			s.corpus.records = 700
		},
		"narrow window":     func(s *scenario) { s.member.span = 50 },
		"static membership": func(s *scenario) { s.member.static = true },
		"compacted log by key": func(s *scenario) {
			byKey(s)
			s.compact, s.corpus.hotShare, s.corpus.keys, s.member.span = true, 0, 700, 50
		},
		"two topics and a delay":        twoTopics,
		"two topics and a delay by key": func(s *scenario) { byKey(s); twoTopics(s) },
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

// TestLedgerCatchesBrokenMembers proves the checks in TestStress can fail, and that they pass for a
// member that breaks nothing.
func TestLedgerCatchesBrokenMembers(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		fault    fault
		ordering driver.Ordering
		scope    scope
		rule     string
	}{
		"no fault":               {faultNone, driver.OrderingPartition, scopePartition, ""},
		string(faultAckEarly):    {faultAckEarly, driver.OrderingPartition, scopePartition, ruleCommitPastWork},
		string(faultDrop):        {faultDrop, driver.OrderingPartition, scopePartition, ruleLost},
		string(faultOverlap):     {faultOverlap, driver.OrderingPartition, scopePartition, ruleOverlap},
		"overlap within one key": {faultOverlap, driver.OrderingKey, scopeKey, ruleOverlap},
		string(faultNeverAck):    {faultNeverAck, driver.OrderingPartition, scopePartition, ruleLost},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			report := runScenario(t, scenario{
				scope: c.scope, partitions: 4, topics: []string{"orders"},
				corpus: corpus{records: 800, perTxn: 50, keys: 100, seed: 1},
				member: memberConfig{ordering: c.ordering, workers: 8, prefetch: 16, load: load{base: 5 * time.Millisecond}, fault: c.fault},
				bound:  8 * time.Second,
			}).report()
			if (c.rule == "") != (report == "") || !strings.Contains(report, c.rule) {
				t.Errorf("violations = %q, want %q", report, c.rule)
			}
		})
	}
}
