package kafkastress

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/drivers/kafka"
)

const (
	coreGroup       = "billing"
	coreTopic       = "brokerkit.test.orders.medium"
	coreRetries     = "brokerkit.test.orders.billing.medium.retry.1"
	coreDeadLetters = "brokerkit.test.orders.dlq.billing"
	corePartitions  = 4
)

// handling is one handler call.
type handling struct {
	instance   string
	record     int
	start, end time.Time // end is zero while the handler runs
	attempt    int       // of this record, counted here
	err        error
}

// handlings records every handler call of every instance.
type handlings struct {
	mu   sync.Mutex
	all  []*handling
	seen map[int]int
}

func newHandlings() *handlings { return &handlings{seen: map[int]int{}} }

// handler wraps work, which decides how the call ends.
func (h *handlings) handler(instance string, work func(*handling) error) brokerkit.Handler {
	return brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
		var body struct{ N int }
		if err := event.Decode(&body); err != nil {
			return err
		}
		h.mu.Lock()
		h.seen[body.N]++
		call := &handling{instance: instance, record: body.N, start: time.Now(), attempt: h.seen[body.N]}
		h.all = append(h.all, call)
		h.mu.Unlock()
		err := work(call)
		h.mu.Lock()
		call.end, call.err = time.Now(), err
		h.mu.Unlock()
		return err
	})
}

func (h *handlings) calls() []handling {
	h.mu.Lock()
	defer h.mu.Unlock()
	calls := make([]handling, len(h.all))
	for i, call := range h.all {
		calls[i] = *call
	}
	return calls
}

func (h *handlings) count(match func(handling) bool) (count int) {
	for _, call := range h.calls() {
		if match(call) {
			count++
		}
	}
	return count
}

func (h *handlings) times(record int) int {
	return h.count(func(c handling) bool { return c.record == record })
}

// started returns how many different records a handler has been called for, and succeeded how many of
// them have been handled without an error.
func (h *handlings) started() int { return h.distinct(func(handling) bool { return true }) }

func (h *handlings) succeeded() int {
	return h.distinct(func(c handling) bool { return !c.end.IsZero() && c.err == nil })
}

func (h *handlings) distinct(match func(handling) bool) int {
	records := map[int]struct{}{}
	for _, call := range h.calls() {
		if match(call) {
			records[call.record] = struct{}{}
		}
	}
	return len(records)
}

// instance describes one process of the service.
type instance struct {
	name    string
	static  bool
	workers int
	queue   int           // records taken on per worker, the default if zero
	timeout time.Duration // of a handler, 13 s if zero
	mode    brokerkit.Mode
	retry   brokerkit.RetryConfig
	handler brokerkit.Handler
}

func (in instance) handlerTimeout() time.Duration { return cmp.Or(in.timeout, 13*time.Second) }

type subscriber struct {
	client *brokerkit.Client
	runner *brokerkit.Runner
	done   chan error

	mu      sync.Mutex
	notices []string
}

// assignments counts the reports that the instance was given partitions.
func (s *subscriber) assignments() (count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, notice := range s.notices {
		if strings.Contains(notice, "kafka partitions assigned") {
			count++
		}
	}
	return count
}

func coreClient(t *testing.T, b *broker, in instance, onError func(context.Context, *brokerkit.Event, error)) *brokerkit.Client {
	t.Helper()
	client, err := brokerkit.New(context.Background(), brokerkit.Config{
		Env: "test", Service: "billing", InstanceID: in.name,
		Broker: brokerkit.BrokerConfig{
			Driver: "kafka", Endpoints: b.ListenAddrs(), ConnectTimeout: 5 * time.Second,
			DriverOptions: map[string]string{"kafka.staticMembership": strconv.FormatBool(in.static)},
		},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json"},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: in.handlerTimeout() + time.Second, HandlerGrace: time.Second, CloseTimeout: 5 * time.Second, RebalanceDrainTimeout: 3 * time.Second,
		},
	}, brokerkit.WithDriver(kafka.Driver{}), brokerkit.WithTopology(brokerkit.TopologyNone),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))), brokerkit.WithErrorHandler(onError))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func subscribe(t *testing.T, b *broker, in instance) *subscriber {
	t.Helper()
	s := &subscriber{done: make(chan error, 1)}
	s.client = coreClient(t, b, in, func(_ context.Context, _ *brokerkit.Event, err error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.notices = append(s.notices, err.Error())
	})
	runner, err := s.client.Subscribe(context.Background(), brokerkit.Subscription{
		Name: coreGroup, Topics: []string{"orders"}, Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		Mode: in.mode, Concurrency: in.workers, Fairness: brokerkit.FairnessConfig{PrefetchFactor: in.queue}, HandlerTimeout: in.handlerTimeout(), Retry: in.retry,
		Handlers: map[string]brokerkit.Handler{"orders.v1": in.handler},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.runner = runner
	go func() { s.done <- runner.Run(context.Background()) }()
	return s
}

func (s *subscriber) close(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.client.Close(ctx); err != nil {
		t.Errorf("close: %v", err)
	}
}

func (s *subscriber) stop(t *testing.T) {
	t.Helper()
	s.close(t)
	if err := <-s.done; err != nil {
		t.Errorf("Run returned %v", err)
	}
}

// readBack passes every record of a topic to visit.
func readBack(t *testing.T, b *broker, topic string, visit func(*kgo.Record)) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(b.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for ctx.Err() == nil {
		client.PollFetches(ctx).EachRecord(visit)
	}
}

func deadLetters(t *testing.T, b *broker) (count int) {
	t.Helper()
	readBack(t, b, coreDeadLetters, func(*kgo.Record) { count++ })
	return count
}

func eventually(t *testing.T, bound time.Duration, what string, holds func() bool) {
	t.Helper()
	for deadline := time.Now().Add(bound); !holds(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no %s within %s", what, bound)
		}
	}
}

// newCoreBroker returns a broker that holds records numbered from 0. Each has its number as its key.
func newCoreBroker(t *testing.T, records int) *broker {
	t.Helper()
	b := newBroker(t, newLedger(scopeRecord, drainBound), corePartitions, false, coreTopic, coreRetries)
	if err := b.CreateTopic(coreDeadLetters, 1, nil); err != nil {
		t.Fatal(err)
	}
	client := coreClient(t, b, instance{name: "publisher"}, func(context.Context, *brokerkit.Event, error) {})
	for n := range records {
		if _, err := client.Publisher().Publish(context.Background(), "orders.v1", map[string]int{"N": n}, brokerkit.WithTopic("orders"), brokerkit.WithKey(strconv.Itoa(n))); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	return b
}

// partitionsOf maps every record number to its partition.
func partitionsOf(t *testing.T, b *broker) map[int]int32 {
	t.Helper()
	partitions := map[int]int32{}
	readBack(t, b, coreTopic, func(r *kgo.Record) {
		n, err := strconv.Atoi(string(r.Key))
		if err != nil {
			t.Fatal(err)
		}
		partitions[n] = r.Partition
	})
	return partitions
}

// holds returns the main partitions of an instance in a stable group of the given size.
func holds(b *broker, name string, members int) []int32 {
	info := b.GroupInfo(coreGroup)
	if info == nil || info.State != "Stable" || len(info.Members) != members {
		return nil
	}
	for _, member := range info.Members {
		if member.ClientID == name {
			return member.Assignment[coreTopic]
		}
	}
	return nil
}

func (b *broker) refuseDeadLetters(code *kerr.Error, count int) *kfake.FaultHandle {
	return b.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: coreDeadLetters, Err: code, Count: count})
}

func (s *subscriber) awaitHold(t *testing.T) time.Time {
	t.Helper()
	eventually(t, 30*time.Second, "hold", func() bool {
		err := s.client.Ready(context.Background())
		return err != nil && strings.Contains(err.Error(), "waits to publish a retry or dead-letter copy")
	})
	return time.Now()
}

// TestUnwritableDeadLetterTopic pins that a dead-letter topic nobody can write to pauses the
// subscription, without a restart, a repeat or a loss.
func TestUnwritableDeadLetterTopic(t *testing.T) {
	t.Parallel()
	const (
		records = 500
		bad     = 100 // the record whose handler fails for good
		workers = 4
		work    = 100 * time.Millisecond // leaves records to start after the 5 s that can pass before a hold
	)
	billing := func(h *handlings) instance {
		return instance{name: "billing", workers: workers, retry: brokerkit.RetryConfig{MaxAttempts: 1}, handler: h.handler("billing", func(c *handling) error {
			time.Sleep(work)
			if c.record == bad {
				return brokerkit.Terminal(errors.New("bad record"))
			}
			return nil
		})}
	}
	for name, code := range map[string]*kerr.Error{
		"not authorized": kerr.TopicAuthorizationFailed, "not enough replicas": kerr.NotEnoughReplicas,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, h := newCoreBroker(t, records), newHandlings()
			fault := b.refuseDeadLetters(code, -1)
			s := subscribe(t, b, billing(h))
			from := s.awaitHold(t).Add(100 * time.Millisecond) // the dispatch loop may just have passed its check
			time.Sleep(8 * time.Second)
			until := time.Now()
			if left := records - h.started(); left < 2*workers {
				t.Fatalf("only %d records were left to start during the hold", left)
			}
			if n := h.count(func(c handling) bool { return c.start.After(from) && c.start.Before(until) }); n > 0 {
				t.Errorf("%d handlers started during the hold", n)
			}
			if err := s.client.Health(context.Background()); err != nil {
				t.Errorf("Health during the hold: %v", err)
			}
			select {
			case err := <-s.done:
				t.Fatalf("Run returned %v during the hold", err)
			default:
			}
			fault.Remove()
			eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.started() == records })
			eventually(t, 5*time.Second, "readiness", func() bool { return s.client.Ready(context.Background()) == nil })
			s.stop(t)
			for n := range records {
				if times := h.times(n); times != 1 {
					t.Errorf("record %d was handled %d times", n, times)
				}
			}
			if copies := deadLetters(t, b); copies != 1 {
				t.Errorf("%d dead letters, want 1", copies)
			}
		})
	}

	for name, block := range map[string]func(b *broker) (heal func()){
		"drain, not enough replicas": func(b *broker) func() {
			return b.refuseDeadLetters(kerr.NotEnoughReplicas, -1).Remove
		},
		"drain, one copy may be written": func(b *broker) func() {
			b.refuseDeadLetters(kerr.NotEnoughReplicasAfterAppend, 1)
			return b.refuseDeadLetters(kerr.NotEnoughReplicas, -1).Remove
		},
		"drain, no answer": func(b *broker) func() {
			healed := make(chan struct{})
			// Only dead letters are written once the corpus is.
			b.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
				b.SleepControl(func() { <-healed })
				return nil, nil, false
			})
			return func() { close(healed) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, h := newCoreBroker(t, records), newHandlings()
			heal := block(b)
			s := subscribe(t, b, billing(h))
			s.awaitHold(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := s.runner.Drain(ctx); err != nil {
				t.Errorf("Drain: %v", err)
			}
			s.stop(t)
			heal()
			before := h.times(bad)
			next := subscribe(t, b, billing(h))
			eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.started() == records && h.times(bad) > before })
			eventually(t, 5*time.Second, "readiness", func() bool { return next.client.Ready(context.Background()) == nil })
			next.stop(t)
			if copies := deadLetters(t, b); copies < 1 {
				t.Error("the failed record has no dead letter")
			}
		})
	}
}

// TestHungHandlerDuringRebalance hangs one handler on every partition of an instance while a second
// one joins. The new owner must run the hung records again, and nobody may run a record twice at once
// apart from those.
func TestHungHandlerDuringRebalance(t *testing.T) {
	t.Parallel()
	for name, mode := range map[string]brokerkit.Mode{"unordered": brokerkit.Unordered, "ordered by key": brokerkit.OrderedByKey} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const records = 300
			b, h := newCoreBroker(t, records), newHandlings()
			partitions := partitionsOf(t, b)
			var mu sync.Mutex
			hung := map[int32]int{}
			release := make(chan struct{})
			first := subscribe(t, b, instance{name: "first", workers: 8, queue: 25, timeout: 2 * time.Minute, mode: mode, handler: h.handler("first", func(c *handling) error {
				mu.Lock()
				partition := partitions[c.record]
				_, taken := hung[partition]
				if !taken {
					hung[partition] = c.record
				}
				mu.Unlock()
				if !taken {
					<-release
					return nil
				}
				select { // slow, so its queue still holds records when it loses a partition
				case <-release:
				case <-time.After(500 * time.Millisecond):
				}
				return nil
			})})
			eventually(t, 20*time.Second, "hung handler on every partition", func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(hung) == corePartitions
			})
			second := subscribe(t, b, instance{name: "second", workers: 8, timeout: 2 * time.Minute, mode: mode, handler: h.handler("second", func(*handling) error {
				time.Sleep(20 * time.Millisecond)
				return nil
			})})
			var moved []int32
			eventually(t, 30*time.Second, "partitions for the second instance", func() bool {
				moved = holds(b, "second", 2)
				return len(moved) > 0
			})
			movedRecords := 0
			for _, partition := range partitions {
				if slices.Contains(moved, partition) {
					movedRecords++
				}
			}
			eventually(t, 60*time.Second, "end of the moved partitions", func() bool {
				return h.distinct(func(c handling) bool {
					return slices.Contains(moved, partitions[c.record]) && !c.end.IsZero()
				}) == movedRecords
			})
			for _, partition := range moved {
				if n := h.count(func(c handling) bool { return c.instance == "second" && c.record == hung[partition] }); n != 1 {
					t.Errorf("the new owner of partition %d ran its hung record %d times, want 1", partition, n)
				}
			}
			close(release)
			eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.succeeded() == records })
			first.stop(t)
			second.stop(t)

			calls := h.calls()
			taken := map[int32]time.Time{} // first handler of the new owner per partition
			for _, c := range calls {
				if partition := partitions[c.record]; c.instance == "second" && (taken[partition].IsZero() || c.start.Before(taken[partition])) {
					taken[partition] = c.start
				}
			}
			for i, a := range calls {
				partition := partitions[a.record]
				if from := taken[partition]; a.instance == "first" && !from.IsZero() && a.start.After(from) {
					t.Errorf("the old owner started record %d of partition %d after the new owner had begun", a.record, partition)
				}
				for _, c := range calls[i+1:] {
					if a.record == c.record && a.start.Before(c.end) && c.start.Before(a.end) && a.record != hung[partition] {
						t.Errorf("record %d ran twice at once", a.record)
					}
				}
			}
		})
	}
}

// TestDelayedRetries fails every fifth record once.
func TestDelayedRetries(t *testing.T) {
	t.Parallel()
	const (
		records = 2000
		delay   = 2 * time.Second
	)
	b, h := newCoreBroker(t, records), newHandlings()
	s := subscribe(t, b, instance{
		name: "billing", workers: 32, retry: brokerkit.RetryConfig{MaxAttempts: 2, Tiers: []time.Duration{delay}},
		handler: h.handler("billing", func(c *handling) error {
			if c.record%5 == 0 && c.attempt == 1 {
				return errors.New("fails once")
			}
			return nil
		}),
	})
	eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.succeeded() == records })
	s.stop(t)
	failed := map[int]time.Time{}
	for _, c := range h.calls() {
		if c.err != nil {
			failed[c.record] = c.end
		}
	}
	if len(failed) != records/5 {
		t.Errorf("%d records failed once, want %d", len(failed), records/5)
	}
	for _, c := range h.calls() {
		if at, retried := failed[c.record]; retried && c.err == nil && c.start.Sub(at) < delay {
			t.Errorf("record %d came back after %s, before its delay of %s", c.record, c.start.Sub(at), delay)
		}
	}
}

// TestStaticMemberRestart restarts one of two instances with static membership.
func TestStaticMemberRestart(t *testing.T) {
	t.Parallel()
	const records = 1000
	begin := func(t *testing.T) (b *broker, h *handlings, open func(name string) *subscriber) {
		b, h = newCoreBroker(t, records), newHandlings()
		return b, h, func(name string) *subscriber {
			return subscribe(t, b, instance{name: name, static: true, workers: 4, handler: h.handler(name, func(*handling) error {
				time.Sleep(50 * time.Millisecond)
				return nil
			})})
		}
	}
	bothHold := func(b *broker) func() bool {
		return func() bool {
			return len(holds(b, "a", 2)) > 0 && len(holds(b, "a", 2))+len(holds(b, "b", 2)) == corePartitions
		}
	}
	t.Run("after a drain", func(t *testing.T) {
		t.Parallel()
		b, h, open := begin(t)
		first, other := open("a"), open("b")
		eventually(t, 30*time.Second, "two members", bothHold(b))
		before := other.assignments()
		first.stop(t)
		eventually(t, 10*time.Second, "takeover", func() bool { return len(holds(b, "b", 1)) == corePartitions })
		next := open("a")
		eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.succeeded() == records })
		eventually(t, 30*time.Second, "two members again", bothHold(b))
		next.stop(t)
		other.stop(t)
		// A drain gives the assignment up, so the other instance takes over in between.
		if other.assignments() == before {
			t.Error("the other instance saw no rebalance, so the next case proves nothing")
		}
	})
	t.Run("while the old one runs", func(t *testing.T) {
		t.Parallel()
		b, h, open := begin(t)
		first, other := open("a"), open("b")
		eventually(t, 30*time.Second, "two members", bothHold(b))
		time.Sleep(time.Second) // the last assignment report is on its way
		before := other.assignments()
		next := open("a")
		member := func() string {
			for _, m := range b.GroupInfo(coreGroup).Members {
				if m.ClientID == "a" {
					return m.MemberID
				}
			}
			return ""
		}
		select {
		case err := <-first.done:
			if err == nil {
				t.Error("the replaced instance stopped without an error")
			}
		case <-time.After(30 * time.Second):
			t.Fatal("the replaced instance still runs")
		}
		replacement := member()
		first.close(t)
		eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.succeeded() == records })
		time.Sleep(4 * time.Second) // a member learns of a rebalance at its next heartbeat, 3 seconds apart at most
		if got := other.assignments(); got != before {
			t.Errorf("the other instance was given partitions %d times", got-before)
		}
		if now := member(); now != replacement || !bothHold(b)() {
			t.Errorf("the new instance had to join again: member %q, before %q", now, replacement)
		}
		next.stop(t)
		other.stop(t)
	})
}
