package kafkastress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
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
	coreTopic       = "brokerkit.test.orders.medium"
	coreDeadLetters = "brokerkit.test.orders.dlq.billing"
	coreRecords     = 500
	coreBad         = 100 // the record whose handler fails for good
	coreWorkers     = 2
	coreWork        = 50 * time.Millisecond // leaves work to do after the 5 s that start a hold
)

// handled records every handler call.
type handled struct {
	mu     sync.Mutex
	starts map[int][]time.Time
}

func (h *handled) handler(_ context.Context, event *brokerkit.Event) error {
	var body struct{ N int }
	if err := event.Decode(&body); err != nil {
		return err
	}
	h.mu.Lock()
	h.starts[body.N] = append(h.starts[body.N], time.Now())
	h.mu.Unlock()
	time.Sleep(coreWork)
	if body.N == coreBad {
		return brokerkit.Terminal(errors.New("bad record"))
	}
	return nil
}

func (h *handled) between(from, to time.Time) (count int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, starts := range h.starts {
		for _, at := range starts {
			if at.After(from) && at.Before(to) {
				count++
			}
		}
	}
	return count
}

func (h *handled) distinct() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.starts)
}

func (h *handled) times(n int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.starts[n])
}

type subscriber struct {
	client *brokerkit.Client
	runner *brokerkit.Runner
	done   chan error
}

func coreClient(t *testing.T, b *broker) *brokerkit.Client {
	t.Helper()
	client, err := brokerkit.New(context.Background(), brokerkit.Config{
		Env: "test", Service: "billing",
		Broker:   brokerkit.BrokerConfig{Driver: "kafka", Endpoints: b.ListenAddrs(), ConnectTimeout: 5 * time.Second},
		Topology: brokerkit.TopologyConfig{Priorities: []brokerkit.Priority{brokerkit.PriorityMedium}},
		Codec:    brokerkit.CodecConfig{Default: "json"},
		Lifecycle: brokerkit.LifecycleConfig{
			DrainTimeout: 14 * time.Second, HandlerGrace: time.Second, CloseTimeout: 5 * time.Second, RebalanceDrainTimeout: 3 * time.Second,
		},
	}, brokerkit.WithDriver(kafka.Driver{}), brokerkit.WithTopology(brokerkit.TopologyNone),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func subscribe(t *testing.T, b *broker, h *handled) *subscriber {
	t.Helper()
	s := &subscriber{client: coreClient(t, b), done: make(chan error, 1)}
	runner, err := s.client.Subscribe(context.Background(), brokerkit.Subscription{
		Name: "billing", Topics: []string{"orders"}, Priorities: []brokerkit.Priority{brokerkit.PriorityMedium},
		Concurrency: coreWorkers, HandlerTimeout: 5 * time.Second, Retry: brokerkit.RetryConfig{MaxAttempts: 1},
		Handlers: map[string]brokerkit.Handler{"orders.v1": brokerkit.HandlerFunc(h.handler)},
	})
	if err != nil {
		t.Fatal(err)
	}
	s.runner = runner
	go func() { s.done <- runner.Run(context.Background()) }()
	return s
}

func (s *subscriber) stop(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := s.client.Close(ctx); err != nil {
		t.Errorf("close: %v", err)
	}
	if err := <-s.done; err != nil {
		t.Errorf("Run returned %v", err)
	}
}

// deadLetters reads the dead-letter topic back.
func deadLetters(t *testing.T, b *broker) (count int) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(b.ListenAddrs()...), kgo.ConsumeTopics(coreDeadLetters), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for ctx.Err() == nil {
		count += client.PollFetches(ctx).NumRecords()
	}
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

func newCoreBroker(t *testing.T) *broker {
	t.Helper()
	b := newBroker(t, newLedger(scopeRecord, drainBound), 4, false, coreTopic)
	if err := b.CreateTopic(coreDeadLetters, 1, nil); err != nil {
		t.Fatal(err)
	}
	publisher := coreClient(t, b)
	for n := range coreRecords {
		if _, err := publisher.Publisher().Publish(context.Background(), "orders.v1", map[string]int{"N": n}, brokerkit.WithTopic("orders"), brokerkit.WithKey(fmt.Sprint(n))); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisher.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	return b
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
	for name, code := range map[string]*kerr.Error{
		"not authorized": kerr.TopicAuthorizationFailed, "not enough replicas": kerr.NotEnoughReplicas,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, h := newCoreBroker(t), &handled{starts: map[int][]time.Time{}}
			fault := b.refuseDeadLetters(code, -1)
			s := subscribe(t, b, h)
			from := s.awaitHold(t).Add(100 * time.Millisecond) // the dispatch loop may just have passed its check
			time.Sleep(8 * time.Second)
			until := time.Now()
			if left := coreRecords - h.distinct(); left < 2*coreWorkers {
				t.Fatalf("only %d records were left to start during the hold", left)
			}
			if n := h.between(from, until); n > 0 {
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
			eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.distinct() == coreRecords })
			eventually(t, 5*time.Second, "readiness", func() bool { return s.client.Ready(context.Background()) == nil })
			s.stop(t)
			for n := range coreRecords {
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
			b, h := newCoreBroker(t), &handled{starts: map[int][]time.Time{}}
			heal := block(b)
			s := subscribe(t, b, h)
			s.awaitHold(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if err := s.runner.Drain(ctx); err != nil {
				t.Errorf("Drain: %v", err)
			}
			s.stop(t)
			heal()
			before := h.times(coreBad)
			next := subscribe(t, b, h)
			eventually(t, 60*time.Second, "end of the corpus", func() bool { return h.distinct() == coreRecords && h.times(coreBad) > before })
			eventually(t, 5*time.Second, "readiness", func() bool { return next.client.Ready(context.Background()) == nil })
			next.stop(t)
			if copies := deadLetters(t, b); copies < 1 {
				t.Error("the failed record has no dead letter")
			}
		})
	}
}
