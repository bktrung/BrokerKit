package kafkastress

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	group  = "stress"
	hotKey = "hot"
)

// broker is a fake Kafka cluster whose offset commits the ledger judges.
type broker struct {
	*kfake.Cluster
	t      *testing.T
	ledger *ledger
	topics []string

	mu   sync.Mutex
	dead []string // names of crashed members
}

func newBroker(t *testing.T, l *ledger, partitions int32, compact bool, topics ...string) *broker {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.GroupMinSessionTimeout(100*time.Millisecond), kfake.SleepOutOfOrder())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	config := map[string]string{}
	if compact {
		config["cleanup.policy"] = "compact"
	}
	for _, topic := range topics {
		if err := cluster.CreateTopic(topic, partitions, config); err != nil {
			t.Fatal(err)
		}
	}
	return &broker{Cluster: cluster, t: t, ledger: l, topics: topics}
}

type corpus struct {
	records  int // per topic and round
	perTxn   int
	keys     int
	hotShare float64
	seed     int64
	pace     time.Duration // pause between the transactions of the second half of a round
}

// fill writes the corpus in transactions. Every transaction leaves a marker in the log, so the
// offsets a consumer sees have gaps. Once members run, tell must be set: the ledger then learns of
// each record from its producer. Before that, learn reads the log back, after any compaction.
func (b *broker) fill(c corpus, round int, tell bool) {
	b.t.Helper()
	random := rand.New(rand.NewSource(c.seed + int64(round)))
	client, err := kgo.NewClient(kgo.SeedBrokers(b.ListenAddrs()...), kgo.TransactionalID("stress-producer"), kgo.ProducerLinger(0))
	if err != nil {
		b.t.Fatal(err)
	}
	defer client.Close()
	ctx := context.Background()
	body := make([]byte, 100)
	for written := 0; written < c.records; written += c.perTxn {
		if tell && written >= c.records/2 {
			time.Sleep(c.pace)
		}
		if err := client.BeginTransaction(); err != nil {
			b.t.Fatal(err)
		}
		for range c.perTxn {
			for _, topic := range b.topics {
				key := fmt.Sprintf("key-%d", random.Intn(c.keys))
				if random.Float64() < c.hotShare {
					key = hotKey
				}
				client.Produce(ctx, &kgo.Record{Topic: topic, Key: []byte(key), Value: body}, func(r *kgo.Record, err error) {
					if err != nil {
						b.t.Errorf("produce: %v", err)
					} else if tell {
						b.ledger.expect(partition{r.Topic, r.Partition}, r.Offset, string(r.Key))
					}
				})
			}
		}
		if err := client.Flush(ctx); err != nil {
			b.t.Fatal(err)
		}
		if err := client.EndTransaction(ctx, kgo.TryCommit); err != nil {
			b.t.Fatal(err)
		}
	}
}

// learn reads the log back outside any group and tells the ledger which records a consumer must
// see.
func (b *broker) learn() {
	b.t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(b.ListenAddrs()...), kgo.ConsumeTopics(b.topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		b.t.Fatal(err)
	}
	defer client.Close()
	for idle := 0; idle < 3; {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		fetches := client.PollFetches(ctx)
		cancel()
		if fetches.NumRecords() == 0 {
			idle++
			continue
		}
		idle = 0
		fetches.EachRecord(func(r *kgo.Record) {
			b.ledger.expect(partition{r.Topic, r.Partition}, r.Offset, string(r.Key))
		})
	}
	if b.ledger.total() == 0 {
		b.t.Fatal("the log is empty")
	}
}

type faultPlan struct {
	commitDelay time.Duration
	failOneIn   int // each of the two failure kinds hits one commit in this many; 0 disables them
}

// watch judges every offset commit, and cuts off requests from crashed members.
func (b *broker) watch(plan faultPlan) {
	var last kmsg.Request
	b.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.OffsetCommit}, Count: -1, Observe: true,
		When: func(r kmsg.Request) bool {
			if r == last { // When runs once per partition of a request
				return true
			}
			last = r
			b.judge(r.(*kmsg.OffsetCommitRequest))
			return true
		},
	})
	if plan.failOneIn > 0 {
		sometimes := func(kmsg.Request) bool { return rand.Intn(plan.failOneIn) == 0 }
		b.Fault(
			// The broker stores this commit and still reports a failure.
			kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Err: kerr.CoordinatorNotAvailable, Count: -1, When: sometimes},
			kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Err: kerr.UnknownServerError, Count: -1, When: sometimes},
		)
	}
	for _, key := range []kmsg.Key{kmsg.OffsetCommit, kmsg.Heartbeat, kmsg.JoinGroup, kmsg.SyncGroup, kmsg.LeaveGroup} {
		b.ControlKey(int16(key), func(r kmsg.Request) (kmsg.Response, error, bool) {
			if b.fromDead(r) {
				b.KeepControl()
				return nil, errors.New("member crashed"), true
			}
			if key == kmsg.OffsetCommit && plan.commitDelay > 0 {
				b.SleepControl(func() { time.Sleep(plan.commitDelay) })
			}
			return nil, nil, false
		})
	}
}

func (b *broker) judge(req *kmsg.OffsetCommitRequest) {
	info := b.GroupInfo(group)
	var owner func(partition) (string, bool)
	if info != nil && req.Generation == info.Epoch {
		owner = func(p partition) (string, bool) {
			other := ""
			for _, m := range info.Members {
				if slices.Contains(m.Assignment[p.topic], p.id) {
					if m.MemberID == req.MemberID {
						return "", true
					}
					other = m.MemberID
				}
			}
			// A partition between owners is still the old owner's to commit.
			return other, other == ""
		}
	}
	for _, topic := range req.Topics {
		for _, p := range topic.Partitions {
			b.ledger.judgeCommit(req, partition{topic.Topic, p.Partition}, p.Offset, owner)
		}
	}
}

func (b *broker) crash(name string) {
	b.mu.Lock()
	b.dead = append(b.dead, name+"-")
	b.mu.Unlock()
}

func (b *broker) bury(name string) {
	b.mu.Lock()
	b.dead = slices.DeleteFunc(b.dead, func(s string) bool { return s == name+"-" })
	b.mu.Unlock()
}

func (b *broker) fromDead(r kmsg.Request) bool {
	var ids []string
	instance := func(s *string) {
		if s != nil {
			ids = append(ids, *s+"-")
		}
	}
	switch r := r.(type) {
	case *kmsg.OffsetCommitRequest:
		ids = append(ids, r.MemberID)
		instance(r.InstanceID)
	case *kmsg.HeartbeatRequest:
		ids = append(ids, r.MemberID)
		instance(r.InstanceID)
	case *kmsg.JoinGroupRequest:
		ids = append(ids, r.MemberID)
		instance(r.InstanceID)
	case *kmsg.SyncGroupRequest:
		ids = append(ids, r.MemberID)
		instance(r.InstanceID)
	case *kmsg.LeaveGroupRequest:
		ids = append(ids, r.MemberID)
		for _, m := range r.Members {
			ids = append(ids, m.MemberID)
			instance(m.InstanceID)
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(ids, func(id string) bool {
		return slices.ContainsFunc(b.dead, func(prefix string) bool { return strings.HasPrefix(id, prefix) })
	})
}

// checkSpan flags a record that started too far above the stored position. It counts records and not
// offsets, because a crash repeats nothing in a gap.
func (b *broker) checkSpan(p partition, offset int64, span int) {
	if span == 0 {
		return
	}
	b.ledger.judgeSpan(p, offset, b.committed()(p), span)
}

func (b *broker) committed() func(partition) int64 {
	info := b.GroupInfo(group)
	return func(p partition) int64 {
		if info == nil {
			return -1
		}
		if c, ok := info.Commits[p.topic][p.id]; ok {
			return c.Offset
		}
		return -1
	}
}

// awaitCommits waits for the stored offsets to cover the finished records. A new owner may first
// have to replay what a crashed member finished but never committed.
func (b *broker) awaitCommits(bound time.Duration) []string {
	deadline := time.Now().Add(bound)
	for {
		short := b.ledger.shortCommits(b.committed())
		if len(short) == 0 || time.Now().After(deadline) {
			return short
		}
		time.Sleep(20 * time.Millisecond)
	}
}
