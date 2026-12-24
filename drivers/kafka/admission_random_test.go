package kafka

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

// TestNoAllowedRecordIsForgotten runs random events against the consumer. After each one, a record that
// may be handed out must be handed out, or something must be set that hands it out later: the mark of the
// budget that refused it, or the end of a hold.
func TestNoAllowedRecordIsForgotten(t *testing.T) {
	topics := []string{testTopic, "retry", "other"}
	orderings := []driver.Ordering{driver.OrderingNone, driver.OrderingKey, driver.OrderingPartition}
	for seed := range uint64(300) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 7)) //nolint:gosec // the events must repeat for a seed
			budgets, sum := make(map[string]int), 0
			for _, topic := range topics {
				budgets[topic] = 1 + random.IntN(4)
				sum += budgets[topic]
			}
			w := newTestWindow(t, driver.ConsumerConfig{
				Prefetch: random.IntN(sum + 1), Destinations: topics, PerDestination: budgets,
				Ordering: orderings[seed%3], Delays: map[string]time.Duration{"retry": 50 * time.Millisecond},
			})
			w.rules.span = int64(2 + random.IntN(8))
			w.rebalanceDrainTimeout = 30 * time.Millisecond
			commitsFail := false
			w.log.respond(func(_ context.Context, _ int, points commitPoints) commitErrors {
				if commitsFail {
					return failAll(points, errCommitResponseMissing)
				}
				return nil
			})
			w.pollDone = make(chan struct{})
			holdsDone := make(chan struct{})
			go func() {
				defer close(holdsDone)
				w.headHoldLoop()
			}()
			defer func() {
				close(w.pollDone)
				<-holdsDone
			}()

			ctx := context.Background()
			offsets := make(map[partitionKey]int64)
			var held []driver.InboundMessage
			for step := range 150 {
				topic := topics[random.IntN(len(topics))]
				key := partitionKey{destination: topic, partition: random.Int32N(4)}
				partitions := map[string][]int32{topic: {key.partition}}
				event := random.IntN(12)
				switch event {
				case 0:
					w.mu.Lock()
					_, owned := w.owned[key]
					w.mu.Unlock()
					if !owned {
						w.onPartitionsAssigned(ctx, nil, partitions)
					}
				case 1:
					if random.IntN(2) == 0 {
						w.onPartitionsRevoked(ctx, nil, partitions)
					} else {
						w.onPartitionsLost(ctx, nil, partitions)
					}
				case 2, 3, 4:
					var records []*kgo.Record
					for range 1 + random.IntN(5) {
						offsets[key]++
						if random.IntN(3) == 0 { // compaction leaves gaps
							offsets[key] += int64(random.IntN(12))
						}
						record := testRecord(key, offsets[key])
						record.Key = fmt.Append(nil, random.IntN(3))
						record.Timestamp = time.Now().Add(-time.Duration(random.IntN(60)) * time.Millisecond)
						records = append(records, record)
					}
					w.handleFetches(kafkaTestFetches(t, topic, key.partition, 0, records...))
				case 5:
					if random.IntN(3) == 0 {
						require.NoError(t, w.Pause(topic))
					} else {
						require.NoError(t, w.Resume(topic))
					}
				case 6:
					time.Sleep(time.Duration(random.IntN(40)) * time.Millisecond)
				case 7:
					commitsFail = random.IntN(3) == 0
					if !commitsFail {
						w.committer.turn <- struct{}{}
						w.round(ctx)
						<-w.committer.turn
					}
				default:
					held = append(held, w.received()...)
					if len(held) == 0 {
						break
					}
					i := random.IntN(len(held))
					message := held[i]
					held = append(held[:i], held[i+1:]...)
					// Losing the partition, or a commit made to fail, is a valid result here.
					if message.Settle.(driver.Starter).Start() == nil && random.IntN(4) == 0 {
						_ = requeue(message)
					} else {
						_ = ack(message)
					}
				}
				synctest.Wait()
				require.NoError(t, w.forgottenRecord(), "seed %d, step %d, event %d on %v", seed, step, event, key)
			}
		})
	}
}

// forgottenRecord returns an error for a record nothing will hand out.
func (w *testWindow) forgottenRecord() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, o := range w.owned {
		if w.userPaused[key.destination] || w.refused {
			continue // resuming, or a freed slot, looks at every partition
		}
		known := o.heldUntil
		e := o.next(w.leftover[key])
		until := o.heldUntil
		o.heldUntil = known
		switch {
		case w.refusedTopics[key.destination]: // a freed slot looks at this topic
		case e != nil:
			return fmt.Errorf("%v: nothing will hand out offset %d", key, e.offset)
		case !until.IsZero() && !until.Equal(known):
			return fmt.Errorf("%v: nothing waits for the hold until %v", key, until)
		}
	}
	if w.refused && !w.totalFullLocked() {
		return fmt.Errorf("%d of %d slots used, but the total budget is marked as used up", w.admitted, w.cfg.Prefetch)
	}
	for topic := range w.refusedTopics {
		if !w.refused && !w.topicFullLocked(topic) {
			return fmt.Errorf("%s has a free slot, but is marked as full", topic)
		}
	}
	return nil
}
