package kafka

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
)

// TestStuckPartition pins that a partition which does not move is reported exactly once, whatever
// holds it back, and that a wait somebody asked for is not reported.
func TestStuckPartition(t *testing.T) {
	const watched = 5 * time.Minute
	key := testPartition(0)
	stuckReports := func(w *testWindow) (stuck []string) {
		for _, err := range w.reported() {
			if strings.Contains(err.Error(), "do not move past an unfinished record") {
				requireKind(w.t, driver.KindNotification, err)
				stuck = append(stuck, err.Error())
			}
		}
		return stuck
	}
	requireOne := func(w *testWindow, want string) {
		w.t.Helper()
		reports := stuckReports(w)
		require.Len(w.t, reports, 1)
		require.Contains(w.t, reports[0], want)
	}
	start := func(t *testing.T, cfg driver.ConsumerConfig, partitions ...int32) *testWindow {
		w := newTestWindow(t, cfg)
		w.assign(partitions...)
		w.runRecommitLoop()
		return w
	}

	timed(t, "a record blocks the span", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10}, 0)
		w.rules.span = 5
		w.fetch(key, offsetRange(0, 8)...)
		messages := w.started()
		require.Len(t, messages, 5)
		for _, message := range messages[1:] {
			require.NoError(t, ack(message))
		}
		time.Sleep(watched)
		requireOne(w, "topic/0 at offset 0 for 30s with 7 later records")
		// Once the commit point moved, the next stop is news again.
		require.NoError(t, ack(messages[0]))
		require.NotEmpty(t, w.started())
		w.fetch(key, 8, 9, 10, 11, 12)
		w.started()
		time.Sleep(watched)
		requireOne(w, "topic/0 at offset 5 ")
		w.lose(0)
	})
	timed(t, "a hung record while later ones finish", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10}, 0)
		w.fetch(key, 0)
		require.Len(t, w.started(), 1)
		for offset := range int64(watched / time.Second) {
			w.fetch(key, offset+1)
			for _, message := range w.started() {
				require.NoError(t, ack(message))
			}
			time.Sleep(time.Second)
		}
		requireOne(w, "topic/0 at offset 0 for 30s")
	})
	timed(t, "a hung key", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingKey}, 0)
		first, second := testRecord(key, 0), testRecord(key, 1)
		second.Key = first.Key
		require.True(t, w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, first, second)))
		require.Len(t, w.started(), 1)
		time.Sleep(watched)
		requireOne(w, "topic/0 at offset 0 for 30s with 1 later records")
	})
	timed(t, "partition order", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10, Ordering: driver.OrderingPartition}, 0)
		w.fetch(key, 0, 1, 2)
		time.Sleep(time.Second) // the first position has to be stored before anything is handed out
		w.fetch(key, 3)
		require.Len(t, w.started(), 1)
		time.Sleep(watched)
		requireOne(w, "topic/0 at offset 0 for 30s with 3 later records")
	})
	timed(t, "every worker slot taken", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 2}, 0, 1)
		w.fetch(key, 0, 1)
		require.Len(t, w.started(), 2)
		w.fetch(testPartition(1), 0, 1, 2)
		require.Empty(t, w.started())
		time.Sleep(watched)
		requireOne(w, "topic/1 at offset 0 for 30s with 2 later records")
	})
	timed(t, "many partitions and a full error buffer", func(t *testing.T) {
		partitions := make([]int32, 64)
		for i := range partitions {
			partitions[i] = int32(i)
		}
		w := start(t, driver.ConsumerConfig{Prefetch: 64, Ordering: driver.OrderingPartition}, partitions...)
		for _, partition := range partitions {
			w.fetch(testPartition(partition), 0, 1)
		}
		w.reported()
		for w.sendError(classify("test", driver.KindNotification, errors.New("filler"))) {
		}
		// End between two checks: one that runs now could report into the room this makes.
		time.Sleep(time.Minute + recommitInterval/2)
		require.Empty(t, stuckReports(w), "the buffer had no room")
		time.Sleep(watched)
		reports := stuckReports(w)
		require.Len(t, reports, 1)
		require.Equal(t, 64, strings.Count(reports[0], "at offset 0"))
		require.Less(t, strings.Index(reports[0], "topic/2 "), strings.Index(reports[0], "topic/10 "))
	})
	timed(t, "a delayed head is not stuck", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 10, Delays: map[string]time.Duration{testTopic: 2 * watched}}, 0)
		records := []*kgo.Record{testRecord(key, 0), testRecord(key, 1), testRecord(key, 2)}
		for _, record := range records {
			record.Timestamp = time.Now()
		}
		require.True(t, w.handleFetches(kafkaTestFetches(t, testTopic, 0, 0, records...)))
		require.Empty(t, w.received())
		time.Sleep(watched)
		require.Empty(t, stuckReports(w))
	})
	timed(t, "a user pause is not stuck", func(t *testing.T) {
		w := start(t, driver.ConsumerConfig{Prefetch: 1}, 0)
		require.NoError(t, w.Pause(testTopic))
		w.fetch(key, 0, 1, 2)
		time.Sleep(watched)
		require.Empty(t, stuckReports(w))
	})
}
