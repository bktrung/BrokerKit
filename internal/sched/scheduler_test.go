package sched

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bktrung/brokerkit/internal/clock"
)

// newTestScheduler gives every lane room for 200 items unless its spec says
// otherwise. The clock starts at the Unix epoch.
func newTestScheduler(t *testing.T, promoteOverdue bool, specs ...LaneSpec) (*Scheduler, *clock.Fake) {
	t.Helper()
	for i := range specs {
		if specs[i].Capacity == 0 {
			specs[i].Capacity = 200
		}
	}
	fake := clock.NewFake(time.Unix(0, 0))
	scheduler, err := New(specs, fake, promoteOverdue)
	if err != nil {
		t.Fatal(err)
	}
	return scheduler, fake
}

// fill queues count items on a lane, all enqueued at the given offset from the
// epoch. An item's value is its lane, so a pick shows which lane won.
func fill(t *testing.T, scheduler *Scheduler, lane string, count int, at time.Duration) {
	t.Helper()
	for range count {
		if err := scheduler.Enqueue(lane, Item{Value: lane, EnqueuedAt: time.Unix(0, 0).Add(at)}); err != nil {
			t.Fatal(err)
		}
	}
}

// requirePicks checks which lanes win the next picks, and that none of them is
// a deadline promotion.
func requirePicks(t *testing.T, scheduler *Scheduler, want ...string) {
	t.Helper()
	for i, lane := range want {
		item, promotion, ok := scheduler.Next()
		if !ok || item.Value != lane || promotion != (Promotion{}) {
			t.Fatalf("pick %d = %v, promotion %+v, %v; want %s without promotion", i, item.Value, promotion, ok, lane)
		}
	}
}

func TestWeightedPicksSpreadEachLaneEvenly(t *testing.T) {
	scheduler, _ := newTestScheduler(t, false,
		LaneSpec{ID: "high", Weight: 4}, LaneSpec{ID: "medium", Weight: 2}, LaneSpec{ID: "low", Weight: 1})
	for _, lane := range []string{"high", "medium", "low"} {
		fill(t, scheduler, lane, 70, 0)
	}
	for range 10 {
		requirePicks(t, scheduler, "high", "medium", "high", "low", "high", "medium", "high")
	}
}

func TestWeightedSharesHoldAcrossTopics(t *testing.T) {
	weights := map[string]int{"high": 8, "medium": 4, "low": 1}
	var specs []LaneSpec
	for topic := range 4 {
		for _, priority := range []string{"high", "medium", "low"} {
			specs = append(specs, LaneSpec{ID: fmt.Sprintf("%s-%d", priority, topic), Weight: weights[priority], Budget: time.Hour})
		}
	}
	scheduler, _ := newTestScheduler(t, true, specs...)
	for _, spec := range specs {
		fill(t, scheduler, spec.ID, 130, 0)
	}
	counts := map[string]int{}
	for range 130 {
		item, _, ok := scheduler.Next()
		if !ok {
			t.Fatal("scheduler unexpectedly empty")
		}
		priority, _, _ := strings.Cut(item.Value.(string), "-")
		counts[priority]++
	}
	if want := map[string]int{"high": 80, "medium": 40, "low": 10}; !reflect.DeepEqual(counts, want) {
		t.Fatalf("shares of 130 picks = %v, want %v", counts, want)
	}
}

func TestWeightedTieUsesTheFirstConfiguredLane(t *testing.T) {
	scheduler, _ := newTestScheduler(t, false, LaneSpec{ID: "first", Weight: 1}, LaneSpec{ID: "second", Weight: 1})
	fill(t, scheduler, "second", 3, 0)
	fill(t, scheduler, "first", 3, 0)
	requirePicks(t, scheduler, "first", "second", "first")
}

func TestGroupedLanesShareOneWeightedSlot(t *testing.T) {
	scheduler, _ := newTestScheduler(t, false,
		LaneSpec{ID: "retry-1", Group: "retry", Weight: 2},
		LaneSpec{ID: "retry-2", Group: "retry", Weight: 2},
		LaneSpec{ID: "main", Weight: 2})
	fill(t, scheduler, "retry-1", 2, 0)
	fill(t, scheduler, "retry-2", 3, 0)
	fill(t, scheduler, "main", 5, 0)
	// The group takes every other pick. Its lanes take turns while both have
	// work, and the one left takes all of the group's picks.
	requirePicks(t, scheduler, "retry-1", "main", "retry-2", "main", "retry-1", "main", "retry-2", "main", "retry-2", "main")
}

// A lane that runs empty starts again from a clean score: it keeps neither the
// debt of its last pick nor the credit it had earned.
func TestEmptyLaneForgetsItsScore(t *testing.T) {
	for _, test := range []struct {
		highWeight       int
		initial, refills []string
	}{
		{highWeight: 4, initial: []string{"high", "high", "low"}, refills: []string{"high", "high", "high", "low"}},
		{highWeight: 5, initial: []string{"high", "high", "high", "low"}, refills: []string{"high", "high", "high", "high", "low"}},
	} {
		t.Run(fmt.Sprintf("debt at weight %d", test.highWeight), func(t *testing.T) {
			scheduler, _ := newTestScheduler(t, false, LaneSpec{ID: "high", Weight: test.highWeight}, LaneSpec{ID: "low", Weight: 1})
			fill(t, scheduler, "high", 10, 0)
			fill(t, scheduler, "low", 1, 0)
			requirePicks(t, scheduler, test.initial...)
			requirePicks(t, scheduler, "high")
			fill(t, scheduler, "low", 1, 0)
			requirePicks(t, scheduler, test.refills...)
		})
	}

	t.Run("credit", func(t *testing.T) {
		scheduler, _ := newTestScheduler(t, false, LaneSpec{ID: "high", Weight: 4}, LaneSpec{ID: "low", Weight: 1})
		fill(t, scheduler, "high", 10, 0)
		fill(t, scheduler, "low", 1, 0)
		requirePicks(t, scheduler, "high", "high")
		if credit := scheduler.byGroup["low"].deficit; credit != 2 {
			t.Fatalf("earned low credit = %d; want 2", credit)
		}
		// Take the item away before its turn, leaving the earned credit behind.
		scheduler.byID["low"].pop()
		requirePicks(t, scheduler, "high")
		fill(t, scheduler, "low", 1, 0)
		if credit := scheduler.byGroup["low"].deficit; credit != 0 {
			t.Fatalf("refilled low credit = %d; want 0", credit)
		}
		requirePicks(t, scheduler, "high", "low")
	})
}

func TestDeadlinePromotion(t *testing.T) {
	type queued struct {
		lane  string
		count int
		at    time.Duration
	}
	for _, test := range []struct {
		name  string
		specs []LaneSpec
		queue []queued
		now   time.Duration
		want  Promotion
	}{
		{
			name: "largest overrun wins over weight",
			specs: []LaneSpec{
				{ID: "heavy", Weight: 8, Budget: time.Second},
				{ID: "late", Weight: 1, Budget: time.Second},
			},
			queue: []queued{{"heavy", 1, time.Second}, {"late", 1, 0}},
			now:   2 * time.Second,
			want:  Promotion{LaneID: "late", Depth: 1},
		},
		{
			name: "overrun counts from enqueue time and the lane's own limit",
			specs: []LaneSpec{
				{ID: "young", Group: "retry", Weight: 1, Budget: 2 * time.Second},
				{ID: "patient", Group: "retry", Weight: 1, Budget: 5 * time.Second},
				{ID: "old", Weight: 1, Budget: 2 * time.Second},
			},
			queue: []queued{{"young", 1, 3 * time.Second}, {"patient", 1, 0}, {"old", 1, 0}},
			now:   6 * time.Second,
			want:  Promotion{LaneID: "old", Depth: 1},
		},
		{
			name:  "equal overrun uses slot order",
			specs: []LaneSpec{{ID: "first", Weight: 1, Budget: time.Second}, {ID: "second", Weight: 1, Budget: time.Second}},
			queue: []queued{{"second", 1, 0}, {"first", 1, 0}},
			now:   2 * time.Second,
			want:  Promotion{LaneID: "first", Depth: 1},
		},
		{
			name: "equal overrun uses lane order inside a group",
			specs: []LaneSpec{
				{ID: "first", Group: "retry", Weight: 1, Budget: time.Second},
				{ID: "second", Group: "retry", Weight: 1, Budget: time.Second},
			},
			queue: []queued{{"second", 1, 0}, {"first", 1, 0}},
			now:   2 * time.Second,
			want:  Promotion{LaneID: "first", Depth: 1},
		},
		{
			name:  "low priority moves once its wait reaches the limit",
			specs: []LaneSpec{{ID: "high", Weight: 8}, {ID: "low", Weight: 1, Budget: 10 * time.Millisecond}},
			queue: []queued{{"high", 16, 0}, {"low", 1, 0}},
			now:   10 * time.Millisecond,
			want:  Promotion{LaneID: "low", Depth: 1},
		},
		{
			name:  "depth counts the promoted item",
			specs: []LaneSpec{{ID: "fresh", Weight: 1, Budget: time.Hour}, {ID: "overdue", Weight: 1, Budget: time.Second}},
			queue: []queued{{"fresh", 1, 0}, {"overdue", 2, 0}},
			now:   2 * time.Second,
			want:  Promotion{LaneID: "overdue", Depth: 2},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			scheduler, fake := newTestScheduler(t, true, test.specs...)
			for _, q := range test.queue {
				fill(t, scheduler, q.lane, q.count, q.at)
			}
			fake.Advance(test.now)
			item, promotion, ok := scheduler.Next()
			if !ok || item.Value != test.want.LaneID || promotion != test.want {
				t.Fatalf("pick = %v, promotion %+v, %v; want %+v", item.Value, promotion, ok, test.want)
			}
		})
	}
}

func TestDeadlinePromotionLeavesWeightedPicksAlone(t *testing.T) {
	t.Run("switched off", func(t *testing.T) {
		scheduler, fake := newTestScheduler(t, false,
			LaneSpec{ID: "first", Weight: 1, Budget: time.Hour}, LaneSpec{ID: "second", Weight: 1, Budget: time.Second})
		fill(t, scheduler, "first", 1, 0)
		fill(t, scheduler, "second", 1, 0)
		fake.Advance(2 * time.Second)
		requirePicks(t, scheduler, "first", "second")
	})

	t.Run("nothing overdue", func(t *testing.T) {
		scheduler, _ := newTestScheduler(t, true,
			LaneSpec{ID: "high", Weight: 2, Budget: time.Hour}, LaneSpec{ID: "low", Weight: 1, Budget: time.Hour})
		fill(t, scheduler, "high", 3, 0)
		fill(t, scheduler, "low", 3, 0)
		requirePicks(t, scheduler, "high", "low", "high", "high")
	})

	t.Run("a promotion costs the lane nothing afterwards", func(t *testing.T) {
		scheduler, fake := newTestScheduler(t, true,
			LaneSpec{ID: "high", Weight: 5, Budget: time.Second}, LaneSpec{ID: "low", Weight: 1})
		fill(t, scheduler, "high", 1, 0)
		fake.Advance(2 * time.Second)
		if item, promotion, ok := scheduler.Next(); !ok || item.Value != "high" || promotion.LaneID != "high" {
			t.Fatalf("pick = %v, promotion %+v, %v; want a high promotion", item.Value, promotion, ok)
		}
		fill(t, scheduler, "high", 10, 2*time.Second)
		fill(t, scheduler, "low", 10, 2*time.Second)
		requirePicks(t, scheduler, "high", "high", "high", "low", "high", "high", "high")
	})

	t.Run("a promotion between weighted picks keeps the other scores", func(t *testing.T) {
		scheduler, fake := newTestScheduler(t, true,
			LaneSpec{ID: "high", Weight: 4, Budget: time.Hour},
			LaneSpec{ID: "low", Weight: 1, Budget: time.Hour},
			LaneSpec{ID: "urgent", Weight: 1, Budget: time.Second})
		fill(t, scheduler, "high", 10, 0)
		fill(t, scheduler, "low", 10, 0)
		requirePicks(t, scheduler, "high", "high")
		fake.Advance(2 * time.Second)
		fill(t, scheduler, "urgent", 1, 0)
		if item, promotion, ok := scheduler.Next(); !ok || item.Value != "urgent" || promotion.LaneID != "urgent" {
			t.Fatalf("pick = %v, promotion %+v, %v; want an urgent promotion", item.Value, promotion, ok)
		}
		requirePicks(t, scheduler, "low", "high", "high")
	})
}

func TestNewRejectsBadSpecs(t *testing.T) {
	fake := clock.NewFake(time.Unix(0, 0))
	for name, specs := range map[string][]LaneSpec{
		"no lanes":                    nil,
		"empty lane id":               {{ID: "", Weight: 1}},
		"zero weight":                 {{ID: "x", Weight: 0}},
		"duplicate lane id":           {{ID: "x", Weight: 1}, {ID: "x", Weight: 1}},
		"group with different weight": {{ID: "one", Group: "retry", Weight: 1}, {ID: "two", Group: "retry", Weight: 2}},
	} {
		if _, err := New(specs, fake, false); err == nil {
			t.Errorf("%s: New succeeded, want an error", name)
		}
	}
	if _, err := New([]LaneSpec{{ID: "x", Weight: 1}}, nil, false); err == nil {
		t.Error("nil clock: New succeeded, want an error")
	}
}

func TestDepthPendingAndCapacity(t *testing.T) {
	scheduler, _ := newTestScheduler(t, false, LaneSpec{ID: "x", Weight: 1, Capacity: 1})
	requireDepth := func(want int) {
		t.Helper()
		if depth, pending := scheduler.Depth("x"), scheduler.Pending(); depth != want || pending != want {
			t.Fatalf("depth = %d, pending = %d, want %d", depth, pending, want)
		}
	}
	requireDepth(0)
	if _, _, ok := scheduler.Next(); ok {
		t.Fatal("an empty scheduler returned an item")
	}
	if err := scheduler.Enqueue("unknown", Item{}); err == nil || scheduler.Depth("unknown") != 0 {
		t.Fatalf("enqueue on an unknown lane = %v, want an error and no depth", err)
	}
	fill(t, scheduler, "x", 1, 0)
	if err := scheduler.Enqueue("x", Item{}); !errors.Is(err, ErrLaneFull) {
		t.Fatalf("enqueue on a full lane = %v, want ErrLaneFull", err)
	}
	requireDepth(1)
	requirePicks(t, scheduler, "x")
	requireDepth(0)
}

func TestLaneKeepsArrivalOrderAcrossBufferWrap(t *testing.T) {
	scheduler, err := New([]LaneSpec{{ID: "x", Weight: 1, Capacity: 3}}, clock.NewFake(time.Unix(0, 0)), false)
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	next := func(count int) {
		t.Helper()
		for range count {
			item, _, ok := scheduler.Next()
			if !ok {
				t.Fatal("scheduler unexpectedly empty")
			}
			got = append(got, item.Value.(int))
		}
	}
	enqueue := func(values ...int) {
		t.Helper()
		for _, value := range values {
			if err := scheduler.Enqueue("x", Item{Value: value}); err != nil {
				t.Fatalf("enqueue %d: %v", value, err)
			}
		}
	}
	enqueue(1, 2)
	next(1)
	// Item 4 is written past the end of the buffer, into the slot item 1 vacated.
	enqueue(3, 4)
	if err := scheduler.Enqueue("x", Item{Value: 0}); !errors.Is(err, ErrLaneFull) {
		t.Fatalf("enqueue into wrapped full lane = %v, want ErrLaneFull", err)
	}
	// Reading item 4 moves the head past the end of the buffer.
	next(3)
	enqueue(5, 6, 7)
	next(3)
	if want := []int{1, 2, 3, 4, 5, 6, 7}; !slices.Equal(got, want) {
		t.Fatalf("dispatch order = %v, want %v", got, want)
	}
}

func TestLaneFillAndDrainDoesNotAllocate(t *testing.T) {
	const capacity = 8
	start := time.Unix(0, 0)
	scheduler, err := New([]LaneSpec{{ID: "x", Weight: 1, Capacity: capacity}}, clock.NewFake(start), false)
	if err != nil {
		t.Fatal(err)
	}
	item := Item{EnqueuedAt: start}
	// One run fills the lane and drains it, so a queue that reallocates on refill
	// costs at least one allocation per run rather than a fraction that
	// AllocsPerRun would truncate to zero.
	allocs := testing.AllocsPerRun(100, func() {
		for range capacity {
			if err := scheduler.Enqueue("x", item); err != nil {
				t.Fatal(err)
			}
		}
		for range capacity {
			if _, _, ok := scheduler.Next(); !ok {
				t.Fatal("scheduler unexpectedly empty")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("fill and drain allocations per run = %v, want 0", allocs)
	}
}

var updateDocTrace = flag.Bool("update-doc-trace", false, "update the scheduler documentation trace")

type docTrace struct {
	Scenarios []docScenario `json:"scenarios"`
}

type docScenario struct {
	ID     string    `json:"id"`
	Title  string    `json:"title"`
	Groups []string  `json:"groups"`
	Lanes  []docLane `json:"lanes"`
	Steps  []docStep `json:"steps"`
}

type docLane struct {
	ID    string `json:"id"`
	Group string `json:"group"`
}

type docStep struct {
	Number            int        `json:"number"`
	Action            string     `json:"action"`
	ClockOffsetMillis int64      `json:"clockOffsetMillis"`
	Winner            string     `json:"winner"`
	Promoted          bool       `json:"promoted"`
	Scores            []docScore `json:"scores"`
	Depths            []docDepth `json:"depths"`
	Caption           string     `json:"caption"`
}

type docScore struct {
	Group string `json:"group"`
	Score int    `json:"score"`
}

type docDepth struct {
	Lane  string `json:"lane"`
	Depth int    `json:"depth"`
}

func TestSchedulerDocTrace(t *testing.T) {
	start := time.Unix(0, 0)
	trace := docTrace{Scenarios: []docScenario{
		buildWeightedTrace(t, start),
		buildPromotionTrace(t, start),
	}}

	path := filepath.Join("..", "..", "docs", ".vitepress", "data", "scheduler-trace.json")
	data, err := json.MarshalIndent(trace, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, '\n')
	if *updateDocTrace {
		if err := os.WriteFile(path, data, 0o644); err != nil { //nolint:gosec // a committed docs fixture, readable like every other repository file
			t.Fatalf("write %s: %v", path, err)
		}
		return
	}

	want, err := os.ReadFile(path) //nolint:gosec // path is the fixed docs fixture this test owns
	if err != nil {
		t.Fatalf("read %s: %v; run go test ./internal/sched -run TestSchedulerDocTrace -update-doc-trace", path, err)
	}
	if !bytes.Equal(want, data) {
		t.Fatalf("scheduler doc trace is out of date; run go test ./internal/sched -run TestSchedulerDocTrace -update-doc-trace")
	}
}

func buildWeightedTrace(t *testing.T, start time.Time) docScenario {
	t.Helper()
	specs := []LaneSpec{
		{ID: "high", Group: "high", Weight: 8, Capacity: 13},
		{ID: "medium", Group: "medium", Weight: 4, Capacity: 13},
		{ID: "low", Group: "low", Weight: 1, Capacity: 13},
	}
	fake := clock.NewFake(start)
	scheduler, err := New(specs, fake, false)
	if err != nil {
		t.Fatal(err)
	}
	scenario := newDocScenario("weighted", "Weighted pick with weights 8, 4 and 1", specs)
	for _, spec := range specs {
		for range 13 {
			if err := scheduler.Enqueue(spec.ID, Item{Value: spec.ID}); err != nil {
				t.Fatal(err)
			}
		}
	}
	appendDocEnqueueStep(&scenario, fake, scheduler)

	wantWinners := []string{
		"high", "medium", "high", "high", "medium", "high", "low",
		"high", "medium", "high", "high", "medium", "high",
	}
	for _, want := range wantWinners {
		beforeScores, beforeDepths := schedulerDocSnapshot(scheduler)
		item, promotion, ok := scheduler.Next()
		if !ok {
			t.Fatal("weighted scheduler unexpectedly empty")
		}
		if item.Value != want {
			t.Fatalf("weighted winner = %v, want %s", item.Value, want)
		}
		if promotion != (Promotion{}) {
			t.Fatalf("weighted pick reported promotion %+v", promotion)
		}
		appendWeightedPickStep(t, &scenario, fake, scheduler, specs, beforeScores, beforeDepths, want)
	}
	return scenario
}

func buildPromotionTrace(t *testing.T, start time.Time) docScenario {
	t.Helper()
	specs := []LaneSpec{
		{ID: "high", Group: "high", Weight: 8, Budget: time.Hour, Capacity: 2},
		{ID: "low", Group: "low", Weight: 1, Budget: time.Second, Capacity: 1},
	}
	fake := clock.NewFake(start)
	scheduler, err := New(specs, fake, true)
	if err != nil {
		t.Fatal(err)
	}
	scenario := newDocScenario("promotion", "Jumping the queue when overdue", specs)
	for range 2 {
		if err := scheduler.Enqueue("high", Item{Value: "high"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := scheduler.Enqueue("low", Item{Value: "low"}); err != nil {
		t.Fatal(err)
	}
	appendDocEnqueueStep(&scenario, fake, scheduler)

	beforeScores, beforeDepths := schedulerDocSnapshot(scheduler)
	item, promotion, ok := scheduler.Next()
	if !ok || item.Value != "high" || promotion != (Promotion{}) {
		t.Fatalf("normal pick = %#v, %+v, %v; want high without promotion", item.Value, promotion, ok)
	}
	appendWeightedPickStep(t, &scenario, fake, scheduler, specs, beforeScores, beforeDepths, "high")

	fake.Advance(time.Second)
	appendDocAdvanceStep(t, &scenario, fake, scheduler, "low")

	beforePromotion := schedulerDocScores(scheduler)
	wait, budget := schedulerDocLaneTiming(scheduler, "low")
	item, promotion, ok = scheduler.Next()
	if !ok || item.Value != "low" || promotion.LaneID != "low" {
		t.Fatalf("promoted pick = %#v, %+v, %v; want low promotion", item.Value, promotion, ok)
	}
	appendPromotedPickStep(&scenario, fake, scheduler, "low", wait, budget)
	if after := schedulerDocScores(scheduler); !reflect.DeepEqual(beforePromotion, after) {
		t.Fatalf("promoted pick changed scores: before=%v after=%v", beforePromotion, after)
	}

	beforeScores, beforeDepths = schedulerDocSnapshot(scheduler)
	item, promotion, ok = scheduler.Next()
	if !ok || item.Value != "high" || promotion != (Promotion{}) {
		t.Fatalf("next normal pick = %#v, %+v, %v; want high without promotion", item.Value, promotion, ok)
	}
	appendWeightedPickStep(t, &scenario, fake, scheduler, specs, beforeScores, beforeDepths, "high")
	return scenario
}

func newDocScenario(id, title string, specs []LaneSpec) docScenario {
	scenario := docScenario{ID: id, Title: title}
	for _, spec := range specs {
		group := spec.Group
		if group == "" {
			group = spec.ID
		}
		if len(scenario.Groups) == 0 || scenario.Groups[len(scenario.Groups)-1] != group {
			scenario.Groups = append(scenario.Groups, group)
		}
		scenario.Lanes = append(scenario.Lanes, docLane{ID: spec.ID, Group: group})
	}
	return scenario
}

func newDocStep(scenario *docScenario, fake *clock.Fake, scheduler *Scheduler, action, winner string, promoted bool) docStep {
	scores, depths := schedulerDocSnapshot(scheduler)
	return docStep{
		Number:            len(scenario.Steps) + 1,
		Action:            action,
		ClockOffsetMillis: fake.Now().Sub(time.Unix(0, 0)).Milliseconds(),
		Winner:            winner,
		Promoted:          promoted,
		Scores:            scores,
		Depths:            depths,
	}
}

func appendDocEnqueueStep(scenario *docScenario, fake *clock.Fake, scheduler *Scheduler) {
	step := newDocStep(scenario, fake, scheduler, "enqueue", "", false)
	step.Caption = fmt.Sprintf("Items enter the lanes at %d ms.", step.ClockOffsetMillis)
	scenario.Steps = append(scenario.Steps, step)
}

func appendDocAdvanceStep(t *testing.T, scenario *docScenario, fake *clock.Fake, scheduler *Scheduler, laneID string) {
	t.Helper()
	lane := scheduler.byID[laneID]
	if lane == nil || lane.depth() == 0 {
		t.Fatalf("advance caption lane %q has no queued item", laneID)
	}
	step := newDocStep(scenario, fake, scheduler, "advance", "", false)
	wait := fake.Now().Sub(lane.oldest().EnqueuedAt)
	step.Caption = fmt.Sprintf(
		"The oldest %s item has waited %d ms against its %d ms wait limit.",
		laneID,
		wait.Milliseconds(),
		lane.spec.Budget.Milliseconds(),
	)
	scenario.Steps = append(scenario.Steps, step)
}

func appendWeightedPickStep(
	t *testing.T,
	scenario *docScenario,
	fake *clock.Fake,
	scheduler *Scheduler,
	specs []LaneSpec,
	beforeScores []docScore,
	beforeDepths []docDepth,
	winner string,
) {
	t.Helper()
	step := newDocStep(scenario, fake, scheduler, "pick", winner, false)
	activeWeight := 0
	winnerActive := false
	for _, score := range beforeScores {
		if docGroupDepth(score.Group, specs, beforeDepths) == 0 {
			continue
		}
		activeWeight += docGroupWeight(score.Group, specs)
		if score.Group == winner {
			winnerActive = true
		}
	}
	if !winnerActive {
		t.Fatalf("weighted winner %q was not active before the pick", winner)
	}
	winnerAfterGiveBack := docScoreFor(winner, step.Scores)
	winnerBeforeGiveBack := winnerAfterGiveBack + activeWeight
	for _, score := range step.Scores {
		if score.Group == winner || docGroupDepth(score.Group, specs, beforeDepths) == 0 {
			continue
		}
		if score.Score > winnerBeforeGiveBack {
			t.Fatalf("weighted winner score = %d, but recorded %s score = %d", winnerBeforeGiveBack, score.Group, score.Score)
		}
	}
	step.Caption = fmt.Sprintf(
		"%s has the highest score, %d, so it wins and gives back the total active weight, %d, leaving %d.",
		winner,
		winnerBeforeGiveBack,
		activeWeight,
		winnerAfterGiveBack,
	)
	scenario.Steps = append(scenario.Steps, step)
}

func appendPromotedPickStep(scenario *docScenario, fake *clock.Fake, scheduler *Scheduler, winner string, wait, budget time.Duration) {
	budgetStatus := "passed"
	if wait == budget {
		budgetStatus = "reached"
	}
	step := newDocStep(scenario, fake, scheduler, "pick", winner, true)
	step.Caption = fmt.Sprintf(
		"%s waited %d ms and %s its %d ms wait limit, so it jumps the queue and the scores do not move.",
		winner,
		wait.Milliseconds(),
		budgetStatus,
		budget.Milliseconds(),
	)
	scenario.Steps = append(scenario.Steps, step)
}

func schedulerDocSnapshot(scheduler *Scheduler) ([]docScore, []docDepth) {
	scores := make([]docScore, 0, len(scheduler.slots))
	depths := make([]docDepth, 0, len(scheduler.byID))
	for _, group := range scheduler.slots {
		scores = append(scores, docScore{Group: group.id, Score: group.deficit})
		for _, lane := range group.lanes {
			depths = append(depths, docDepth{Lane: lane.spec.ID, Depth: lane.depth()})
		}
	}
	return scores, depths
}

func schedulerDocScores(scheduler *Scheduler) []docScore {
	scores, _ := schedulerDocSnapshot(scheduler)
	return scores
}

func schedulerDocLaneTiming(scheduler *Scheduler, laneID string) (time.Duration, time.Duration) {
	lane := scheduler.byID[laneID]
	if lane == nil || lane.depth() == 0 {
		return 0, 0
	}
	return scheduler.clock.Now().Sub(lane.oldest().EnqueuedAt), lane.spec.Budget
}

func docScoreFor(group string, scores []docScore) int {
	for _, score := range scores {
		if score.Group == group {
			return score.Score
		}
	}
	return 0
}

func docGroupDepth(group string, specs []LaneSpec, depths []docDepth) int {
	total := 0
	for _, spec := range specs {
		if docGroupName(spec) != group {
			continue
		}
		for _, depth := range depths {
			if depth.Lane == spec.ID {
				total += depth.Depth
				break
			}
		}
	}
	return total
}

func docGroupWeight(group string, specs []LaneSpec) int {
	for _, spec := range specs {
		if docGroupName(spec) == group {
			return spec.Weight
		}
	}
	return 0
}

func docGroupName(spec LaneSpec) string {
	if spec.Group != "" {
		return spec.Group
	}
	return spec.ID
}

func BenchmarkSchedulerNext(b *testing.B) {
	for _, test := range []struct {
		name           string
		promoteOverdue bool
		overdue        bool
	}{
		{name: "deadline-promotion-disabled"},
		{name: "deadline-promotion-enabled-no-overdue", promoteOverdue: true},
		{name: "deadline-promotion-enabled-all-overdue", promoteOverdue: true, overdue: true},
	} {
		b.Run(test.name, func(b *testing.B) {
			scheduler, remaining := newBenchmarkScheduler(test.promoteOverdue, test.overdue)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if remaining == 0 {
					b.StopTimer()
					scheduler, remaining = newBenchmarkScheduler(test.promoteOverdue, test.overdue)
					b.StartTimer()
				}
				if _, _, ok := scheduler.Next(); !ok {
					b.Fatal("scheduler unexpectedly empty")
				}
				remaining--
			}
		})
	}
}

func newBenchmarkScheduler(promoteOverdue, overdue bool) (*Scheduler, int) {
	const (
		slotCount    = 60
		lanesPerSlot = 2
		itemsPerLane = 4
	)
	start := time.Unix(0, 0)
	fake := clock.NewFake(start)
	specs := make([]LaneSpec, 0, slotCount*lanesPerSlot)
	for slot := range slotCount {
		for lane := range lanesPerSlot {
			specs = append(specs, LaneSpec{
				ID:       fmt.Sprintf("slot-%d-lane-%d", slot, lane),
				Group:    fmt.Sprintf("slot-%d", slot),
				Weight:   1,
				Budget:   time.Second,
				Capacity: itemsPerLane,
			})
		}
	}
	scheduler, err := New(specs, fake, promoteOverdue)
	if err != nil {
		panic(err)
	}
	for slot := range slotCount {
		for lane := range lanesPerSlot {
			id := fmt.Sprintf("slot-%d-lane-%d", slot, lane)
			for range itemsPerLane {
				if err := scheduler.Enqueue(id, Item{EnqueuedAt: start}); err != nil {
					panic(err)
				}
			}
		}
	}
	if overdue {
		fake.Advance(2 * time.Second)
	}
	return scheduler, slotCount * lanesPerSlot * itemsPerLane
}

// BenchmarkLaneFillDrain measures one lane filled to capacity and drained
// through the public API per op. A whole fill and drain is one op so a
// queue that reallocates as it refills costs at least one allocation per op
// instead of an amortized fraction that would round to zero.
func BenchmarkLaneFillDrain(b *testing.B) {
	const capacity = 8
	start := time.Unix(0, 0)
	scheduler, err := New([]LaneSpec{{ID: "lane", Weight: 1, Capacity: capacity}}, clock.NewFake(start), false)
	if err != nil {
		b.Fatal(err)
	}
	item := Item{EnqueuedAt: start}
	// One enqueue and pop offsets the head so every later fill crosses the end
	// of the buffer.
	if err := scheduler.Enqueue("lane", item); err != nil {
		b.Fatal(err)
	}
	if _, _, ok := scheduler.Next(); !ok {
		b.Fatal("scheduler unexpectedly empty")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for range capacity {
			if err := scheduler.Enqueue("lane", item); err != nil {
				b.Fatal(err)
			}
		}
		for range capacity {
			if _, _, ok := scheduler.Next(); !ok {
				b.Fatal("scheduler unexpectedly empty")
			}
		}
	}
}
