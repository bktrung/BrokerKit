package retry

import (
	"math"
	"testing"
	"time"
)

func TestResolveTier(t *testing.T) {
	tiers := Config{Tiers: []time.Duration{time.Second, 5 * time.Second, 25 * time.Second}}
	for _, test := range []struct {
		name string
		cfg  Config
		want map[int]int // attempt to tier
	}{
		{name: "explicit tiers hold at the last", cfg: tiers, want: map[int]int{0: 1, 1: 1, 2: 2, 3: 3, 99: 3}},
		{name: "one tier fewer than the attempts", cfg: Config{MaxAttempts: 4}, want: map[int]int{0: 1, 3: 3, 99: 3}},
		{name: "a single attempt has no tier", cfg: Config{MaxAttempts: 1}, want: map[int]int{1: 0}},
	} {
		t.Run(test.name, func(t *testing.T) {
			for attempt, want := range test.want {
				if got := ResolveTier(test.cfg, attempt); got != want {
					t.Errorf("ResolveTier(%d) = %d, want %d", attempt, got, want)
				}
			}
		})
	}
}

func TestDelayFor(t *testing.T) {
	const s = time.Second
	tiers := []time.Duration{3 * s, 9 * s}
	for _, test := range []struct {
		name string
		cfg  Config
		want map[int]time.Duration // attempt to delay
	}{
		{name: "defaults are 1s times 5", want: map[int]time.Duration{0: s, 1: s, 2: 5 * s, 3: 25 * s}},
		{name: "negative interval counts as 1s", cfg: Config{InitialInterval: -3 * s, Multiplier: 2}, want: map[int]time.Duration{1: s, 3: 4 * s}},
		{name: "zero multiplier counts as 5", cfg: Config{InitialInterval: 2 * s}, want: map[int]time.Duration{2: 10 * s}},
		{name: "maximum caps growth", cfg: Config{Multiplier: 10, MaxInterval: 20 * s}, want: map[int]time.Duration{2: 10 * s, 3: 20 * s, 1000: 20 * s}},
		{name: "tiers win over the formula", cfg: Config{InitialInterval: -5 * s, Tiers: tiers}, want: map[int]time.Duration{1: 3 * s, 2: 9 * s, 99: 9 * s}},
		{name: "decay from the cap", cfg: Config{InitialInterval: 30 * s, Multiplier: 0.5, MaxInterval: 30 * s}, want: map[int]time.Duration{1: 30 * s, 2: 15 * s, 3: 7500 * time.Millisecond}},
		{name: "decay from above the cap", cfg: Config{InitialInterval: 40 * s, Multiplier: 0.5, MaxInterval: 30 * s}, want: map[int]time.Duration{1: 30 * s, 2: 20 * s, 3: 10 * s}},
		{name: "overflow stops at the maximum", cfg: Config{InitialInterval: 1 << 62, Multiplier: 4, MaxInterval: math.MaxInt64 - 1}, want: map[int]time.Duration{2: math.MaxInt64 - 1}},
		{name: "overflow without a maximum", cfg: Config{InitialInterval: s, Multiplier: 5}, want: map[int]time.Duration{16: math.MaxInt64, 100: math.MaxInt64}},
	} {
		t.Run(test.name, func(t *testing.T) {
			for attempt, want := range test.want {
				if got := test.cfg.DelayFor(attempt); got != want {
					t.Errorf("DelayFor(%d) = %s, want %s", attempt, got, want)
				}
			}
		})
	}
}

func TestDelayForDecayReachesZeroWithoutRebounding(t *testing.T) {
	for _, maximum := range []time.Duration{0, 30 * time.Second} {
		cfg := Config{InitialInterval: time.Second, Multiplier: 0.5, MaxInterval: maximum}
		previous := cfg.DelayFor(1)
		for attempt := 2; attempt <= 100; attempt++ {
			got := cfg.DelayFor(attempt)
			if got < 0 || got > previous {
				t.Fatalf("maximum %s: DelayFor(%d) = %s, previous %s", maximum, attempt, got, previous)
			}
			previous = got
		}
		if previous != 0 {
			t.Fatalf("maximum %s: final delay = %s, want zero", maximum, previous)
		}
	}
}

func TestFullJitterClampsSample(t *testing.T) {
	for sample, want := range map[float64]time.Duration{-1: 0, 0.5: 500 * time.Millisecond, 2: time.Second} {
		if got := FullJitter(time.Second, sample); got != want {
			t.Errorf("FullJitter(1s, %v) = %s, want %s", sample, got, want)
		}
	}
}
