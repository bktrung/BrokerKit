package lifecycle

import "testing"

var allStates = []State{Starting, Ready, Reconnecting, Draining, Closed, Aborted, Failed}

// Every move between two states is listed here or refused.
func TestTransitions(t *testing.T) {
	allowedMoves := map[State][]State{
		Starting:     {Ready, Aborted, Failed},
		Ready:        {Reconnecting, Draining, Aborted, Failed},
		Reconnecting: {Ready, Draining, Aborted, Failed},
		Draining:     {Closed, Aborted, Failed},
		// A shutdown that failed part way is retried, and the retry drains again.
		Aborted: {Draining},
		// Shutting down a failed runner or client marks it aborted.
		Failed: {Aborted},
		Closed: {},
	}
	if got := New().State(); got != Starting {
		t.Fatalf("new machine state = %s, want starting", got)
	}
	for _, from := range allStates {
		allowed := map[State]bool{from: true}
		for _, to := range allowedMoves[from] {
			allowed[to] = true
		}
		for _, to := range allStates {
			machine := &Machine{state: from}
			err := machine.Transition(to)
			if (err == nil) != allowed[to] {
				t.Errorf("%s -> %s: error = %v, want allowed %t", from, to, err, allowed[to])
			}
			want := from
			if allowed[to] {
				want = to
			}
			if got := machine.State(); got != want {
				t.Errorf("state after %s -> %s = %s, want %s", from, to, got, want)
			}
		}
	}
}

func TestNilMachineIsAborted(t *testing.T) {
	var machine *Machine
	if machine.State() != Aborted {
		t.Fatal("nil machine must report aborted")
	}
	if err := machine.Transition(Ready); err == nil {
		t.Fatal("nil transition must fail")
	}
}

func TestStateStrings(t *testing.T) {
	want := []string{"starting", "ready", "reconnecting", "draining", "closed", "aborted", "failed"}
	for i, state := range allStates {
		if got := state.String(); got != want[i] {
			t.Errorf("State(%d).String() = %q, want %q", state, got, want[i])
		}
	}
	if got := State(99).String(); got != "unknown" {
		t.Errorf("State(99).String() = %q, want unknown", got)
	}
}
