package brokerkit

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// asTerminalError is terminal only through its As method: neither its type nor its Unwrap chain
// holds a classifiedError.
type asTerminalError struct{}

func (asTerminalError) Error() string { return "as terminal" }
func (asTerminalError) As(target any) bool {
	return errors.As(Terminal(errors.New("classified")), target)
}

// nilAsClassifiedError has an As method that accepts the target without giving it a value.
type nilAsClassifiedError struct{ setNil bool }

func (nilAsClassifiedError) Error() string { return "nil as target" }
func (e nilAsClassifiedError) As(target any) bool {
	p, ok := target.(**classifiedError)
	if ok && e.setNil {
		*p = nil
	}
	return ok
}

func TestClassifyErrorTrees(t *testing.T) {
	t.Parallel()
	base, plain := errors.New("failure"), errors.New("plain")
	details := map[string]string{"tenant": "acme"}
	for _, tc := range []struct {
		name              string
		err               error
		terminal, dropped bool
	}{
		{"nil", nil, false, false},
		{"plain", base, false, false},
		{"terminal", Terminal(base), true, false},
		{"drop", Drop(base), false, true},
		{"wrapped terminal", fmt.Errorf("outer: %w", Terminal(base)), true, false},
		{"terminal around details", Terminal(WithDetails(base, details)), true, false},
		{"details around terminal", WithDetails(Terminal(base), details), true, false},
		{"drop around terminal", Drop(Terminal(base)), true, true},
		{"terminal around drop", Terminal(Drop(base)), true, false},
		{"join drop and terminal", errors.Join(Drop(base), Terminal(base)), true, true},
		{"join terminal and drop", errors.Join(Terminal(base), Drop(base)), true, false},
		{"join plain and terminal", errors.Join(plain, Terminal(base)), true, false},
		{"join plain and drop", errors.Join(plain, Drop(base)), false, true},
		{"three joins deep", errors.Join(plain, errors.Join(Drop(base), errors.Join(plain, Terminal(base)))), true, true},
	} {
		require.Equal(t, tc.terminal, IsTerminal(tc.err), tc.name)
		require.Equal(t, tc.dropped, IsDropped(tc.err), tc.name)
		if tc.err != nil {
			require.ErrorIs(t, tc.err, base, tc.name)
		}
	}

	viaAs := fmt.Errorf("outer: %w", asTerminalError{})
	require.True(t, IsTerminal(viaAs))
	require.False(t, IsDropped(viaAs))
	require.False(t, IsTerminal(nilAsClassifiedError{}))
	require.False(t, IsTerminal(nilAsClassifiedError{setNil: true}))

	// Handlers wrap the result of a call without checking it first.
	require.NoError(t, Terminal(nil))
	require.NoError(t, Drop(nil))
	require.NoError(t, WithDetails(nil, details))
}

// countingUnwrapError counts its Unwrap calls.
type countingUnwrapError struct {
	next  error
	calls *int
}

func (e *countingUnwrapError) Error() string { return "link" }
func (e *countingUnwrapError) Unwrap() error {
	*e.calls++
	return e.next
}

func TestIsTerminalWalksChainOnce(t *testing.T) {
	t.Parallel()
	const depth = 1000
	var unwraps int
	err := errors.New("leaf")
	for range depth {
		err = &countingUnwrapError{next: err, calls: &unwraps}
	}
	require.False(t, IsTerminal(err))
	require.LessOrEqual(t, unwraps, 2*depth)
}

type customDeathDetailError struct{ details map[string]string }

func (e customDeathDetailError) Error() string                   { return "custom failure" }
func (e customDeathDetailError) DeathDetails() map[string]string { return e.details }

// numberedDetails returns prefix0 up to, but not including, prefix<n>.
func numberedDetails(prefix string, n int, value string) map[string]string {
	details := make(map[string]string, n)
	for i := range n {
		details[fmt.Sprintf("%s%d", prefix, i)] = value
	}
	return details
}

func TestDeathDetails(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	base := errors.New("failure")
	mixed := map[string]string{"tenant": "acme", "BAD_KEY": "discard"}
	tooManyMixed := numberedDetails("k", 17, "v")
	tooManyMixed["BAD_KEY"] = "discard"
	overlaid := numberedDetails("k", 12, "inner")
	for _, key := range []string{"k8", "k9", "k10", "k11"} {
		overlaid[key] = "outer"
	}
	for _, tc := range []struct {
		name      string
		err       error
		want      map[string]string
		discarded []string
	}{
		{"nil", nil, nil, nil},
		{"nested", WithDetails(WithDetails(base, map[string]string{"a": "1"}), map[string]string{"b": "2"}), map[string]string{"a": "1", "b": "2"}, nil},
		{"outer wins", WithDetails(WithDetails(base, map[string]string{"a": "1"}), map[string]string{"a": "2"}), map[string]string{"a": "2"}, nil},
		{"terminal around details", Terminal(WithDetails(base, map[string]string{"a": "1"})), map[string]string{"a": "1"}, nil},
		{"details around terminal", WithDetails(Terminal(base), map[string]string{"a": "1"}), map[string]string{"a": "1"}, nil},
		{"joined", errors.Join(WithDetails(base, map[string]string{"tenant": "acme"}), WithDetails(base, map[string]string{"step": "charge"})), map[string]string{"tenant": "acme", "step": "charge"}, nil},
		{"invalid key", WithDetails(base, mixed), map[string]string{"tenant": "acme"}, []string{"BAD_KEY"}},
		{"invalid key of a custom carrier", customDeathDetailError{details: mixed}, map[string]string{"tenant": "acme"}, []string{"BAD_KEY"}},
		{"16 keys", WithDetails(base, numberedDetails("k", 16, "v")), numberedDetails("k", 16, "v"), nil},
		{"17 keys, one more invalid", WithDetails(base, tooManyMixed), nil, slices.Sorted(maps.Keys(tooManyMixed))},
		{"one value too long", WithDetails(base, map[string]string{"tenant": strings.Repeat("x", 1024)}), nil, []string{"tenant"}},
		{"18 keys together", errors.Join(WithDetails(base, numberedDetails("l", 9, "v")), WithDetails(base, numberedDetails("r", 9, "v"))), nil, slices.Concat(slices.Sorted(maps.Keys(numberedDetails("l", 9, "v"))), slices.Sorted(maps.Keys(numberedDetails("r", 9, "v"))))},
		{"values too long together", WithDetails(WithDetails(base, map[string]string{"a": strings.Repeat("x", 600)}), map[string]string{"b": strings.Repeat("y", 600)}), nil, []string{"a", "b"}},
		{"20 pairs over 12 keys", WithDetails(WithDetails(base, numberedDetails("k", 10, "inner")), map[string]string{"k8": "outer", "k9": "outer", "k10": "outer", "k11": "outer"}), overlaid, nil},
	} {
		details, discarded := collectDeathDetails(tc.err)
		slices.Sort(discarded)
		require.Equal(t, tc.want, details, tc.name)
		require.Equal(t, tc.discarded, discarded, tc.name)
	}

	// The error itself carries the bounded set, for code that reads it before the message dies.
	for name, details := range map[string]map[string]string{"count": tooManyMixed, "size": {"tenant": strings.Repeat("x", 1024)}} {
		var carrier interface{ DeathDetails() map[string]string }
		require.ErrorAs(t, WithDetails(base, details), &carrier, name)
		require.Nil(t, carrier.DeathDetails(), name)
	}
	require.Empty(t, logs.String(), "discarded keys are reported when the message is dead-lettered, not here")
}
