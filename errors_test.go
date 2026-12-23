package brokerkit_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/bktrung/brokerkit"
)

func TestTerminal_SurvivesWrapping(t *testing.T) {
	t.Parallel()

	base := errors.New("bad payload")
	err := fmt.Errorf("handler: %w", brokerkit.Terminal(base))

	require.True(t, brokerkit.IsTerminal(err))
	require.False(t, brokerkit.IsDropped(err))
	require.ErrorIs(t, err, base)
}

func TestClassify_TableDriven(t *testing.T) {
	t.Parallel()

	base := errors.New("failure")
	tests := map[string]struct {
		err      error
		terminal bool
		dropped  bool
	}{
		"nil":              {},
		"plain retry":      {err: base},
		"terminal":         {err: brokerkit.Terminal(base), terminal: true},
		"drop":             {err: brokerkit.Drop(base), dropped: true},
		"wrapped terminal": {err: fmt.Errorf("outer: %w", brokerkit.Terminal(base)), terminal: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tt.terminal, brokerkit.IsTerminal(tt.err))
			require.Equal(t, tt.dropped, brokerkit.IsDropped(tt.err))
		})
	}
}

func TestClassify_NilErrorStaysNil(t *testing.T) {
	t.Parallel()

	require.Nil(t, brokerkit.Terminal(nil))
	require.Nil(t, brokerkit.Drop(nil))
}

func TestWithDetails_PreservesErrorBehaviorAndBounds(t *testing.T) {
	base := errors.New("failure")
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	tooMany := make(map[string]string, 17)
	for i := range 17 {
		tooMany[fmt.Sprintf("key%d", i)] = "value"
	}
	got := brokerkit.WithDetails(base, tooMany)
	require.ErrorIs(t, got, base)
	var detailer interface {
		DeathDetails() map[string]string
	}
	require.True(t, errors.As(got, &detailer))
	require.Nil(t, detailer.DeathDetails())

	withinCount := make(map[string]string, 16)
	for i := range 16 {
		withinCount[fmt.Sprintf("key%d", i)] = "value"
	}
	got = brokerkit.WithDetails(base, withinCount)
	require.True(t, errors.As(got, &detailer))
	require.Len(t, detailer.DeathDetails(), 16)

	got = brokerkit.WithDetails(base, map[string]string{"tenant": strings.Repeat("x", 1024)})
	require.True(t, errors.As(got, &detailer))
	require.Nil(t, detailer.DeathDetails())

	got = brokerkit.WithDetails(base, map[string]string{"tenant": "acme", "BAD_KEY": "discard"})
	require.True(t, errors.As(got, &detailer))
	require.Equal(t, map[string]string{"tenant": "acme"}, detailer.DeathDetails())
	require.Empty(t, logs.String(), "WithDetails must defer discard reporting to deadLetter")
}

func TestWithDetails_ComposesWithClassification(t *testing.T) {
	t.Parallel()

	base := errors.New("failure")
	for _, err := range []error{
		brokerkit.Terminal(brokerkit.WithDetails(base, map[string]string{"tenant": "acme"})),
		brokerkit.WithDetails(brokerkit.Terminal(base), map[string]string{"tenant": "acme"}),
	} {
		require.True(t, brokerkit.IsTerminal(err))
		require.ErrorIs(t, err, base)
	}
}

func TestWithDetails_NilErrorStaysNil(t *testing.T) {
	t.Parallel()

	require.Nil(t, brokerkit.WithDetails(nil, map[string]string{"tenant": "acme"}))
}

type withDetailsTypedError struct{}

func (*withDetailsTypedError) Error() string { return "typed failure" }

func TestWithDetails_PreservesErrorsAs(t *testing.T) {
	t.Parallel()

	base := &withDetailsTypedError{}
	wrapped := brokerkit.WithDetails(base, map[string]string{"tenant": "acme"})
	var got *withDetailsTypedError
	require.ErrorAs(t, wrapped, &got)
}

func TestClassify_ErrorTrees(t *testing.T) {
	t.Parallel()
	base := errors.New("failure")
	tests := []struct {
		name     string
		err      error
		terminal bool
		dropped  bool
	}{
		{name: "drop around terminal", err: brokerkit.Drop(brokerkit.Terminal(base)), terminal: true, dropped: true},
		{name: "terminal around drop", err: brokerkit.Terminal(brokerkit.Drop(base)), terminal: true},
		{name: "join drop and terminal", err: errors.Join(brokerkit.Drop(base), brokerkit.Terminal(base)), terminal: true, dropped: true},
		{name: "join terminal and drop", err: errors.Join(brokerkit.Terminal(base), brokerkit.Drop(base)), terminal: true},
		{name: "join plain and terminal", err: errors.Join(errors.New("plain"), brokerkit.Terminal(base)), terminal: true},
		{name: "join plain and drop", err: errors.Join(errors.New("plain"), brokerkit.Drop(base)), dropped: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.terminal, brokerkit.IsTerminal(test.err))
			require.Equal(t, test.dropped, brokerkit.IsDropped(test.err))
		})
	}

	threeDeep := errors.Join(
		errors.New("outer"),
		errors.Join(
			brokerkit.Drop(base),
			errors.Join(errors.New("inner"), brokerkit.Terminal(base)),
		),
	)
	require.True(t, brokerkit.IsTerminal(threeDeep))
}

// asTerminalError is classified only through its As method; it has no
// classifiedError in its own type or its Unwrap chain.
type asTerminalError struct{}

func (asTerminalError) Error() string { return "as terminal" }

func (asTerminalError) As(target any) bool {
	return errors.As(brokerkit.Terminal(errors.New("classified")), target)
}

func TestClassify_TerminalFromAsMethod(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("outer: %w", asTerminalError{})
	require.True(t, brokerkit.IsTerminal(err))
	require.False(t, brokerkit.IsDropped(err))
}

// countingUnwrapError counts its Unwrap calls so a test can bound how many
// times a walk visits each node.
type countingUnwrapError struct {
	next  error
	calls *int
}

func (e *countingUnwrapError) Error() string { return "link" }

func (e *countingUnwrapError) Unwrap() error {
	*e.calls++
	return e.next
}

func TestIsTerminal_WalksChainOnce(t *testing.T) {
	t.Parallel()

	const depth = 1000
	var unwraps int
	var err error
	err = errors.New("leaf")
	for range depth {
		err = &countingUnwrapError{next: err, calls: &unwraps}
	}
	require.False(t, brokerkit.IsTerminal(err))
	require.LessOrEqual(t, unwraps, 2*depth)
}
