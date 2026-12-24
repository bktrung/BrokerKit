package brokerkit

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type logSink struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

var _ io.Writer = (*logSink)(nil)

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buffer.String()
}

func captureProcessDefault(t *testing.T) *logSink {
	t.Helper()
	previous := slog.Default()
	var output logSink
	slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &output
}

func TestLogSinkIsSafeForConcurrentUse(t *testing.T) {
	var sink logSink
	const writerCount, writesPerWriter = 8, 2000
	start, writersDone, readerDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var writers sync.WaitGroup
	writers.Add(writerCount)
	for range writerCount {
		go func() {
			defer writers.Done()
			<-start
			for range writesPerWriter {
				_, _ = sink.Write([]byte("log\n"))
				runtime.Gosched()
			}
		}()
	}
	go func() {
		defer close(readerDone)
		<-start
		for {
			select {
			case <-writersDone:
				return
			default:
				_ = sink.String()
				runtime.Gosched()
			}
		}
	}()
	close(start)
	go func() { writers.Wait(); close(writersDone) }()
	<-readerDone
	require.Equal(t, writerCount*writesPerWriter, strings.Count(sink.String(), "log\n"))
}

func newLoggerConsumerRunner(t *testing.T, logger *slog.Logger, handler func(context.Context, *Event, error)) (*Client, *Runner, *dispatchConsumer) {
	t.Helper()
	consumer := newDispatchConsumer()
	opts := []Option{WithDriver(&dispatchDriver{conn: &dispatchConn{consumer: consumer, producer: &dispatchProducer{}, admin: &dispatchAdmin{}}})}
	if logger != nil {
		opts = append(opts, WithLogger(logger))
	}
	if handler != nil {
		opts = append(opts, WithErrorHandler(handler))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	return client, &Runner{client: client, subscription: Subscription{Name: "orders"}, consumer: consumer}, consumer
}

func newLoggerHandoffRunner(t *testing.T, logger *slog.Logger, handler func(context.Context, *Event, error)) (*Client, *Runner) {
	t.Helper()
	opts := []Option{WithDriver(&testDriver{conn: &testConn{}})}
	if logger != nil {
		opts = append(opts, WithLogger(logger))
	}
	if handler != nil {
		opts = append(opts, WithErrorHandler(handler))
	}
	client, err := New(context.Background(), testClientConfig(t), opts...)
	require.NoError(t, err)
	return client, &Runner{client: client, subscription: Subscription{Name: "orders"}}
}

func TestLoggerRouting(t *testing.T) {
	t.Run("capability_off_default_without_logger", func(t *testing.T) {
		def := captureProcessDefault(t)
		c, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{}}))
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		require.Empty(t, def.String())
	})
	t.Run("capability_uses_configured_logger", func(t *testing.T) {
		def := captureProcessDefault(t)
		var out logSink
		c, err := New(context.Background(), testClientConfig(t), WithDriver(&testDriver{conn: &testConn{}}), WithLogger(slog.New(slog.NewTextHandler(&out, nil))))
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		require.Contains(t, out.String(), "brokerkit capability unavailable")
		require.Empty(t, def.String())
	})
	t.Run("consumer_error_routing", func(t *testing.T) {
		for _, tc := range []struct {
			name, wantDef, wantCfg string
			cfgLog, withHandler    bool
		}{
			{"default", "brokerkit consumer error", "", false, false},
			{"configured", "", "brokerkit consumer error", true, false},
			{"handler", "", "", false, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				def := captureProcessDefault(t)
				var out logSink
				var logger *slog.Logger
				if tc.cfgLog {
					logger = slog.New(slog.NewTextHandler(&out, nil))
				}
				var rec *errorHandlerRecorder
				var h func(context.Context, *Event, error)
				if tc.withHandler {
					rec = newErrorHandlerRecorder()
					h = rec.handle
				}
				c, r, consumer := newLoggerConsumerRunner(t, logger, h)
				t.Cleanup(func() { _ = c.Close(context.Background()) })
				consumer.errs <- errors.New("connection lost")
				require.NoError(t, consumeRunnerErrors(r, context.Background()))
				if rec != nil {
					rec.waitForCall(t, time.Second)
				}
				if tc.wantDef != "" {
					require.Contains(t, def.String(), tc.wantDef)
				} else {
					require.Empty(t, def.String())
				}
				if tc.wantCfg != "" {
					require.Contains(t, out.String(), tc.wantCfg)
				}
			})
		}
	})
	t.Run("successor_hold_routing", func(t *testing.T) {
		for _, withHandler := range []bool{false, true} {
			name := "without_error_handler"
			if withHandler {
				name = "with_error_handler"
			}
			t.Run(name, func(t *testing.T) {
				def := captureProcessDefault(t)
				var rec *errorHandlerRecorder
				var h func(context.Context, *Event, error)
				if withHandler {
					rec = newErrorHandlerRecorder()
					h = rec.handle
				}
				c, r := newLoggerHandoffRunner(t, nil, h)
				t.Cleanup(func() { _ = c.Close(context.Background()) })
				hold := &successorHold{runner: r, spec: &successorPublishSpec{op: "retry", event: func() *Event { return nil }}}
				hold.begin(context.Background(), errors.New("temporary"))
				hold.begin(context.Background(), errors.New("still temporary"))
				if withHandler {
					rec.waitForCall(t, time.Second)
					require.Empty(t, def.String())
				} else {
					require.Equal(t, 1, strings.Count(def.String(), "the subscription waits and tries again"))
				}
				hold.resolved = true
				hold.end()
				require.Equal(t, 1, strings.Count(def.String(), "brokerkit subscription continues"))
			})
		}
	})
}

func TestRetiredCloseFailuresUseLastResortLogger(t *testing.T) {
	producerErr, connectionErr := errors.New("retired producer close failed"), errors.New("retired connection close failed")
	for _, stage := range []struct {
		name            string
		producerErr     error
		loggedErr       error
		connectionCalls int
	}{
		{"producer", producerErr, producerErr, 0},
		{"connection", nil, connectionErr, 1},
	} {
		for _, configured := range []bool{false, true} {
			label := stage.name + "/without_logger"
			if configured {
				label = stage.name + "/with_logger"
			}
			t.Run(label, func(t *testing.T) {
				def := captureProcessDefault(t)
				var out logSink
				opts := []Option{WithDriver(&testDriver{conn: &testConn{}})}
				if configured {
					opts = append(opts, WithLogger(slog.New(slog.NewTextHandler(&out, nil))))
				}
				c, err := New(context.Background(), testClientConfig(t), opts...)
				require.NoError(t, err)
				t.Cleanup(func() { _ = c.Close(context.Background()) })
				c.mu.Lock()
				epoch := c.current.epoch
				c.current.epoch++
				c.mu.Unlock()
				retired := &testConn{closeErr: connectionErr}
				c.retireConnection(context.Background(), &stubProducer{onClose: func(context.Context) error { return stage.producerErr }}, retired, epoch)
				require.Equal(t, stage.connectionCalls, retired.closeCalls)
				if configured {
					require.Contains(t, out.String(), stage.loggedErr.Error())
					require.Empty(t, def.String())
				} else {
					require.Contains(t, def.String(), stage.loggedErr.Error())
				}
			})
		}
	}
}
