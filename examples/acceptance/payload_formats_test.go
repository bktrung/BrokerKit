package acceptance_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/bktrung/brokerkit"
	"github.com/bktrung/brokerkit/codec"
	"github.com/bktrung/brokerkit/codec/protobuf"
	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/drivers/inmem"
)

type payloadCase struct {
	eventType, contentType string
	payload                any
	body                   []byte
	check                  func(*brokerkit.Event) error
}

func payloadCases() []payloadCase {
	checkString := func(want string) func(*brokerkit.Event) error {
		return func(event *brokerkit.Event) error {
			var got wrapperspb.StringValue
			if err := event.Decode(&got); err != nil {
				return err
			}
			if got.GetValue() != want {
				return fmt.Errorf("decoded %q, want %q", got.GetValue(), want)
			}
			// Typed hands the codec a pointer to the message pointer.
			return brokerkit.Typed(func(_ context.Context, _ *brokerkit.Event, message *wrapperspb.StringValue) error {
				if message.GetValue() != want {
					return fmt.Errorf("typed handler got %q, want %q", message.GetValue(), want)
				}
				return nil
			}).Handle(context.Background(), event)
		}
	}
	return []payloadCase{
		{
			eventType: "payload.json.v1", contentType: "application/json",
			payload: map[string]int{"n": 1}, body: []byte(`{"n":1}`),
			check: func(event *brokerkit.Event) error {
				var got map[string]int
				if err := event.Decode(&got); err != nil {
					return err
				}
				if got["n"] != 1 {
					return fmt.Errorf("decoded %v", got)
				}
				return nil
			},
		},
		{
			eventType: "payload.protobuf.v1", contentType: "application/protobuf",
			payload: wrapperspb.String("hello"), body: []byte("\x0a\x05hello"), check: checkString("hello"),
		},
		{
			// A message holding only default values has an empty body.
			eventType: "payload.empty.v1", contentType: "application/protobuf",
			payload: wrapperspb.String(""), body: []byte{}, check: checkString(""),
		},
		{
			eventType: "payload.bytes.v1", contentType: "application/avro",
			payload: []byte{0x00, 0xff, 0x0a}, body: []byte{0x00, 0xff, 0x0a},
			check: func(event *brokerkit.Event) error {
				var got []byte
				if err := event.Decode(&got); err != nil {
					return err
				}
				if string(got) != "\x00\xff\x0a" {
					return fmt.Errorf("decoded %x", got)
				}
				return nil
			},
		},
	}
}

// runPayloadFormats publishes every payload case in one batch. Each handler
// fails the first attempt and dead-letters the second, so the body and the
// content type are checked on the main, retry and dead-letter routes.
func runPayloadFormats(t *testing.T, d driver.Driver, cfg brokerkit.Config, topic, subscription string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := brokerkit.New(ctx, cfg,
		brokerkit.WithDriver(d),
		brokerkit.WithCodec(codec.JSON{}, protobuf.Codec{}, codec.Bytes{MediaType: "application/avro"}),
		brokerkit.WithPublishTopics(topic),
		brokerkit.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)
	require.NoError(t, err)

	cases := payloadCases()
	handled := make(chan error, 4*len(cases))
	dead := make(chan brokerkit.DeadLettered, 4*len(cases))
	handlers := make(map[string]brokerkit.Handler, len(cases))
	batch := make([]brokerkit.Message, 0, len(cases))
	want := make(map[string]payloadCase, len(cases))
	for _, tc := range cases {
		want[tc.eventType] = tc
		opts := []brokerkit.PublishOption{brokerkit.WithTopic(topic)}
		if tc.contentType != "application/json" {
			opts = append(opts, brokerkit.WithContentType(tc.contentType))
		}
		batch = append(batch, brokerkit.Message{EventType: tc.eventType, Payload: tc.payload, Opts: opts})
		handlers[tc.eventType] = brokerkit.HandlerFunc(func(_ context.Context, event *brokerkit.Event) error {
			err := tc.check(event)
			if got, _ := event.Header("datacontenttype"); got != tc.contentType {
				err = errors.Join(err, fmt.Errorf("content type %q, want %q", got, tc.contentType))
			}
			if err != nil {
				err = fmt.Errorf("%s attempt %d: %w", tc.eventType, event.Attempt(), err)
			}
			handled <- err
			if event.Attempt() == 1 {
				return errors.New("retry once")
			}
			return brokerkit.Terminal(errors.New("dead-letter the retry"))
		})
	}
	runner, err := client.Subscribe(ctx, brokerkit.Subscription{
		Name: subscription, Topics: []string{topic}, Concurrency: 1, Prefetch: 4,
		Priorities:     []brokerkit.Priority{brokerkit.PriorityMedium},
		Retry:          brokerkit.RetryConfig{MaxAttempts: 3, Tiers: []time.Duration{time.Second}},
		HandlerTimeout: time.Second, Handlers: handlers,
		OnDeadLetter: func(_ context.Context, message brokerkit.DeadLettered) { dead <- message },
	})
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Run(ctx) }()
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer closeCancel()
		require.NoError(t, client.Close(closeCtx))
		<-runDone
	}()

	// The runner binds its queues when it starts, and RabbitMQ returns a message
	// published before then.
	require.Eventually(t, func() bool { return client.Ready(ctx) == nil }, 30*time.Second, 50*time.Millisecond)
	result, err := client.Publisher().PublishBatch(ctx, batch)
	require.NoError(t, err)
	for i, message := range result.Results {
		require.NoError(t, message.Err, batch[i].EventType)
	}
	for range 2 * len(cases) {
		select {
		case err := <-handled:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("timed out waiting for the handlers")
		}
	}
	for range cases {
		select {
		case message := <-dead:
			tc := want[message.Envelope.Type]
			require.Equal(t, brokerkit.ReasonTerminal, message.Reason, tc.eventType)
			require.Equal(t, tc.contentType, message.Envelope.DataContentType, tc.eventType)
			require.Equal(t, string(tc.body), string(message.Body), tc.eventType)
		case <-ctx.Done():
			t.Fatal("timed out waiting for the dead letters")
		}
	}
}

func TestPayloadFormatsInMemory(t *testing.T) {
	runPayloadFormats(t, inmem.New(), acceptanceFlowConfig(), "acceptance.payloads", "acceptance-payloads")
}
