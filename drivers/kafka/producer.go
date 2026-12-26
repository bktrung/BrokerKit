package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/bktrung/brokerkit/driver"
	"github.com/bktrung/brokerkit/internal/clock"
)

type producer struct {
	conn       *conn
	cfg        driver.ProducerConfig
	clock      clock.Clock
	mu         sync.Mutex
	closed     bool
	closing    bool
	active     int
	activeDone chan struct{}
}

func (p *producer) beginOperation(operation string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.closing {
		return classify(operation, driver.KindTransient, errors.New("kafka: producer is closed"))
	}
	p.active++
	if p.activeDone == nil {
		p.activeDone = make(chan struct{})
	}
	return nil
}

func (p *producer) endOperation() {
	p.mu.Lock()
	p.active--
	if p.active == 0 {
		close(p.activeDone)
		p.activeDone = nil
	}
	p.mu.Unlock()
}

var _ driver.Producer = (*producer)(nil)

// Publish sends messages to Kafka and waits for their broker results. Partial
// failures are returned as PublishError, and an empty batch succeeds.
func (p *producer) Publish(ctx context.Context, msgs ...driver.OutboundMessage) error {
	if err := ctx.Err(); err != nil {
		return classify("publish", driver.KindTransient, err)
	}
	if len(msgs) == 0 {
		return nil
	}
	if err := p.beginOperation("publish"); err != nil {
		return err
	}
	defer p.endOperation()
	if p.conn != nil {
		if raw := p.conn.publishFault.Swap(0); raw != 0 {
			kind := driver.Kind(raw - 1)
			failed := make(map[int]error, len(msgs))
			for index := range msgs {
				failed[index] = classify("publish", kind, errors.New("injected publish fault"))
			}
			return &driver.PublishError{Failed: failed}
		}
	}
	for _, msg := range msgs {
		if msg.EntryPoint {
			return classify("publish", driver.KindFatal, errors.New("kafka: entry-point publishing is unsupported"))
		}
	}
	failed := make(map[int]error)
	records := make([]*kgo.Record, 0, len(msgs))
	recordIndexes := make([]int, 0, len(msgs))
	for i, msg := range msgs {
		if p.cfg.Effective != nil && p.cfg.Effective.MaxMessageBytes > 0 && len(msg.Body) > p.cfg.Effective.MaxMessageBytes {
			failed[i] = classify("publish", driver.KindTooLarge, fmt.Errorf("message body exceeds MaxMessageBytes (%d)", p.cfg.Effective.MaxMessageBytes))
			continue
		}
		records = append(records, recordForMessage(msg, p.currentTime()))
		recordIndexes = append(recordIndexes, i)
	}
	if len(records) == 0 {
		return &driver.PublishError{Failed: failed}
	}

	client := p.conn.publishing.acquire(ctx)
	defer client.users.Done()
	if err := ctx.Err(); err != nil {
		return classify("publish", driver.KindTransient, err)
	}
	results := produce(ctx, client.Client, records)
	brokerFailed, err := failedPublishIndexes(records, results)
	if len(brokerFailed) > 0 {
		client.failed.Store(true)
	}
	if err != nil {
		return classify("publish", driver.KindFatal, err)
	}
	for index, cause := range brokerFailed {
		failed[recordIndexes[index]] = cause
	}
	if len(failed) != 0 {
		return &driver.PublishError{Failed: failed}
	}
	return nil
}

// produce sends the records and waits for every result. When the context of one publish ends, the client
// can cancel the whole request and fail every record buffered for that partition, also those of other
// publishes. A record that failed with a context error while ctx is live is such a neighbour: send it
// again. The broker may have stored it already, so it can be written twice.
func produce(ctx context.Context, client *kgo.Client, records []*kgo.Record) kgo.ProduceResults {
	var finished kgo.ProduceResults
	for {
		var again []*kgo.Record
		for _, result := range client.ProduceSync(ctx, records...) {
			if isContextError(result.Err) && ctx.Err() == nil {
				again = append(again, result.Record)
				continue
			}
			finished = append(finished, result)
		}
		if len(again) == 0 {
			return finished
		}
		records = again
	}
}

func (p *producer) currentTime() time.Time {
	return p.clock.Now()
}

// recordForMessage builds the outgoing record using the producer clock so
// delayed destinations can compute due time from the broker-stored timestamp.
func recordForMessage(msg driver.OutboundMessage, now time.Time) *kgo.Record {
	record := &kgo.Record{
		Topic:     msg.Destination,
		Key:       append([]byte(nil), msg.Key...),
		Value:     append([]byte(nil), msg.Body...),
		Timestamp: now,
		Headers:   make([]kgo.RecordHeader, 0, len(msg.Headers)),
	}
	for _, header := range msg.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{
			Key:   header.Key,
			Value: append([]byte(nil), header.Value...),
		})
	}
	return record
}

func failedPublishIndexes(records []*kgo.Record, results kgo.ProduceResults) (map[int]error, error) {
	indexes := make(map[*kgo.Record]int, len(records))
	for index, record := range records {
		indexes[record] = index
	}

	failed := make(map[int]error)
	accounted := make(map[int]struct{}, len(records))
	for _, result := range results {
		index, ok := indexes[result.Record]
		if !ok {
			return nil, errors.New("kafka: produce result references an unknown record")
		}
		if _, ok := accounted[index]; ok {
			return nil, errors.New("kafka: duplicate produce result for input record")
		}
		accounted[index] = struct{}{}
		if result.Err == nil {
			continue
		}
		kind := kafkaErrorKind(result.Err)
		cause := result.Err
		if kind == driver.KindNotFound {
			cause = errors.Join(driver.ErrDestinationMissing, result.Err)
		}
		failed[index] = classify("publish", kind, cause)
	}
	if len(accounted) != len(records) {
		return nil, errors.New("kafka: produce results omitted an input record")
	}
	return failed, nil
}

// defaultKafkaBatchLinger equals franz-go's own default. It is passed explicitly so the value in
// force is the driver's.
const defaultKafkaBatchLinger = 10 * time.Millisecond

// resolveCompression returns the codec preference for kafka.compression. A named codec gets no
// fallback: a fallback could publish an encoding the operator did not choose and cannot see.
func resolveCompression(options map[string]string) ([]kgo.CompressionCodec, error) {
	value, ok := options["kafka.compression"]
	if !ok {
		return []kgo.CompressionCodec{kgo.SnappyCompression(), kgo.NoCompression()}, nil
	}
	switch strings.ToLower(value) {
	case "none":
		return []kgo.CompressionCodec{kgo.NoCompression()}, nil
	case "gzip":
		return []kgo.CompressionCodec{kgo.GzipCompression()}, nil
	case "snappy":
		return []kgo.CompressionCodec{kgo.SnappyCompression()}, nil
	case "lz4":
		return []kgo.CompressionCodec{kgo.Lz4Compression()}, nil
	case "zstd":
		return []kgo.CompressionCodec{kgo.ZstdCompression()}, nil
	default:
		return nil, fmt.Errorf("kafka: invalid kafka.compression %q; supported codecs are none, gzip, snappy, lz4, zstd", value)
	}
}

// resolveBatchLinger accepts zero, which disables lingering. It refuses a negative value instead
// of clamping it, so a typo does not silently turn lingering off.
func resolveBatchLinger(options map[string]string) (time.Duration, error) {
	value, ok := options["kafka.batchLinger"]
	if !ok {
		return defaultKafkaBatchLinger, nil
	}
	linger, err := time.ParseDuration(value)
	if err != nil || linger < 0 {
		return 0, fmt.Errorf("kafka: invalid kafka.batchLinger %q; must be a non-negative duration", value)
	}
	return linger, nil
}

// Close stops new publishes and waits for active publishes to finish or ctx to expire.
func (p *producer) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return classify("producer.close", driver.KindTransient, err)
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closing = true
	done := p.activeDone
	p.mu.Unlock()

	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return classify("producer.close", driver.KindTransient, ctx.Err())
		}
	}

	p.mu.Lock()
	if !p.closed {
		p.closed = true
	}
	p.mu.Unlock()
	if p.conn != nil {
		p.conn.removeProducer(p)
	}
	return nil
}
