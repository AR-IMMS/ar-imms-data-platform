package consumer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ErrPermanent marks a payload error that should not be retried and should be routed to DLQ.
var ErrPermanent = errors.New("consumer: permanent message failure")

// Handler processes a raw telemetry message payload from NATS JetStream.
type Handler func(ctx context.Context, subject string, payload []byte) error

// Config configures the JetStream pull consumer for telemetry-sink.
type Config struct {
	Stream       string
	ConsumerName string
	DLQSubject   string
	PollWait     time.Duration
	NakDelay     time.Duration
	MaxDeliver   int
	AckWait      time.Duration
}

// Consumer pulls OTLP/telemetry messages from JetStream with InProgress heartbeats and DLQ routing.
type Consumer struct {
	js      jetstream.JetStream
	cfg     Config
	handler Handler
}

// New constructs a lean JetStream Consumer.
func New(js jetstream.JetStream, cfg Config, handler Handler) *Consumer {
	if cfg.PollWait <= 0 {
		cfg.PollWait = 500 * time.Millisecond
	}
	if cfg.NakDelay <= 0 {
		cfg.NakDelay = 100 * time.Millisecond
	}
	if cfg.MaxDeliver <= 0 {
		cfg.MaxDeliver = 5
	}
	if cfg.AckWait <= 0 {
		cfg.AckWait = 30 * time.Second
	}
	return &Consumer{js: js, cfg: cfg, handler: handler}
}

// EnsureTopology idempotently provisions the JetStream telemetry stream, DLQ stream, and durable consumer.
func EnsureTopology(ctx context.Context, js jetstream.JetStream, cfg Config) error {
	if cfg.Stream == "" {
		cfg.Stream = "OTEL_TELEMETRY"
	}
	if cfg.ConsumerName == "" {
		cfg.ConsumerName = "telemetry-sink"
	}
	if cfg.MaxDeliver <= 0 {
		cfg.MaxDeliver = 5
	}
	if cfg.AckWait <= 0 {
		cfg.AckWait = 30 * time.Second
	}

	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      cfg.Stream,
		Subjects:  []string{"otel.>"},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
		MaxAge:    24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("ensure stream %s: %w", cfg.Stream, err)
	}

	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      "DP_DLQ",
		Subjects:  []string{"dp.dlq.>"},
		Storage:   jetstream.FileStorage,
		Retention: jetstream.LimitsPolicy,
		MaxAge:    72 * time.Hour,
	}); err != nil {
		return fmt.Errorf("ensure stream DP_DLQ: %w", err)
	}

	if _, err := js.CreateOrUpdateConsumer(ctx, cfg.Stream, jetstream.ConsumerConfig{
		Durable:       cfg.ConsumerName,
		FilterSubject: "otel.>",
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxDeliver:    cfg.MaxDeliver,
		AckWait:       cfg.AckWait,
	}); err != nil {
		return fmt.Errorf("ensure consumer %s/%s: %w", cfg.Stream, cfg.ConsumerName, err)
	}
	return nil
}

// Start runs the pull loop until ctx is canceled.
func (c *Consumer) Start(ctx context.Context) error {
	cons, err := c.js.Consumer(ctx, c.cfg.Stream, c.cfg.ConsumerName)
	if err != nil {
		return fmt.Errorf("lookup consumer %s/%s: %w", c.cfg.Stream, c.cfg.ConsumerName, err)
	}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		batch, err := cons.Fetch(10, jetstream.FetchMaxWait(c.cfg.PollWait))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		for msg := range batch.Messages() {
			c.processMessage(ctx, msg)
		}
	}
}

func (c *Consumer) processMessage(ctx context.Context, msg jetstream.Msg) {
	hbInterval := c.cfg.AckWait / 3
	if hbInterval < 25*time.Millisecond {
		hbInterval = 25 * time.Millisecond
	}
	hbDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbDone:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = msg.InProgress()
			}
		}
	}()

	err := c.handler(ctx, msg.Subject(), msg.Data())
	close(hbDone)

	if err == nil {
		ackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = msg.DoubleAck(ackCtx)
		return
	}
	if ctx.Err() != nil {
		return
	}

	var deliveries uint64 = 1
	if meta, merr := msg.Metadata(); merr == nil {
		deliveries = meta.NumDelivered
	}
	if errors.Is(err, ErrPermanent) || deliveries >= uint64(c.cfg.MaxDeliver) {
		if c.cfg.DLQSubject != "" && c.js != nil {
			_, _ = c.js.Publish(ctx, c.cfg.DLQSubject, msg.Data())
		}
		_ = msg.Term()
		return
	}
	_ = msg.NakWithDelay(c.cfg.NakDelay)
}
