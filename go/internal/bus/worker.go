package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/nats-io/nats.go/jetstream"
)

// ErrPermanent marks a task failure that should not be retried and should move straight to DP_DLQ.
var ErrPermanent = errors.New("permanent task failure")

// TaskOutcome is returned by a WorkerHandler upon successful task processing.
type TaskOutcome struct {
	ManifestDir string
}

// WorkerHandler processes a single task Envelope.
type WorkerHandler func(ctx context.Context, env task.Envelope) (TaskOutcome, error)

// WorkerConfig controls pull-consumer polling, heartbeats, and retry behavior.
type WorkerConfig struct {
	ConsumerName string
	PollWait     time.Duration
	NakDelay     time.Duration
	MaxDeliver   int
	AckWait      time.Duration
}

// Worker consumes tasks from a durable pull consumer on DP_TASKS with InProgress heartbeats.
type Worker struct {
	js      jetstream.JetStream
	pub     *Publisher
	cfg     WorkerConfig
	handler WorkerHandler
}

// NewWorker constructs a JetStream pull worker for a given consumer.
func NewWorker(js jetstream.JetStream, pub *Publisher, cfg WorkerConfig, handler WorkerHandler) *Worker {
	if cfg.PollWait <= 0 {
		cfg.PollWait = 500 * time.Millisecond
	}
	if cfg.NakDelay <= 0 {
		cfg.NakDelay = 50 * time.Millisecond
	}
	if cfg.MaxDeliver <= 0 {
		cfg.MaxDeliver = 6
	}
	if cfg.AckWait <= 0 {
		cfg.AckWait = 2 * time.Minute
	}
	return &Worker{js: js, pub: pub, cfg: cfg, handler: handler}
}

// Run polls and executes tasks until ctx is canceled.
func (w *Worker) Run(ctx context.Context) error {
	cons, err := w.js.Consumer(ctx, StreamTasks, w.cfg.ConsumerName)
	if err != nil {
		return fmt.Errorf("lookup consumer %s: %w", w.cfg.ConsumerName, err)
	}
	info, err := cons.Info(ctx)
	if err == nil && info.Config.AckWait > 0 {
		w.cfg.AckWait = info.Config.AckWait
		if info.Config.MaxDeliver > 0 {
			w.cfg.MaxDeliver = info.Config.MaxDeliver
		}
	}

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(w.cfg.PollWait))
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		for msg := range batch.Messages() {
			w.processMessage(ctx, msg)
		}
		if batch.Error() != nil && !errors.Is(batch.Error(), context.DeadlineExceeded) && !errors.Is(batch.Error(), jetstream.ErrMsgIteratorClosed) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
}

func (w *Worker) processMessage(ctx context.Context, msg jetstream.Msg) {
	var env task.Envelope
	if err := json.Unmarshal(msg.Data(), &env); err != nil {
		_ = msg.Term()
		return
	}

	// Defer execution if NotBefore hasn't arrived yet.
	if env.NotBefore != nil {
		now := time.Now().UTC()
		if now.Before(*env.NotBefore) {
			delay := env.NotBefore.Sub(now)
			if delay > 30*time.Second {
				delay = 30 * time.Second
			}
			_ = msg.NakWithDelay(delay)
			return
		}
	}

	hbInterval := w.cfg.AckWait / 3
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

	outcome, err := w.handler(ctx, env)
	close(hbDone)

	if err == nil {
		ackCtx, ackCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer ackCancel()
		if w.pub != nil {
			_ = w.pub.PublishEvent(ackCtx, task.EventEnvelope{
				TaskID:        env.TaskID,
				Stage:         env.Stage,
				Subtype:       env.Subtype,
				Outcome:       "completed",
				RunID:         env.RunID,
				ExperimentKey: env.ExperimentKey,
				ManifestDir:   outcome.ManifestDir,
				At:            time.Now().UTC(),
			})
		}
		_ = msg.DoubleAck(ackCtx)
		return
	}

	if ctx.Err() != nil {
		// Worker shutting down before ack; allow redelivery immediately on next worker.
		return
	}

	var deliveries uint64 = 1
	if meta, merr := msg.Metadata(); merr == nil {
		deliveries = meta.NumDelivered
	}

	if errors.Is(err, ErrPermanent) || deliveries >= uint64(w.cfg.MaxDeliver) {
		if w.pub != nil {
			_ = w.pub.PublishDLQ(ctx, task.DLQRecord{
				Envelope:   env,
				Error:      err.Error(),
				Deliveries: deliveries,
				FailedAt:   time.Now().UTC(),
			})
			_ = w.pub.PublishEvent(ctx, task.EventEnvelope{
				TaskID:        env.TaskID,
				Stage:         env.Stage,
				Subtype:       env.Subtype,
				Outcome:       "failed",
				RunID:         env.RunID,
				ExperimentKey: env.ExperimentKey,
				Error:         err.Error(),
				At:            time.Now().UTC(),
			})
		}
		_ = msg.Term()
		return
	}

	_ = msg.NakWithDelay(w.cfg.NakDelay)
}
