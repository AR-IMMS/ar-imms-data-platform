package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/storage"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/nats-io/nats.go/jetstream"
)

// TaskPublisher abstracts task/event publishing so both NATS JetStream and local runners share planner logic.
type TaskPublisher interface {
	PublishTask(ctx context.Context, env task.Envelope) error
	PublishEvent(ctx context.Context, evt task.EventEnvelope) error
}

// Publisher writes envelopes and events to NATS JetStream.
type Publisher struct {
	js jetstream.JetStream
}

// NewPublisher creates a JetStream-backed Publisher.
func NewPublisher(js jetstream.JetStream) *Publisher {
	return &Publisher{js: js}
}

// PublishTask publishes a task envelope with Nats-Msg-Id = TaskID for deduplication.
func (p *Publisher) PublishTask(ctx context.Context, env task.Envelope) error {
	return p.PublishTaskWithMsgID(ctx, env, env.TaskID)
}

// PublishTaskWithMsgID publishes a task envelope with an explicit Nats-Msg-Id (used for DLQ retries).
func (p *Publisher) PublishTaskWithMsgID(ctx context.Context, env task.Envelope, msgID string) error {
	if env.CreatedAt.IsZero() {
		env.CreatedAt = time.Now().UTC()
	}
	b, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal task envelope: %w", err)
	}
	subj := task.SubjectFor(env.Stage, env.Subtype)
	var opts []jetstream.PublishOpt
	if msgID != "" {
		opts = append(opts, jetstream.WithMsgID(msgID))
	}
	if _, err := p.js.Publish(ctx, subj, b, opts...); err != nil {
		return fmt.Errorf("publish task %s to %s: %w", env.TaskID, subj, err)
	}
	return nil
}

// PublishRunReady publishes a RunReadyEvent to DP_RUNS with deterministic dedup ID.
func (p *Publisher) PublishRunReady(ctx context.Context, ev task.RunReadyEvent) error {
	b, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal run ready event: %w", err)
	}
	subj := task.RunReadySubject(ev.RunID, storage.SanitizeToken(ev.ExperimentKey))
	msgID := "runready-" + storage.SanitizeToken(ev.ExperimentKey)
	if _, err := p.js.Publish(ctx, subj, b, jetstream.WithMsgID(msgID)); err != nil {
		return fmt.Errorf("publish run ready %s: %w", ev.ExperimentKey, err)
	}
	return nil
}

// PublishEvent publishes a stage completion/failure audit event to DP_EVENTS.
func (p *Publisher) PublishEvent(ctx context.Context, evt task.EventEnvelope) error {
	if evt.At.IsZero() {
		evt.At = time.Now().UTC()
	}
	b, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal event envelope: %w", err)
	}
	subj := task.EventSubject(evt.Stage, evt.Subtype, evt.Outcome, evt.RunID)
	if _, err := p.js.Publish(ctx, subj, b); err != nil {
		return fmt.Errorf("publish event %s: %w", subj, err)
	}
	return nil
}

// PublishDLQ writes a terminal failure record to DP_DLQ.
func (p *Publisher) PublishDLQ(ctx context.Context, rec task.DLQRecord) error {
	if rec.FailedAt.IsZero() {
		rec.FailedAt = time.Now().UTC()
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal dlq record: %w", err)
	}
	subj := task.DLQSubject(rec.Envelope.Stage, rec.Envelope.Subtype)
	if _, err := p.js.Publish(ctx, subj, b); err != nil {
		return fmt.Errorf("publish dlq %s: %w", subj, err)
	}
	return nil
}
