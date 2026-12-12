package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/task"
	"github.com/nats-io/nats.go/jetstream"
)

// DLQEntry pairs a stream sequence number with a parsed DLQRecord.
type DLQEntry struct {
	Seq    uint64
	Record task.DLQRecord
}

// ListDLQ reads all pending DLQRecord messages from DP_DLQ (subject dp.dlq.>).
func ListDLQ(ctx context.Context, js jetstream.JetStream) ([]DLQEntry, error) {
	s, err := js.Stream(ctx, StreamDLQ)
	if err != nil {
		return nil, fmt.Errorf("lookup stream %s: %w", StreamDLQ, err)
	}
	cons, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{"dp.dlq.>"},
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("create dlq reader: %w", err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return nil, err
	}
	if info.NumPending == 0 {
		return nil, nil
	}

	batch, err := cons.FetchNoWait(int(info.NumPending))
	if err != nil {
		return nil, err
	}
	var entries []DLQEntry
	for msg := range batch.Messages() {
		var rec task.DLQRecord
		if uerr := json.Unmarshal(msg.Data(), &rec); uerr != nil {
			continue
		}
		meta, merr := msg.Metadata()
		if merr != nil {
			continue
		}
		entries = append(entries, DLQEntry{
			Seq:    meta.Sequence.Stream,
			Record: rec,
		})
	}
	return entries, batch.Error()
}

// RetryDLQ re-publishes matching DLQ entries back onto DP_TASKS and removes them from DP_DLQ.
// If taskIDs is empty, all entries are retried.
func RetryDLQ(ctx context.Context, js jetstream.JetStream, pub *Publisher, taskIDs ...string) (int, error) {
	entries, err := ListDLQ(ctx, js)
	if err != nil {
		return 0, err
	}
	want := make(map[string]bool, len(taskIDs))
	for _, id := range taskIDs {
		want[id] = true
	}

	s, err := js.Stream(ctx, StreamDLQ)
	if err != nil {
		return 0, err
	}

	retried := 0
	for _, e := range entries {
		if len(want) > 0 && !want[e.Record.Envelope.TaskID] {
			continue
		}
		retryMsgID := fmt.Sprintf("%s-retry-%d-%d", e.Record.Envelope.TaskID, e.Seq, time.Now().UnixNano())
		if err := pub.PublishTaskWithMsgID(ctx, e.Record.Envelope, retryMsgID); err != nil {
			return retried, err
		}
		if err := s.DeleteMsg(ctx, e.Seq); err != nil {
			return retried, fmt.Errorf("delete dlq seq %d: %w", e.Seq, err)
		}
		retried++
	}
	return retried, nil
}
