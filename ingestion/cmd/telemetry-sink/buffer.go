package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/normalize"
	parquetio "github.com/AR-IMMS/ar-imms-data-platform/ingestion/parquet"
	"github.com/AR-IMMS/ar-imms-data-platform/ingestion/uploader"
)

// PartPath returns the canonical M1 v1 R2/LocalFS path partitioned by event_time_utc UTC date.
func PartPath(signal, dt string, now time.Time, shortID string) string {
	return fmt.Sprintf("telemetry/v1/%s/dt=%s/part-%d-%s.parquet", signal, dt, now.UTC().UnixMilli(), shortID)
}

func randomShortID() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "00000000"
	}
	return hex.EncodeToString(b[:])
}

// PartitionBuffer batches MetricRecordV1 and LogRecordV1 by UTC date (dt=YYYY-MM-DD)
// derived strictly from event_time_utc and flushes Zstd Parquet files via Uploader.
type PartitionBuffer struct {
	mu            sync.Mutex
	up            uploader.Uploader
	maxRows       int
	metricsByDate map[string][]normalize.MetricRecordV1
	logsByDate    map[string][]normalize.LogRecordV1
	nowFn         func() time.Time
}

// NewPartitionBuffer constructs a PartitionBuffer with maxRows flush threshold per partition.
func NewPartitionBuffer(up uploader.Uploader, maxRows int) *PartitionBuffer {
	if maxRows <= 0 {
		maxRows = 5000
	}
	return &PartitionBuffer{
		up:            up,
		maxRows:       maxRows,
		metricsByDate: make(map[string][]normalize.MetricRecordV1),
		logsByDate:    make(map[string][]normalize.LogRecordV1),
		nowFn:         func() time.Time { return time.Now().UTC() },
	}
}

// AddMetrics appends MetricRecordV1 rows into their event_time_utc date buckets and flushes full buckets.
func (b *PartitionBuffer) AddMetrics(ctx context.Context, recs []normalize.MetricRecordV1) error {
	if len(recs) == 0 {
		return nil
	}
	var toFlush map[string]struct{}
	b.mu.Lock()
	for _, r := range recs {
		dt := r.EventTimeUTC.UTC().Format("2006-01-02")
		b.metricsByDate[dt] = append(b.metricsByDate[dt], r)
		if len(b.metricsByDate[dt]) >= b.maxRows {
			if toFlush == nil {
				toFlush = make(map[string]struct{})
			}
			toFlush[dt] = struct{}{}
		}
	}
	b.mu.Unlock()

	for dt := range toFlush {
		if err := b.flushMetricsDate(ctx, dt); err != nil {
			return err
		}
	}
	return nil
}

// AddLogs appends LogRecordV1 rows into their event_time_utc date buckets and flushes full buckets.
func (b *PartitionBuffer) AddLogs(ctx context.Context, recs []normalize.LogRecordV1) error {
	if len(recs) == 0 {
		return nil
	}
	var toFlush map[string]struct{}
	b.mu.Lock()
	for _, r := range recs {
		dt := r.EventTimeUTC.UTC().Format("2006-01-02")
		b.logsByDate[dt] = append(b.logsByDate[dt], r)
		if len(b.logsByDate[dt]) >= b.maxRows {
			if toFlush == nil {
				toFlush = make(map[string]struct{})
			}
			toFlush[dt] = struct{}{}
		}
	}
	b.mu.Unlock()

	for dt := range toFlush {
		if err := b.flushLogsDate(ctx, dt); err != nil {
			return err
		}
	}
	return nil
}

func (b *PartitionBuffer) flushMetricsDate(ctx context.Context, dt string) error {
	b.mu.Lock()
	rows := b.metricsByDate[dt]
	if len(rows) == 0 {
		b.mu.Unlock()
		return nil
	}
	delete(b.metricsByDate, dt)
	b.mu.Unlock()

	// Sort by (node_id, metric_name, event_time_utc) for optimal Zstd compression and DuckDB row-group pruning.
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].NodeID != rows[j].NodeID {
			return rows[i].NodeID < rows[j].NodeID
		}
		if rows[i].MetricName != rows[j].MetricName {
			return rows[i].MetricName < rows[j].MetricName
		}
		return rows[i].EventTimeUTC.Before(rows[j].EventTimeUTC)
	})

	rel := PartPath("metrics", dt, b.nowFn(), randomShortID())
	if _, err := parquetio.WriteFile(ctx, b.up, rel, rows); err != nil {
		// Re-queue on transient failure so data is not silently dropped.
		b.mu.Lock()
		b.metricsByDate[dt] = append(rows, b.metricsByDate[dt]...)
		b.mu.Unlock()
		return err
	}
	return nil
}

func (b *PartitionBuffer) flushLogsDate(ctx context.Context, dt string) error {
	b.mu.Lock()
	rows := b.logsByDate[dt]
	if len(rows) == 0 {
		b.mu.Unlock()
		return nil
	}
	delete(b.logsByDate, dt)
	b.mu.Unlock()

	// Sort by (node_id, event_time_utc) for optimal Zstd compression and DuckDB row-group pruning.
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].NodeID != rows[j].NodeID {
			return rows[i].NodeID < rows[j].NodeID
		}
		return rows[i].EventTimeUTC.Before(rows[j].EventTimeUTC)
	})

	rel := PartPath("logs", dt, b.nowFn(), randomShortID())
	if _, err := parquetio.WriteFile(ctx, b.up, rel, rows); err != nil {
		b.mu.Lock()
		b.logsByDate[dt] = append(rows, b.logsByDate[dt]...)
		b.mu.Unlock()
		return err
	}
	return nil
}

// FlushAll flushes all buffered metric and log partitions in deterministic date order.
func (b *PartitionBuffer) FlushAll(ctx context.Context) error {
	b.mu.Lock()
	mDates := make([]string, 0, len(b.metricsByDate))
	for dt := range b.metricsByDate {
		mDates = append(mDates, dt)
	}
	lDates := make([]string, 0, len(b.logsByDate))
	for dt := range b.logsByDate {
		lDates = append(lDates, dt)
	}
	b.mu.Unlock()

	sort.Strings(mDates)
	sort.Strings(lDates)

	for _, dt := range mDates {
		if err := b.flushMetricsDate(ctx, dt); err != nil {
			return err
		}
	}
	for _, dt := range lDates {
		if err := b.flushLogsDate(ctx, dt); err != nil {
			return err
		}
	}
	return nil
}

// RunPeriodicFlush flushes buffered partitions every interval until ctx is canceled.
func (b *PartitionBuffer) RunPeriodicFlush(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.FlushAll(ctx); err != nil && ctx.Err() == nil {
				log.Printf("telemetry-sink periodic flush error: %v", err)
			}
		}
	}
}
