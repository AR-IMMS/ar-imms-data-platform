package normalize

import (
	"strings"
	"time"
)

const TelemetryV1SchemaVersion = "1.0"

// MetricRecordV1 is the M1 L1 Parquet contract for telemetry/v1/metrics.
// Uses explicit pointers for nullable fields and MAP<STRING, STRING> for dynamic OTel labels.
type MetricRecordV1 struct {
	SchemaVersion   string            `parquet:"schema_version"`
	EventTimeUTC    time.Time         `parquet:"event_time_utc,timestamp(microsecond)"`
	IngestedTimeUTC time.Time         `parquet:"ingested_time_utc,timestamp(microsecond)"`
	NodeID          string            `parquet:"node_id"`
	MetricName      string            `parquet:"metric_name"`
	Value           *float64          `parquet:"value,optional"`
	Unit            *string           `parquet:"unit,optional"`
	Attributes      map[string]string `parquet:"attributes,optional"`
}

// LogRecordV1 is the M1 L1 Parquet contract for telemetry/v1/logs.
// Severity is normalized to an explicit enum (DEBUG|INFO|WARN|ERROR|FATAL) or nil.
type LogRecordV1 struct {
	SchemaVersion   string            `parquet:"schema_version"`
	EventTimeUTC    time.Time         `parquet:"event_time_utc,timestamp(microsecond)"`
	IngestedTimeUTC time.Time         `parquet:"ingested_time_utc,timestamp(microsecond)"`
	NodeID          string            `parquet:"node_id"`
	Severity        *string           `parquet:"severity,optional"`
	ServiceName     *string           `parquet:"service_name,optional"`
	Body            *string           `parquet:"body,optional"`
	Attributes      map[string]string `parquet:"attributes,optional"`
}

// NormalizeSeverity maps OTel severityText / severityNumber to DEBUG|INFO|WARN|ERROR|FATAL or nil.
func NormalizeSeverity(raw string, severityNumber int) *string {
	s := strings.ToUpper(strings.TrimSpace(raw))
	var out string
	switch {
	case strings.HasPrefix(s, "DEBUG"), strings.HasPrefix(s, "TRACE"):
		out = "DEBUG"
	case strings.HasPrefix(s, "INFO"):
		out = "INFO"
	case strings.HasPrefix(s, "WARN"):
		out = "WARN"
	case strings.HasPrefix(s, "ERR"):
		out = "ERROR"
	case strings.HasPrefix(s, "FATAL"), strings.HasPrefix(s, "CRIT"), strings.HasPrefix(s, "EMERG"):
		out = "FATAL"
	case severityNumber >= 1 && severityNumber <= 8:
		out = "DEBUG"
	case severityNumber >= 9 && severityNumber <= 12:
		out = "INFO"
	case severityNumber >= 13 && severityNumber <= 16:
		out = "WARN"
	case severityNumber >= 17 && severityNumber <= 20:
		out = "ERROR"
	case severityNumber >= 21:
		out = "FATAL"
	default:
		return nil
	}
	return &out
}
