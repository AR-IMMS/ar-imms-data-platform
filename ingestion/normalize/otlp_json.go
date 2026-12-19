package normalize

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ErrInvalidRecord marks a payload violating Strict Producer invariants (e.g., missing node_id or event_time_utc).
var ErrInvalidRecord = errors.New("normalize: invalid telemetry record")

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    any      `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpMetricsRequest struct {
	ResourceMetrics []struct {
		Resource     otlpResource `json:"resource"`
		ScopeMetrics []struct {
			Metrics []struct {
				Name  string `json:"name"`
				Unit  string `json:"unit"`
				Gauge *struct {
					DataPoints []otlpNumberDataPoint `json:"dataPoints"`
				} `json:"gauge,omitempty"`
				Sum *struct {
					DataPoints []otlpNumberDataPoint `json:"dataPoints"`
				} `json:"sum,omitempty"`
			} `json:"metrics"`
		} `json:"scopeMetrics"`
	} `json:"resourceMetrics"`
}

type otlpNumberDataPoint struct {
	Attributes   []otlpKeyValue `json:"attributes"`
	TimeUnixNano any            `json:"timeUnixNano"`
	AsDouble     *float64       `json:"asDouble,omitempty"`
	AsInt        any            `json:"asInt,omitempty"`
}

type otlpLogsRequest struct {
	ResourceLogs []struct {
		Resource  otlpResource `json:"resource"`
		ScopeLogs []struct {
			LogRecords []struct {
				TimeUnixNano   any            `json:"timeUnixNano"`
				SeverityNumber int            `json:"severityNumber"`
				SeverityText   string         `json:"severityText"`
				Body           otlpAnyValue   `json:"body"`
				Attributes     []otlpKeyValue `json:"attributes"`
			} `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

func anyValueToString(v otlpAnyValue) (string, bool) {
	if v.StringValue != nil {
		return *v.StringValue, true
	}
	if v.DoubleValue != nil {
		return strconv.FormatFloat(*v.DoubleValue, 'f', -1, 64), true
	}
	if v.BoolValue != nil {
		return strconv.FormatBool(*v.BoolValue), true
	}
	if v.IntValue != nil {
		switch x := v.IntValue.(type) {
		case string:
			return x, true
		case float64:
			return strconv.FormatInt(int64(x), 10), true
		}
	}
	return "", false
}

func attrsToMap(kvs []otlpKeyValue) map[string]string {
	if len(kvs) == 0 {
		return nil
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		if s, ok := anyValueToString(kv.Value); ok {
			out[kv.Key] = s
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func parseUnixNano(v any) (time.Time, error) {
	if v == nil {
		return time.Time{}, fmt.Errorf("%w: missing timeUnixNano", ErrInvalidRecord)
	}
	var ns int64
	switch x := v.(type) {
	case string:
		if strings.TrimSpace(x) == "" {
			return time.Time{}, fmt.Errorf("%w: empty timeUnixNano", ErrInvalidRecord)
		}
		parsed, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			return time.Time{}, fmt.Errorf("%w: invalid timeUnixNano %q: %v", ErrInvalidRecord, x, err)
		}
		ns = parsed
	case float64:
		ns = int64(x)
	default:
		return time.Time{}, fmt.Errorf("%w: unsupported timeUnixNano type", ErrInvalidRecord)
	}
	if ns <= 0 {
		return time.Time{}, fmt.Errorf("%w: non-positive timeUnixNano %d", ErrInvalidRecord, ns)
	}
	return time.Unix(0, ns).UTC().Truncate(time.Microsecond), nil
}

func parseFloatPtr(asDouble *float64, asInt any) *float64 {
	if asDouble != nil {
		v := *asDouble
		return &v
	}
	if asInt != nil {
		switch x := asInt.(type) {
		case string:
			if parsed, err := strconv.ParseFloat(x, 64); err == nil {
				return &parsed
			}
		case float64:
			v := x
			return &v
		}
	}
	return nil
}

func extractNodeID(resMap map[string]string) string {
	if id := strings.TrimSpace(resMap["node_id"]); id != "" {
		return id
	}
	return strings.TrimSpace(resMap["ar_imms.node_id"])
}

func mergeAttributes(resAttrs, itemAttrs map[string]string) map[string]string {
	total := len(resAttrs) + len(itemAttrs)
	if total == 0 {
		return nil
	}
	out := make(map[string]string, total)
	for k, v := range resAttrs {
		if k == "node_id" || k == "ar_imms.node_id" {
			continue
		}
		out[k] = v
	}
	for k, v := range itemAttrs {
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// DecodeOTLPMetricsJSON decodes an OTLP JSON metrics payload into MetricRecordV1 rows.
// Rejects any resource/datapoint missing ar_imms.node_id, metric name, or valid event_time_utc.
func DecodeOTLPMetricsJSON(payload []byte, ingestedAt time.Time, dl *Denylist) ([]MetricRecordV1, error) {
	var req otlpMetricsRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("%w: decode OTLP metrics JSON: %v", ErrInvalidRecord, err)
	}
	ingestedUTC := ingestedAt.UTC().Truncate(time.Microsecond)
	var out []MetricRecordV1
	var errs []error

	for _, rm := range req.ResourceMetrics {
		resMap := attrsToMap(rm.Resource.Attributes)
		nodeID := extractNodeID(resMap)
		if nodeID == "" {
			errs = append(errs, fmt.Errorf("%w: missing required node_id", ErrInvalidRecord))
			continue
		}
		svc := resMap["service.name"]

		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if strings.TrimSpace(m.Name) == "" {
					errs = append(errs, fmt.Errorf("%w: missing metric name", ErrInvalidRecord))
					continue
				}
				var unitPtr *string
				if strings.TrimSpace(m.Unit) != "" {
					u := m.Unit
					unitPtr = &u
				}
				var dps []otlpNumberDataPoint
				if m.Gauge != nil {
					dps = append(dps, m.Gauge.DataPoints...)
				}
				if m.Sum != nil {
					dps = append(dps, m.Sum.DataPoints...)
				}
				for _, dp := range dps {
					evTime, err := parseUnixNano(dp.TimeUnixNano)
					if err != nil {
						errs = append(errs, err)
						continue
					}
					dpMap := attrsToMap(dp.Attributes)
					merged := mergeAttributes(resMap, dpMap)
					if dl != nil && dl.DropMetric(merged, "node", svc) {
						continue
					}
					out = append(out, MetricRecordV1{
						SchemaVersion:   TelemetryV1SchemaVersion,
						EventTimeUTC:    evTime,
						IngestedTimeUTC: ingestedUTC,
						NodeID:          nodeID,
						MetricName:      m.Name,
						Value:           parseFloatPtr(dp.AsDouble, dp.AsInt),
						Unit:            unitPtr,
						Attributes:      merged,
					})
				}
			}
		}
	}
	return out, errors.Join(errs...)
}

// DecodeOTLPLogsJSON decodes an OTLP JSON logs payload into LogRecordV1 rows.
// Rejects any resource/logRecord missing ar_imms.node_id or valid event_time_utc.
func DecodeOTLPLogsJSON(payload []byte, ingestedAt time.Time, dl *Denylist) ([]LogRecordV1, error) {
	var req otlpLogsRequest
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil, fmt.Errorf("%w: decode OTLP logs JSON: %v", ErrInvalidRecord, err)
	}
	ingestedUTC := ingestedAt.UTC().Truncate(time.Microsecond)
	var out []LogRecordV1
	var errs []error

	for _, rl := range req.ResourceLogs {
		resMap := attrsToMap(rl.Resource.Attributes)
		nodeID := extractNodeID(resMap)
		if nodeID == "" {
			errs = append(errs, fmt.Errorf("%w: missing required node_id", ErrInvalidRecord))
			continue
		}
		var svcPtr *string
		svcName := strings.TrimSpace(resMap["service.name"])
		if svcName != "" {
			svcPtr = &svcName
		}

		for _, sl := range rl.ScopeLogs {
			for _, lr := range sl.LogRecords {
				evTime, err := parseUnixNano(lr.TimeUnixNano)
				if err != nil {
					errs = append(errs, err)
					continue
				}
				var bodyPtr *string
				bodyStr, hasBody := anyValueToString(lr.Body)
				if hasBody && bodyStr != "" {
					b := bodyStr
					bodyPtr = &b
				}
				if dl != nil && dl.DropLog(svcName, bodyStr) {
					continue
				}
				lrMap := attrsToMap(lr.Attributes)
				out = append(out, LogRecordV1{
					SchemaVersion:   TelemetryV1SchemaVersion,
					EventTimeUTC:    evTime,
					IngestedTimeUTC: ingestedUTC,
					NodeID:          nodeID,
					Severity:        NormalizeSeverity(lr.SeverityText, lr.SeverityNumber),
					ServiceName:     svcPtr,
					Body:            bodyPtr,
					Attributes:      mergeAttributes(resMap, lrMap),
				})
			}
		}
	}
	return out, errors.Join(errs...)
}
