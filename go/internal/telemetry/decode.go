package telemetry

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"

	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/config"
	"github.com/AR-IMMS/ar-imms-data-platform/go/internal/normalize"
)

type otlpKeyValue struct {
	Key   string       `json:"key"`
	Value otlpAnyValue `json:"value"`
}

type otlpAnyValue struct {
	StringValue *string        `json:"stringValue,omitempty"`
	BoolValue   *bool          `json:"boolValue,omitempty"`
	IntValue    any            `json:"intValue,omitempty"`
	DoubleValue *float64       `json:"doubleValue,omitempty"`
	ArrayValue  *otlpArrayVal  `json:"arrayValue,omitempty"`
	KvlistValue *otlpKVListVal `json:"kvlistValue,omitempty"`
	BytesValue  *string        `json:"bytesValue,omitempty"`
}

type otlpArrayVal struct {
	Values []otlpAnyValue `json:"values"`
}

type otlpKVListVal struct {
	Values []otlpKeyValue `json:"values"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpScope struct {
	Name       string         `json:"name"`
	Version    string         `json:"version"`
	Attributes []otlpKeyValue `json:"attributes"`
}

type otlpMetricsRequest struct {
	ResourceMetrics []otlpResourceMetrics `json:"resourceMetrics"`
}

type otlpResourceMetrics struct {
	Resource     otlpResource       `json:"resource"`
	ScopeMetrics []otlpScopeMetrics `json:"scopeMetrics"`
}

type otlpScopeMetrics struct {
	Scope   otlpScope    `json:"scope"`
	Metrics []otlpMetric `json:"metrics"`
}

type otlpMetric struct {
	Name      string         `json:"name"`
	Gauge     *otlpGauge     `json:"gauge,omitempty"`
	Sum       *otlpSum       `json:"sum,omitempty"`
	Histogram *otlpHistogram `json:"histogram,omitempty"`
}

type otlpGauge struct {
	DataPoints []otlpNumberDataPoint `json:"dataPoints"`
}

type otlpSum struct {
	DataPoints []otlpNumberDataPoint `json:"dataPoints"`
}

type otlpNumberDataPoint struct {
	Attributes   []otlpKeyValue `json:"attributes"`
	TimeUnixNano any            `json:"timeUnixNano"`
	AsDouble     any            `json:"asDouble,omitempty"`
	AsInt        any            `json:"asInt,omitempty"`
}

type otlpHistogram struct {
	DataPoints []otlpHistogramDataPoint `json:"dataPoints"`
}

type otlpHistogramDataPoint struct {
	Attributes   []otlpKeyValue `json:"attributes"`
	TimeUnixNano any            `json:"timeUnixNano"`
	Count        any            `json:"count,omitempty"`
	Sum          *float64       `json:"sum,omitempty"`
}

type otlpLogsRequest struct {
	ResourceLogs []otlpResourceLogs `json:"resourceLogs"`
}

type otlpResourceLogs struct {
	Resource  otlpResource    `json:"resource"`
	ScopeLogs []otlpScopeLogs `json:"scopeLogs"`
}

type otlpScopeLogs struct {
	Scope      otlpScope       `json:"scope"`
	LogRecords []otlpLogRecord `json:"logRecords"`
}

type otlpLogRecord struct {
	TimeUnixNano         any            `json:"timeUnixNano"`
	ObservedTimeUnixNano any            `json:"observedTimeUnixNano"`
	SeverityNumber       any            `json:"severityNumber"`
	SeverityText         string         `json:"severityText"`
	Body                 *otlpAnyValue  `json:"body,omitempty"`
	Attributes           []otlpKeyValue `json:"attributes"`
	TraceID              string         `json:"traceId"`
	SpanID               string         `json:"spanId"`
}

// DecodeOTLPMetricsJSON decodes an OTLP/HTTP JSON ExportMetricsServiceRequest into MetricRow slices.
func DecodeOTLPMetricsJSON(body []byte) ([]normalize.MetricRow, error) {
	var req otlpMetricsRequest
	if err := decodeSingleJSON(body, &req); err != nil {
		return nil, fmt.Errorf("decode otlp metrics json: %w", err)
	}
	if req.ResourceMetrics == nil {
		return nil, fmt.Errorf("decode otlp metrics json: missing resourceMetrics")
	}

	var rows []normalize.MetricRow
	for _, rm := range req.ResourceMetrics {
		resAttrs := kvToMap(rm.Resource.Attributes)
		nodeID, host, service, container := extractResourceIdentity(resAttrs)
		entityKind, entityID := resolveEntity(nodeID, host)

		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Gauge != nil {
					for _, dp := range m.Gauge.DataPoints {
						if row, ok := buildNumberMetricRow(m.Name, dp, resAttrs, nodeID, entityKind, entityID, host, service, container); ok {
							rows = append(rows, row)
						}
					}
				}
				if m.Sum != nil {
					for _, dp := range m.Sum.DataPoints {
						if row, ok := buildNumberMetricRow(m.Name, dp, resAttrs, nodeID, entityKind, entityID, host, service, container); ok {
							rows = append(rows, row)
						}
					}
				}
				if m.Histogram != nil {
					for _, dp := range m.Histogram.DataPoints {
						if row, ok := buildHistogramMetricRow(m.Name, dp, resAttrs, nodeID, entityKind, entityID, host, service, container); ok {
							rows = append(rows, row)
						}
					}
				}
			}
		}
	}
	return rows, nil
}

// DecodeOTLPLogsJSON decodes an OTLP/HTTP JSON ExportLogsServiceRequest into LogRow slices.
func DecodeOTLPLogsJSON(body []byte) ([]normalize.LogRow, error) {
	var req otlpLogsRequest
	if err := decodeSingleJSON(body, &req); err != nil {
		return nil, fmt.Errorf("decode otlp logs json: %w", err)
	}
	if req.ResourceLogs == nil {
		return nil, fmt.Errorf("decode otlp logs json: missing resourceLogs")
	}

	var rows []normalize.LogRow
	for _, rl := range req.ResourceLogs {
		resAttrs := kvToMap(rl.Resource.Attributes)
		nodeID, host, service, _ := extractResourceIdentity(resAttrs)
		_, entityID := resolveEntity(nodeID, host)

		for _, sl := range rl.ScopeLogs {
			for _, lr := range sl.LogRecords {
				tsNs, ok := parseNano(lr.TimeUnixNano)
				if !ok {
					tsNs, _ = parseNano(lr.ObservedTimeUnixNano)
				}
				tsMs := tsNs / 1_000_000

				severity := strings.TrimSpace(lr.SeverityText)
				if severity == "" {
					if sevNum, ok := anyToString(lr.SeverityNumber); ok {
						severity = sevNum
					}
				}

				merged := mergeAttrMaps(resAttrs, kvToMap(lr.Attributes))
				canonAttrs, err := config.CanonicalJSON(merged)
				if err != nil {
					canonAttrs = []byte("{}")
				}

				rows = append(rows, normalize.LogRow{
					TsMs:           tsMs,
					EntityID:       entityID,
					NodeID:         nodeID,
					Service:        service,
					Host:           host,
					Severity:       severity,
					Body:           extractLogBody(lr.Body),
					TraceID:        lr.TraceID,
					SpanID:         lr.SpanID,
					AttributesJSON: string(canonAttrs),
					SchemaVersion:  normalize.SchemaVersion,
				})
			}
		}
	}
	return rows, nil
}

func decodeSingleJSON(body []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON data")
	}
	return nil
}

func buildNumberMetricRow(
	metricName string,
	dp otlpNumberDataPoint,
	resAttrs map[string]any,
	nodeID, entityKind, entityID, host, service, container string,
) (normalize.MetricRow, bool) {
	val, ok := extractPointValue(dp.AsDouble, dp.AsInt)
	if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
		return normalize.MetricRow{}, false
	}
	tsNs, _ := parseNano(dp.TimeUnixNano)
	return finalizeMetricRow(metricName, tsNs/1_000_000, val, mergeAttrMaps(resAttrs, kvToMap(dp.Attributes)), nodeID, entityKind, entityID, host, service, container), true
}

func buildHistogramMetricRow(
	metricName string,
	dp otlpHistogramDataPoint,
	resAttrs map[string]any,
	nodeID, entityKind, entityID, host, service, container string,
) (normalize.MetricRow, bool) {
	var val float64
	var ok bool
	if dp.Sum != nil {
		val = *dp.Sum
		ok = true
	} else if dp.Count != nil {
		val, ok = parseFloat(dp.Count)
	}
	if !ok || math.IsNaN(val) || math.IsInf(val, 0) {
		return normalize.MetricRow{}, false
	}
	tsNs, _ := parseNano(dp.TimeUnixNano)
	return finalizeMetricRow(metricName, tsNs/1_000_000, val, mergeAttrMaps(resAttrs, kvToMap(dp.Attributes)), nodeID, entityKind, entityID, host, service, container), true
}

func finalizeMetricRow(
	metricName string,
	tsMs int64,
	val float64,
	labels map[string]any,
	nodeID, entityKind, entityID, host, service, container string,
) normalize.MetricRow {
	canonLabels, err := config.CanonicalJSON(labels)
	if err != nil {
		canonLabels = []byte("{}")
	}
	sum := sha256.Sum256(canonLabels)
	seriesHash := hex.EncodeToString(sum[:])[:16]
	return normalize.MetricRow{
		TsMs:             tsMs,
		EntityID:         entityID,
		EntityKind:       entityKind,
		NodeID:           nodeID,
		Host:             host,
		Service:          service,
		Container:        container,
		MetricID:         metricName,
		Value:            val,
		SourceSeriesHash: seriesHash,
		LabelsJSON:       string(canonLabels),
		SchemaVersion:    normalize.SchemaVersion,
	}
}

func extractResourceIdentity(attrs map[string]any) (nodeID, host, service, container string) {
	nodeID = stringAttr(attrs, "node_id")
	if nodeID == "" {
		nodeID = stringAttr(attrs, "ar_imms.node_id")
	}
	host = stringAttr(attrs, "host.name")
	service = stringAttr(attrs, "service.name")
	container = stringAttr(attrs, "container.name")
	return nodeID, host, service, container
}

func resolveEntity(nodeID, host string) (kind string, id string) {
	if nodeID != "" {
		return "node", "node:" + nodeID
	}
	if host != "" {
		return "host", "host:" + host
	}
	return "host", ""
}

func stringAttr(attrs map[string]any, key string) string {
	v, ok := attrs[key]
	if !ok || v == nil {
		return ""
	}
	s, _ := anyToString(v)
	return strings.TrimSpace(s)
}

func kvToMap(kvs []otlpKeyValue) map[string]any {
	out := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		out[kv.Key] = anyValueToGo(kv.Value)
	}
	return out
}

func anyValueToGo(v otlpAnyValue) any {
	switch {
	case v.StringValue != nil:
		return *v.StringValue
	case v.BoolValue != nil:
		return *v.BoolValue
	case v.DoubleValue != nil:
		return *v.DoubleValue
	case v.IntValue != nil:
		return v.IntValue
	case v.BytesValue != nil:
		return *v.BytesValue
	case v.ArrayValue != nil:
		arr := make([]any, 0, len(v.ArrayValue.Values))
		for _, item := range v.ArrayValue.Values {
			arr = append(arr, anyValueToGo(item))
		}
		return arr
	case v.KvlistValue != nil:
		return kvToMap(v.KvlistValue.Values)
	default:
		return nil
	}
}

func extractLogBody(v *otlpAnyValue) string {
	if v == nil {
		return ""
	}
	if v.StringValue != nil {
		return *v.StringValue
	}
	raw := anyValueToGo(*v)
	if raw == nil {
		return ""
	}
	if s, ok := raw.(string); ok {
		return s
	}
	encoded, err := config.CanonicalJSON(raw)
	if err != nil {
		return fmt.Sprintf("%v", raw)
	}
	return string(encoded)
}

func mergeAttrMaps(base, overlay map[string]any) map[string]any {
	merged := make(map[string]any, len(base)+len(overlay))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range overlay {
		merged[k] = v
	}
	return merged
}

func extractPointValue(asDouble, asInt any) (float64, bool) {
	if asDouble != nil {
		if v, ok := parseFloat(asDouble); ok {
			return v, true
		}
	}
	if asInt != nil {
		if v, ok := parseFloat(asInt); ok {
			return v, true
		}
	}
	return 0, false
}

func parseFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	case int64:
		return float64(x), true
	case int:
		return float64(x), true
	default:
		return 0, false
	}
}

func parseNano(v any) (int64, bool) {
	switch x := v.(type) {
	case nil:
		return 0, false
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return 0, false
		}
		n, err := strconv.ParseInt(s, 10, 64)
		return n, err == nil
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	case float64:
		return int64(x), true
	case int64:
		return x, true
	default:
		return 0, false
	}
}

func anyToString(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64), true
	case int64:
		return strconv.FormatInt(x, 10), true
	case int:
		return strconv.Itoa(x), true
	case bool:
		return strconv.FormatBool(x), true
	default:
		return "", false
	}
}
