package otlp

import (
	"context"
	"fmt"
	"io"
	"sort"
	"time"

	husky "github.com/honeycombio/husky"
	collectorLogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

// Most keys each log record map gets besides copied attributes; update when adding or removing one.
// TODO: consider map.Grow once the project updates to Go 1.28
const logFixedAttrCount = 11

// TranslateLogsRequestFromReader translates an OTLP log request into Honeycomb-friendly structure from a reader (eg HTTP body)
// RequestInfo is the parsed information from the gRPC metadata
func TranslateLogsRequestFromReader(ctx context.Context, body io.ReadCloser, ri RequestInfo) (*TranslateOTLPRequestResult, error) {
	return TranslateLogsRequestFromReaderSized(ctx, body, ri, defaultMaxRequestBodySize)
}

// TranslateLogsRequestFromReaderSized translates an OTLP/HTTP request into Honeycomb-friendly structure
// RequestInfo is the parsed information from the HTTP headers
// maxSize is the maximum size of the request body in bytes
func TranslateLogsRequestFromReaderSized(ctx context.Context, body io.ReadCloser, ri RequestInfo, maxSize int64) (*TranslateOTLPRequestResult, error) {
	if err := ri.ValidateHeaders(); err != nil {
		return nil, err
	}
	request := &collectorLogs.ExportLogsServiceRequest{}
	if err := parseOtlpRequestBody(body, ri.ContentType, ri.ContentEncoding, request, maxSize); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrFailedParseBody, err)
	}
	return TranslateLogsRequest(ctx, request, ri)
}

// TranslateLogsRequest translates an OTLP proto log request into Honeycomb-friendly structure
// RequestInfo is the parsed information from the gRPC metadata
func TranslateLogsRequest(ctx context.Context, request *collectorLogs.ExportLogsServiceRequest, ri RequestInfo) (*TranslateOTLPRequestResult, error) {
	if err := ri.ValidateHeaders(); err != nil {
		return nil, err
	}
	batches := []Batch{}
	schemaURLs := map[string]struct{}{}
	for _, resourceLog := range request.ResourceLogs {
		var events []Event
		resourceAttrs := getResourceAttributes(ctx, resourceLog.Resource)
		if resourceLog.SchemaUrl != "" {
			resourceAttrs[attrResourceSchemaURL] = resourceLog.SchemaUrl
			schemaURLs[resourceLog.SchemaUrl] = struct{}{}
		}
		dataset := getLogsDataset(ri, resourceAttrs)

		for _, scopeLog := range resourceLog.ScopeLogs {
			scopeAttrs := getScopeAttributes(ctx, scopeLog.Scope)
			if scopeLog.SchemaUrl != "" {
				scopeAttrs[attrScopeSchemaURL] = scopeLog.SchemaUrl
				schemaURLs[scopeLog.SchemaUrl] = struct{}{}
			}

			for _, log := range scopeLog.GetLogRecords() {
				attrs := make(map[string]any, logFixedAttrCount+len(resourceAttrs)+len(scopeAttrs)+len(log.Attributes))
				attrs["severity"] = getLogSeverity(log.SeverityNumber)
				attrs["severity_code"] = int(log.SeverityNumber)
				attrs["meta.signal_type"] = "log"
				attrs["flags"] = log.Flags
				if len(log.TraceId) > 0 {
					attrs["trace.trace_id"] = BytesToTraceID(log.TraceId)
					// only add meta.annotation_type if the log is associated to a trace
					attrs["meta.annotation_type"] = "span_event"
				}
				if len(log.SpanId) > 0 {
					attrs["trace.parent_id"] = BytesToSpanID(log.SpanId)
				}
				if log.SeverityText != "" {
					attrs["severity_text"] = log.SeverityText
				}
				if log.EventName != "" {
					attrs["event.name"] = log.EventName
					// Span events carry their name in name, so a trace-correlated log event does too
					if len(log.TraceId) > 0 {
						attrs["name"] = log.EventName
					}
				}
				if log.Body != nil {
					// convert the log body to attributes, includes flattening kv pairs into multiple attributes
					addAttributeToMap(ctx, attrs, "body", log.Body, 0)
					// if the body attribute is not set, add the whole body as a json string
					if _, ok := attrs["body"]; !ok {
						addAttributeToMapAsJson(attrs, "body", log.Body)
					}
				}

				// copy resource & scope attributes then log attributes
				for k, v := range resourceAttrs {
					attrs[k] = v
				}
				for k, v := range scopeAttrs {
					attrs[k] = v
				}
				if log.Attributes != nil {
					AddAttributesToMap(ctx, attrs, log.Attributes)
				}

				// get sample rate after resource and scope attributes have been added
				sampleRate := getSampleRate(attrs, "")

				// Now we need to wrap the eventAttrs in an event so we can specify the timestamp
				// which is the StartTime as a time.Time object
				// The data model says to fall back to the observed time when the
				// record carries no timestamp of its own.
				timeUnixNano := log.TimeUnixNano
				if timeUnixNano == 0 {
					timeUnixNano = log.ObservedTimeUnixNano
				}
				timestamp := time.Unix(0, int64(timeUnixNano)).UTC()
				events = append(events, Event{
					Attributes: attrs,
					Timestamp:  timestamp,
					SampleRate: sampleRate,
				})
			}
		}
		batches = append(batches, Batch{
			Dataset: dataset,
			Events:  events,
		})
	}
	if len(schemaURLs) > 0 {
		urls := make([]string, 0, len(schemaURLs))
		for u := range schemaURLs {
			urls = append(urls, u)
		}
		sort.Strings(urls)
		husky.AddTelemetryAttribute(ctx, "app.schema_urls", urls)
	}
	return &TranslateOTLPRequestResult{
		RequestSize: proto.Size(request),
		Batches:     batches,
	}, nil
}

func getLogSeverity(severity logs.SeverityNumber) string {
	switch severity {
	case logs.SeverityNumber_SEVERITY_NUMBER_TRACE, logs.SeverityNumber_SEVERITY_NUMBER_TRACE2, logs.SeverityNumber_SEVERITY_NUMBER_TRACE3, logs.SeverityNumber_SEVERITY_NUMBER_TRACE4:
		return "trace"
	case logs.SeverityNumber_SEVERITY_NUMBER_DEBUG, logs.SeverityNumber_SEVERITY_NUMBER_DEBUG2, logs.SeverityNumber_SEVERITY_NUMBER_DEBUG3, logs.SeverityNumber_SEVERITY_NUMBER_DEBUG4:
		return "debug"
	case logs.SeverityNumber_SEVERITY_NUMBER_INFO, logs.SeverityNumber_SEVERITY_NUMBER_INFO2, logs.SeverityNumber_SEVERITY_NUMBER_INFO3, logs.SeverityNumber_SEVERITY_NUMBER_INFO4:
		return "info"
	case logs.SeverityNumber_SEVERITY_NUMBER_WARN, logs.SeverityNumber_SEVERITY_NUMBER_WARN2, logs.SeverityNumber_SEVERITY_NUMBER_WARN3, logs.SeverityNumber_SEVERITY_NUMBER_WARN4:
		return "warn"
	case logs.SeverityNumber_SEVERITY_NUMBER_ERROR, logs.SeverityNumber_SEVERITY_NUMBER_ERROR2, logs.SeverityNumber_SEVERITY_NUMBER_ERROR3, logs.SeverityNumber_SEVERITY_NUMBER_ERROR4:
		return "error"
	case logs.SeverityNumber_SEVERITY_NUMBER_FATAL, logs.SeverityNumber_SEVERITY_NUMBER_FATAL2, logs.SeverityNumber_SEVERITY_NUMBER_FATAL3, logs.SeverityNumber_SEVERITY_NUMBER_FATAL4:
		return "fatal"
	case logs.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED:
		fallthrough
	default:
		return "unspecified"
	}
}
