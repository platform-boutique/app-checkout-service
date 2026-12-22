package obs

import (
	"context"
	"encoding/json"
	"errors"
	stdlog "log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

// fakeCollector is an OTLP/gRPC collector that counts what arrives.
type fakeCollector struct {
	mu                     sync.Mutex
	spans, metrics, record int
}

type traceSvc struct {
	coltrace.UnimplementedTraceServiceServer
	c *fakeCollector
}

func (s traceSvc) Export(_ context.Context, r *coltrace.ExportTraceServiceRequest) (*coltrace.ExportTraceServiceResponse, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	for _, rs := range r.ResourceSpans {
		for _, ss := range rs.ScopeSpans {
			s.c.spans += len(ss.Spans)
		}
	}
	return &coltrace.ExportTraceServiceResponse{}, nil
}

type metricsSvc struct {
	colmetrics.UnimplementedMetricsServiceServer
	c *fakeCollector
}

func (s metricsSvc) Export(_ context.Context, r *colmetrics.ExportMetricsServiceRequest) (*colmetrics.ExportMetricsServiceResponse, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	s.c.metrics += len(r.ResourceMetrics)
	return &colmetrics.ExportMetricsServiceResponse{}, nil
}

type logsSvc struct {
	collogs.UnimplementedLogsServiceServer
	c *fakeCollector
}

func (s logsSvc) Export(_ context.Context, r *collogs.ExportLogsServiceRequest) (*collogs.ExportLogsServiceResponse, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	for _, rl := range r.ResourceLogs {
		for _, sl := range rl.ScopeLogs {
			s.c.record += len(sl.LogRecords)
		}
	}
	return &collogs.ExportLogsServiceResponse{}, nil
}

func startCollector(t *testing.T) (*fakeCollector, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &fakeCollector{}
	srv := grpc.NewServer()
	coltrace.RegisterTraceServiceServer(srv, traceSvc{c: c})
	colmetrics.RegisterMetricsServiceServer(srv, metricsSvc{c: c})
	collogs.RegisterLogsServiceServer(srv, logsSvc{c: c})
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return c, "http://" + ln.Addr().String()
}

// OB-7: OTEL_LOGS_EXPORTER=none stops the log push and nothing else; unset it is pushed as before.
func TestLogPushSwitch(t *testing.T) {
	for _, tc := range []struct {
		value    string
		wantLogs bool
	}{{"", true}, {"otlp", true}, {"none", false}, {" NONE ", false}, {"console", true}} {
		c, endpoint := startCollector(t)
		sink := &syncBuf{}
		reg := newReg()
		l := logrus.New()
		x := Start(context.Background(), Options{
			Service: "svc", Loggers: []*logrus.Logger{l}, Registerer: reg, Gatherer: reg, NoMetricsServer: true, Out: sink,
			ShutdownTimeout: 30 * time.Second,
			Getenv:          env(map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": endpoint, "OTEL_LOGS_EXPORTER": tc.value}),
		})
		_, span := otel.Tracer("t").Start(context.Background(), "work")
		span.End()
		l.Info("a line of the service")
		x.Shutdown() // flushes

		c.mu.Lock()
		spans, metrics, records := c.spans, c.metrics, c.record
		c.mu.Unlock()
		if spans != 1 || metrics == 0 {
			t.Errorf("OTEL_LOGS_EXPORTER=%q: %d spans, %d metric batches; traces and metrics must be pushed", tc.value, spans, metrics)
		}
		if (records > 0) != tc.wantLogs {
			t.Errorf("OTEL_LOGS_EXPORTER=%q: %d log records pushed, want push=%v", tc.value, records, tc.wantLogs)
		}
		out := sink.String()
		if !strings.Contains(out, "a line of the service") {
			t.Errorf("OTEL_LOGS_EXPORTER=%q: the line is not on stdout", tc.value)
		}
		if strings.Contains(out, "logs on stdout only") == tc.wantLogs {
			t.Errorf("OTEL_LOGS_EXPORTER=%q: start-up line about the log push: %s", tc.value, out)
		}
		if strings.Contains(out, "is not supported") != (tc.value == "console") {
			t.Errorf("OTEL_LOGS_EXPORTER=%q: warning: %s", tc.value, out)
		}
	}
}

func jsonLines(t *testing.T, out string) []map[string]any {
	t.Helper()
	var all []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("not a JSON line: %q", line)
		}
		all = append(all, m)
	}
	return all
}

// With the collector gone the SDK's export errors are JSON lines of the service, not plain text on stderr.
func TestUnreachableCollectorErrorsAreJSON(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens there now
	sink := &syncBuf{}
	reg := newReg()
	x := Start(context.Background(), Options{
		Service: "svc", Loggers: []*logrus.Logger{logrus.New()}, Registerer: reg, Gatherer: reg, NoMetricsServer: true, Out: sink,
		ShutdownTimeout: time.Second,
		Getenv:          env(map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://" + addr, "OTEL_LOGS_EXPORTER": "none"}),
	})
	defer x.Shutdown()
	for range 5 {
		otel.Handle(errors.New("traces export: exporter export timeout: rpc error: code = Unavailable"))
	}
	otel.Handle(errors.New("failed to upload metrics: context deadline exceeded"))
	stdlog.Printf("http: panic serving %s: boom\ngoroutine 1 [running]:", "10.0.0.1:5")
	stdlog.Println("something from a library")

	var errs, std []map[string]any
	for _, m := range jsonLines(t, sink.String()) {
		switch {
		case m["message"] == "opentelemetry error":
			errs = append(errs, m)
		case m["source"] == "stdlib":
			std = append(std, m)
		}
	}
	if len(errs) != 2 || errs[0]["severity"] != "warning" || !strings.HasPrefix(errs[0]["error"].(string), "traces export") {
		t.Errorf("want one line per kind of error: %v", errs)
	}
	if len(std) != 2 || std[0]["severity"] != "error" || std[1]["severity"] != "warning" {
		t.Fatalf("standard log: %v", std)
	}
	if !strings.Contains(std[0]["message"].(string), "\ngoroutine 1") {
		t.Errorf("a multi-line entry must stay one object: %v", std[0])
	}
}

func TestRepeatLimiter(t *testing.T) {
	now := time.Unix(1000, 0)
	r := NewRepeatLimiter(time.Minute)
	r.now = func() time.Time { return now }
	allow := func(kind string, wantOK bool, wantHeld int) {
		t.Helper()
		if held, ok := r.Allow(kind); ok != wantOK || held != wantHeld {
			t.Errorf("Allow(%q) = %d, %v; want %d, %v", kind, held, ok, wantHeld, wantOK)
		}
	}
	allow("a", true, 0)
	allow("a", false, 0)
	allow("a", false, 0)
	allow("b", true, 0)
	now = now.Add(time.Minute)
	allow("a", true, 2)
	allow("a", false, 0)
	for i := range 2 * maxRepeatKeys {
		r.Allow(strings.Repeat("k", i+1))
	}
	if len(r.seen) > maxRepeatKeys+1 {
		t.Errorf("remembers %d kinds", len(r.seen))
	}
	var none *RepeatLimiter
	if _, ok := none.Allow("x"); !ok {
		t.Error("a nil limiter lets everything through")
	}
}
