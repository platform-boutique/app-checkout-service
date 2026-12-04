package obs

import (
	"fmt"
	stdlog "log"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
)

// Lines that libraries and the runtime would print as plain text go through the process logger instead, so that stdout
// and stderr stay one JSON object per line (OB-7): the OpenTelemetry SDK's error handler and internal logger (an
// unreachable collector), Go's standard log package (net/http among others) and an uncaught panic.

// libraryRepeatWindow is how often the same kind of OpenTelemetry error is written while it goes on.
const libraryRepeatWindow = time.Minute

// maxRepeatKeys bounds what a RepeatLimiter remembers; further kinds share one slot.
const maxRepeatKeys = 64

// RepeatLimiter lets one line of a kind through per window and counts the ones it holds back. A nil limiter lets
// everything through.
type RepeatLimiter struct {
	window time.Duration
	now    func() time.Time // time.Now (monotonic); tests inject a clock

	mu   sync.Mutex
	seen map[string]*repeat
}

type repeat struct {
	last time.Time
	held int
}

// NewRepeatLimiter returns a limiter with one line per kind and window.
func NewRepeatLimiter(window time.Duration) *RepeatLimiter {
	return &RepeatLimiter{window: window, now: time.Now, seen: map[string]*repeat{}}
}

// Allow says whether a line of this kind is to be written now, and how many of its kind were held back since the last
// one that was.
func (r *RepeatLimiter) Allow(kind string) (held int, ok bool) {
	if r == nil {
		return 0, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.seen[kind]
	if e == nil && len(r.seen) >= maxRepeatKeys {
		kind = ""
		e = r.seen[kind]
	}
	now := r.now()
	if e == nil {
		r.seen[kind] = &repeat{last: now}
		return 0, true
	}
	if now.Sub(e.last) < r.window {
		e.held++
		return 0, false
	}
	held, e.held, e.last = e.held, 0, now
	return held, true
}

// CaptureLibraryLogs points the process-wide library loggers at log. Start calls it.
func CaptureLibraryLogs(log *logrus.Logger) {
	l := &libraryLog{log: log, limit: NewRepeatLimiter(libraryRepeatWindow)}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(l.otelError))
	otel.SetLogger(logr.New(otelSink{l: l}))
	stdlog.SetFlags(0) // the JSON line has its own timestamp
	stdlog.SetPrefix("")
	stdlog.SetOutput(stdWriter{log})
}

type libraryLog struct {
	log   *logrus.Logger
	limit *RepeatLimiter
}

func (l *libraryLog) write(kind, message string, fields logrus.Fields, err error) {
	held, ok := l.limit.Allow(kind)
	if !ok {
		return
	}
	e := l.log.WithFields(fields)
	if held > 0 {
		e = e.WithField("suppressed", held)
	}
	if err != nil {
		e = e.WithError(err)
	}
	e.Warn(message)
}

// otelError is the SDK's error handler. Errors of one kind (the text before the first colon, "traces export") are
// written once per window: while the collector is away every export attempt fails.
func (l *libraryLog) otelError(err error) {
	if err == nil {
		return
	}
	kind, _, _ := strings.Cut(err.Error(), ":")
	l.write("error "+kind, "opentelemetry error", nil, err)
}

// otelSink is the SDK's internal logger: its errors and warnings (level 1, e.g. "dropped log records"), nothing chattier.
type otelSink struct {
	l      *libraryLog
	values []any
}

func (otelSink) Init(logr.RuntimeInfo)  {}
func (otelSink) Enabled(level int) bool { return level <= 1 }

func (s otelSink) Info(_ int, msg string, kv ...any) {
	s.l.write("warn "+msg, "opentelemetry: "+msg, s.fields(kv), nil)
}

func (s otelSink) Error(err error, msg string, kv ...any) {
	s.l.write("error "+msg, "opentelemetry: "+msg, s.fields(kv), err)
}

func (s otelSink) WithValues(kv ...any) logr.LogSink {
	s.values = append(append([]any(nil), s.values...), kv...)
	return s
}

func (s otelSink) WithName(string) logr.LogSink { return s }

func (s otelSink) fields(kv []any) logrus.Fields {
	all := append(append([]any(nil), s.values...), kv...)
	f := logrus.Fields{}
	for i := 0; i+1 < len(all); i += 2 {
		f[fmt.Sprint(all[i])] = fmt.Sprint(all[i+1])
	}
	return f
}

// stdWriter receives Go's standard log: one call per entry, which may span lines (a stack trace); the JSON encoder
// keeps it inside one object.
type stdWriter struct{ log *logrus.Logger }

func (w stdWriter) Write(p []byte) (int, error) {
	msg := strings.TrimRight(string(p), "\n")
	e := w.log.WithField("source", "stdlib")
	if strings.Contains(msg, "panic") {
		e.Error(msg)
	} else {
		e.Warn(msg)
	}
	return len(p), nil
}

// logPanic writes an uncaught panic as one JSON error line with the stack of the panicking goroutine.
func logPanic(log *logrus.Logger, r any) {
	log.WithError(fmt.Errorf("%v", r)).WithField("stack", string(debug.Stack())).Error("panic")
}

// LogPanic is deferred first in a goroutine: its uncaught panic is logged as one JSON line with the stack, then the
// process ends with the exit code of a panic. The runtime's multi-line dump is not printed.
func LogPanic(log *logrus.Logger) {
	if r := recover(); r != nil {
		logPanic(log, r)
		exit(panicExitCode)
	}
}
