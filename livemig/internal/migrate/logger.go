package migrate

import (
	"fmt"
	"sync"
	"time"
)

// Phase identifies each migration step, so a failed migration's log shows
// exactly where it stopped.
type Phase string

const (
	PhaseEstimate       Phase = "estimate"
	PhaseReserve        Phase = "reserve-target"
	PhasePreCopy        Phase = "pre-copy"
	PhaseStopAndCopy    Phase = "stop-and-copy"
	PhaseFileSync       Phase = "file-sync"
	PhaseCPUState       Phase = "cpu-state"
	PhaseNetworkReroute Phase = "network-reroute"
	PhaseResume         Phase = "resume-target"
	PhaseCommit         Phase = "commit"
	PhaseSourceRelease  Phase = "source-release"
	PhaseAborted        Phase = "aborted"
)

// Level for log events.
type Level string

const (
	LevelInfo Level = "info"
	LevelWarn Level = "warn"
	LevelErr  Level = "error"
)

// Event is one structured log line of one migration attempt.
type Event struct {
	Time   time.Time      `json:"time"`
	Level  Level          `json:"level"`
	Phase  Phase          `json:"phase"`
	Msg    string         `json:"msg"`
	Fields map[string]any `json:"fields,omitempty"`
}

// Logger collects migration events both in memory (for the web replay
// timeline) and, optionally, in a text log directory (for post-mortems).
type Logger struct {
	mu     sync.Mutex
	events []Event
	// sink, if set, also receives a formatted line (file writer etc.).
	sink func(line string)
}

// NewLogger creates an event logger.
func NewLogger() *Logger { return &Logger{} }

// SetSink attaches an external writer for durable logs.
func (l *Logger) SetSink(fn func(line string)) {
	l.mu.Lock()
	l.sink = fn
	l.mu.Unlock()
}

func (l *Logger) log(level Level, phase Phase, msg string, fields map[string]any) {
	ev := Event{Time: time.Now(), Level: level, Phase: phase, Msg: msg, Fields: fields}
	l.mu.Lock()
	l.events = append(l.events, ev)
	sink := l.sink
	l.mu.Unlock()
	if sink != nil {
		sink(fmt.Sprintf("%s [%s] %s: %s %v",
			ev.Time.Format("15:04:05.000"), level, phase, msg, fields))
	}
}

// Info logs an informational event.
func (l *Logger) Info(phase Phase, msg string, fields map[string]any) {
	l.log(LevelInfo, phase, msg, fields)
}

// Warn logs a warning.
func (l *Logger) Warn(phase Phase, msg string, fields map[string]any) {
	l.log(LevelWarn, phase, msg, fields)
}

// Error logs an error.
func (l *Logger) Error(phase Phase, msg string, fields map[string]any) {
	l.log(LevelErr, phase, msg, fields)
}

// Events returns a copy of all events for replay/export.
func (l *Logger) Events() []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Event, len(l.events))
	copy(out, l.events)
	return out
}
