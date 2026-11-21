package main

import (
	"fmt"
	"strings"
	"sync"
)

const (
	tuiEventLimit = 200
	tuiLogLimit   = 100
)

// eventFeed drains the app's event channel into a bounded ring. The TUI reads
// snapshots on its tick, so no goroutine ever writes to the terminal and a
// slow redraw can never stall the download path.
type eventFeed struct {
	mu     sync.RWMutex
	events []Event
	limit  int
	done   chan struct{}
	once   sync.Once
}

func startEventFeed(app *FileShareApp, limit int) *eventFeed {
	if limit <= 0 {
		limit = tuiEventLimit
	}
	f := &eventFeed{
		events: make([]Event, 0, limit),
		limit:  limit,
		done:   make(chan struct{}),
	}
	go func() {
		for {
			select {
			case e, ok := <-app.Events():
				if !ok {
					return
				}
				f.add(e)
			case <-f.done:
				return
			}
		}
	}()
	return f
}

func (f *eventFeed) add(e Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, e)
	if len(f.events) > f.limit {
		f.events = append([]Event(nil), f.events[len(f.events)-f.limit:]...)
	}
}

// Snapshot returns events oldest-first, capped at n.
func (f *eventFeed) Snapshot(n int) []Event {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if n <= 0 || n > len(f.events) {
		n = len(f.events)
	}
	start := len(f.events) - n
	return append([]Event(nil), f.events[start:]...)
}

func (f *eventFeed) Stop() { f.once.Do(func() { close(f.done) }) }

// tuiLogger captures diagnostics in memory. *log.Logger writes to stderr,
// which would corrupt the alternate screen.
type tuiLogger struct {
	mu    sync.RWMutex
	lines []string
	limit int
}

func newTUILogger(limit int) *tuiLogger {
	if limit <= 0 {
		limit = tuiLogLimit
	}
	return &tuiLogger{lines: make([]string, 0, limit), limit: limit}
}

func (l *tuiLogger) Printf(format string, args ...any) {
	line := strings.TrimRight(fmt.Sprintf(format, args...), "\r\n")
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
	if len(l.lines) > l.limit {
		l.lines = append([]string(nil), l.lines[len(l.lines)-l.limit:]...)
	}
}

// Snapshot returns log lines oldest-first, capped at n.
func (l *tuiLogger) Snapshot(n int) []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if n <= 0 || n > len(l.lines) {
		n = len(l.lines)
	}
	start := len(l.lines) - n
	return append([]string(nil), l.lines[start:]...)
}
