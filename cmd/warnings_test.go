package main

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// A deprecated version draws the same warning on every request. Logged each
// time, it would repeat on every poll for the life of the process.
func TestAPIWarningsAreLoggedOncePerMessage(t *testing.T) {
	t.Parallel()

	var buf strings.Builder
	w := newAPIWarnings(slog.New(slog.NewJSONHandler(&buf, nil)))

	for range 3 {
		w.HandleWarningHeader(299, "", "example.io/v1alpha1 Widget is deprecated")
	}
	w.HandleWarningHeader(299, "", "a different warning")
	w.HandleWarningHeader(199, "", "not a warning the API server sends")
	w.HandleWarningHeader(299, "", "")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("logged %d lines, want 2 (one per distinct warning):\n%s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "Widget is deprecated") || !strings.Contains(lines[1], "a different warning") {
		t.Errorf("unexpected log lines:\n%s", buf.String())
	}
}

// Quiet is not forever. A warning that keeps arriving is logged again once the
// interval has passed, so the log does not suggest it stopped; and one that
// went away and came back is reported when it does.
func TestAPIWarningsAreLoggedAgainAfterTheInterval(t *testing.T) {
	t.Parallel()

	var buf strings.Builder
	w := newAPIWarnings(slog.New(slog.NewJSONHandler(&buf, nil)))
	now := time.Now()
	w.now = func() time.Time { return now }

	w.HandleWarningHeader(299, "", "deprecated")
	now = now.Add(warningRepeatInterval - time.Second)
	w.HandleWarningHeader(299, "", "deprecated")
	now = now.Add(time.Second)
	w.HandleWarningHeader(299, "", "deprecated")

	if got := strings.Count(buf.String(), "\n"); got != 2 {
		t.Errorf("logged %d lines, want 2: once at first, once when the interval was up:\n%s", got, buf.String())
	}
}

// Warnings may name the object they are about, and the handler serves every
// cluster the daemon talks to, so how many distinct ones arrive is unbounded.
// What is remembered of them must not be.
func TestAPIWarningsRememberABoundedNumber(t *testing.T) {
	t.Parallel()

	w := newAPIWarnings(slog.New(slog.DiscardHandler))
	for i := range 3 * maxRememberedWarnings {
		w.HandleWarningHeader(299, "", fmt.Sprintf("warning about object %d", i))
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.lastLogged) > maxRememberedWarnings {
		t.Errorf("remembering %d warnings, want at most %d", len(w.lastLogged), maxRememberedWarnings)
	}
}
