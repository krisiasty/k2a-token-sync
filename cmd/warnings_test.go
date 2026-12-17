package main

import (
	"log/slog"
	"strings"
	"testing"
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
