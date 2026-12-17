package main

import (
	"log/slog"
	"sync"
)

// apiWarnings logs the API server's warnings through the structured log, once
// per distinct message.
//
// client-go's default handler prints every warning through klog — unstructured,
// on stderr, beside a JSON log on stdout — for every request that draws one. A
// deprecated API version draws one on every request, so a binary that reads one
// would repeat the same line on every poll and every status write for as long as
// it ran, burying everything else. Once per process is enough to be noticed.
type apiWarnings struct {
	logger *slog.Logger

	mu   sync.Mutex
	seen map[string]struct{}
}

func newAPIWarnings(logger *slog.Logger) *apiWarnings {
	return &apiWarnings{logger: logger, seen: make(map[string]struct{})}
}

// HandleWarningHeader implements rest.WarningHandler.
//
// 299 is the only code the API server sends warnings with; client-go's own
// handlers ignore every other one, and so does this.
func (w *apiWarnings) HandleWarningHeader(code int, _ string, text string) {
	if code != 299 || text == "" {
		return
	}

	w.mu.Lock()
	_, repeated := w.seen[text]
	w.seen[text] = struct{}{}
	w.mu.Unlock()

	if !repeated {
		w.logger.Warn("the API server returned a warning; repeats are not logged", "warning", text)
	}
}
