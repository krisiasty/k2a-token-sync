package main

import (
	"log/slog"
	"sync"
	"time"
)

// warningRepeatInterval is how long a warning, once logged, is kept quiet.
//
// Long enough that a warning drawn by every request is one line an hour rather
// than one per poll and status write; short enough that a warning which keeps
// arriving is not mistaken, from the log alone, for one that has stopped, and
// that a warning which stopped and came back is reported again.
const warningRepeatInterval = time.Hour

// maxRememberedWarnings caps how many distinct warnings are remembered at once.
//
// The handler is process-wide, so it sees the warnings of every cluster the
// daemon talks to, and a warning may name the object or field it is about.
// Without a cap those would accumulate for as long as the process ran. Past the
// cap, warnings whose quiet period is over are forgotten first; should every
// one still be inside it, all are, which costs at worst one early repeat of each.
const maxRememberedWarnings = 256

// apiWarnings logs the API server's warnings through the structured log, once
// per distinct message per warningRepeatInterval.
//
// client-go's default handler prints every warning through klog — unstructured,
// on stderr, beside a JSON log on stdout — for every request that draws one. A
// deprecated API version draws one on every request, so a binary that reads one
// would repeat the same line on every poll and every status write for as long as
// it ran, burying everything else.
type apiWarnings struct {
	logger *slog.Logger
	now    func() time.Time

	mu         sync.Mutex
	lastLogged map[string]time.Time
}

func newAPIWarnings(logger *slog.Logger) *apiWarnings {
	return &apiWarnings{logger: logger, now: time.Now, lastLogged: make(map[string]time.Time)}
}

// HandleWarningHeader implements rest.WarningHandler.
//
// 299 is the only code the API server sends warnings with; client-go's own
// handlers ignore every other one, and so does this.
func (w *apiWarnings) HandleWarningHeader(code int, _ string, text string) {
	if code != 299 || text == "" {
		return
	}

	now := w.now()
	w.mu.Lock()
	last, seen := w.lastLogged[text]
	due := !seen || now.Sub(last) >= warningRepeatInterval
	if due {
		if !seen && len(w.lastLogged) >= maxRememberedWarnings {
			w.forget(now)
		}
		w.lastLogged[text] = now
	}
	w.mu.Unlock()

	if due {
		w.logger.Warn("the API server returned a warning; repeats within the hour are not logged", "warning", text)
	}
}

// forget makes room for another warning: first by dropping those whose quiet
// period is over, which would be logged on their next arrival anyway, and only
// if that frees nothing, by dropping them all. Called with mu held.
func (w *apiWarnings) forget(now time.Time) {
	for text, last := range w.lastLogged {
		if now.Sub(last) >= warningRepeatInterval {
			delete(w.lastLogged, text)
		}
	}
	if len(w.lastLogged) >= maxRememberedWarnings {
		clear(w.lastLogged)
	}
}
