package getparty

import (
	"context"
	"encoding/json"
	"iter"
	"maps"
	"net/http"
	"sync"
)

// ExpPart is the per-part progress projected onto the progress endpoint.
type ExpPart struct {
	Id      uint
	Start   int64
	Stop    int64
	Written int64
}

type expVarUpd struct {
	id      uint
	written int64
}

// progressExporter holds the progress state for a single download and serves it
// as JSON. It is created per invocation rather than registered into the
// process-global expvar registry, so the downloader can be invoked more than
// once in the same process (for example a caller's retry loop) and multiple
// downloads can be exposed concurrently on distinct ports without colliding.
type progressExporter struct {
	URL           string
	Dir           string
	OutputName    string
	ContentType   string
	ContentLength int64
	Headers       map[string]string

	mu    sync.RWMutex
	parts map[uint]*ExpPart
}

func newProgressExporter(session *Session) *progressExporter {
	return &progressExporter{
		URL:           session.URL,
		Dir:           session.dir,
		OutputName:    session.OutputName,
		ContentType:   session.ContentType,
		ContentLength: session.ContentLength,
		Headers:       session.Headers,
		parts:         maps.Collect(exparts(session.Parts)),
	}
}

// update records the latest written count for a part.
func (e *progressExporter) update(id uint, written int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if p, ok := e.parts[id]; ok {
		p.Written = written
	}
}

// snapshot returns a race-free copy of the current part progress.
func (e *progressExporter) snapshot() []ExpPart {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]ExpPart, 0, len(e.parts))
	for _, p := range e.parts {
		out = append(out, *p)
	}
	return out
}

// ServeHTTP renders the current progress as JSON.
func (e *progressExporter) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	payload := struct {
		URL           string            `json:"url"`
		Dir           string            `json:"dir"`
		OutputName    string            `json:"outputname"`
		ContentType   string            `json:"contenttype"`
		ContentLength int64             `json:"contentlength"`
		Headers       map[string]string `json:"headers"`
		Parts         []ExpPart         `json:"parts"`
	}{
		URL:           e.URL,
		Dir:           e.Dir,
		OutputName:    e.OutputName,
		ContentType:   e.ContentType,
		ContentLength: e.ContentLength,
		Headers:       e.Headers,
		Parts:         e.snapshot(),
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(payload)
}

// serve starts the workers that drain part updates into the exporter and returns
// the channel that parts publish to.
func (e *progressExporter) serve(ctx context.Context, activeParts int) chan expVarUpd {
	blen := min(activeParts, 12)
	ch := make(chan expVarUpd, blen)
	for range max(blen/3, 1) {
		go expServe(ctx, ch, e.update)
	}
	return ch
}

func expServe(ctx context.Context, upd <-chan expVarUpd, write func(uint, int64)) {
	for {
		select {
		case v := <-upd:
			write(v.id, v.written)
		case <-ctx.Done():
			return
		}
	}
}

func exparts(parts []*Part) iter.Seq2[uint, *ExpPart] {
	return func(yield func(uint, *ExpPart) bool) {
		for _, p := range parts {
			x := &ExpPart{
				Id:    p.Id,
				Start: p.Start,
				Stop:  p.Stop,
			}
			if !yield(p.Id, x) {
				return
			}
		}
	}
}
