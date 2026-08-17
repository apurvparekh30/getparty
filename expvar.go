package getparty

import (
	"context"
	"expvar"
	"iter"
	"maps"
	"sync"
	"sync/atomic"
)

// ExpPart is the per-part progress projected onto the /debug/vars endpoint.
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

// downloadProgress holds the live progress for a single download.
type downloadProgress struct {
	URL           string
	Dir           string
	OutputName    string
	ContentType   string
	ContentLength int64
	Headers       map[string]string

	mu    sync.RWMutex
	parts map[uint]*ExpPart
}

func (d *downloadProgress) update(id uint, written int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if p, ok := d.parts[id]; ok {
		p.Written = written
	}
}

func (d *downloadProgress) partsSnapshot() []ExpPart {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]ExpPart, 0, len(d.parts))
	for _, p := range d.parts {
		out = append(out, *p)
	}
	return out
}

// The progress variables live in the process-global expvar registry, so they can
// only be registered once per process. Registration is therefore guarded by
// registerOnce, and every variable is an expvar.Func that reads the current
// download from progressState. Each invocation swaps in its own downloadProgress
// via progressState.Store, so the downloader can be invoked multiple times in the
// same process (for example a caller's retry loop) without panicking on
// "Reuse of exported var name".
var (
	registerOnce  sync.Once
	progressState atomic.Pointer[downloadProgress]
)

func registerExpvars() {
	registerOnce.Do(func() {
		expvar.Publish("url", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.URL
			}
			return ""
		}))
		expvar.Publish("dir", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.Dir
			}
			return ""
		}))
		expvar.Publish("outputname", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.OutputName
			}
			return ""
		}))
		expvar.Publish("contenttype", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.ContentType
			}
			return ""
		}))
		expvar.Publish("contentlength", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.ContentLength
			}
			return int64(0)
		}))
		expvar.Publish("headers", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.Headers
			}
			return map[string]string{}
		}))
		expvar.Publish("parts", expvar.Func(func() any {
			if d := progressState.Load(); d != nil {
				return d.partsSnapshot()
			}
			return []ExpPart{}
		}))
	})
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

func expPublish(ctx context.Context, session *Session) chan expVarUpd {
	d := &downloadProgress{
		URL:           session.URL,
		Dir:           session.dir,
		OutputName:    session.OutputName,
		ContentType:   session.ContentType,
		ContentLength: session.ContentLength,
		Headers:       session.Headers,
		parts:         maps.Collect(exparts(session.Parts)),
	}
	progressState.Store(d)
	registerExpvars()

	blen := min(session.activePartsCount(), 12)
	ch := make(chan expVarUpd, blen)
	for range max(blen/3, 1) {
		go expServe(ctx, ch, d.update)
	}
	return ch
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
