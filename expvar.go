package getparty

import (
	"context"
	"expvar"
	"fmt"
	"iter"
	"maps"
	"slices"
	"sync"
)

type expMapVal struct {
	quoted string
}

func (s expMapVal) String() string {
	return s.quoted
}

func newExMapVal(val string) expMapVal {
	return expMapVal{
		quoted: fmt.Sprintf("%q", val),
	}
}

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
	expvar.NewString("url").Set(session.URL)
	expvar.NewString("dir").Set(session.dir)
	expvar.NewString("outputname").Set(session.OutputName)
	expvar.NewString("contenttype").Set(session.ContentType)
	expvar.NewInt("contentlength").Set(session.ContentLength)
	headers := expvar.NewMap("headers")
	for k, v := range session.Headers {
		headers.Set(k, newExMapVal(v))
	}
	var mut sync.RWMutex
	pm := maps.Collect(exparts(session.Parts))
	write := func(id uint, written int64) {
		mut.Lock()
		defer mut.Unlock()
		if p, ok := pm[id]; ok {
			p.Written = written
		}
	}
	expvar.Publish("parts", expvar.Func(func() any {
		mut.RLock()
		defer mut.RUnlock()
		return slices.Collect(maps.Values(pm))
	}))
	blen := min(session.activePartsCount(), 12)
	ch := make(chan expVarUpd, blen)
	for range max(blen/3, 1) {
		go expServe(ctx, ch, write)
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
