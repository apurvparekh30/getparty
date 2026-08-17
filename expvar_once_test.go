package getparty

import (
	"context"
	"encoding/json"
	"expvar"
	"testing"
)

func publishSession(t *testing.T, url string, parts ...*Part) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := &Session{
		URL:           url,
		OutputName:    "out.bin",
		ContentType:   "application/octet-stream",
		ContentLength: 300,
		Parts:         parts,
	}
	_ = expPublish(ctx, s)
}

func varJSON(t *testing.T, name string) string {
	t.Helper()
	v := expvar.Get(name)
	if v == nil {
		t.Fatalf("expvar %q not registered", name)
	}
	return v.String()
}

// Repeated in-process publication must not panic. The upstream code registered
// fresh expvar names on every call and panicked on the second with
// "Reuse of exported var name".
func TestExpPublish_RepeatedNoPanic(t *testing.T) {
	for i := 0; i < 5; i++ {
		publishSession(t, "https://host/a", &Part{Id: 1, Start: 0, Stop: 99})
	}
}

// The single set of vars reflects the most recently published download.
func TestExpPublish_ReflectsLatest(t *testing.T) {
	publishSession(t, "https://host/first", &Part{Id: 1, Start: 0, Stop: 99})
	publishSession(t, "https://host/second", &Part{Id: 1, Start: 0, Stop: 99})

	if got := varJSON(t, "url"); got != `"https://host/second"` {
		t.Fatalf("url = %s, want the latest download", got)
	}
}

// A part update is reflected in the served parts JSON.
func TestExpPublish_PartsUpdate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := &downloadProgress{
		URL:   "https://host/a",
		parts: map[uint]*ExpPart{1: {Id: 1, Start: 0, Stop: 99}},
	}
	progressState.Store(d)
	registerExpvars()
	_ = ctx

	d.update(1, 55)

	var parts []ExpPart
	if err := json.Unmarshal([]byte(varJSON(t, "parts")), &parts); err != nil {
		t.Fatalf("bad parts JSON: %v", err)
	}
	if len(parts) != 1 || parts[0].Written != 55 {
		t.Fatalf("parts = %+v, want Written=55", parts)
	}
}
