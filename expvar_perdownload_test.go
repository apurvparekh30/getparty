package getparty

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func newTestSession(url string, parts ...*Part) *Session {
	return &Session{
		URL:           url,
		OutputName:    "out.bin",
		ContentType:   "application/octet-stream",
		ContentLength: 300,
		Parts:         parts,
	}
}

func decodeVars(t *testing.T, h http.Handler) map[string]any {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	var got map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v; body=%s", err, rr.Body.String())
	}
	return got
}

// A per-download exporter can be created any number of times in the same
// process without panicking (the old global-expvar registration panicked on the
// second call with "Reuse of exported var name").
func TestProgressExporter_RepeatedCreationNoPanic(t *testing.T) {
	for i := 0; i < 5; i++ {
		e := newProgressExporter(newTestSession("https://host/a", &Part{Id: 1, Start: 0, Stop: 99}))
		_ = decodeVars(t, e)
	}
}

// Two exporters serve independent state; updating one does not affect the other.
func TestProgressExporter_ConcurrentIsolation(t *testing.T) {
	a := newProgressExporter(newTestSession("https://host/a", &Part{Id: 1, Start: 0, Stop: 99}))
	b := newProgressExporter(newTestSession("https://host/b", &Part{Id: 1, Start: 0, Stop: 99}))

	a.update(1, 42)
	b.update(1, 7)

	ga := decodeVars(t, a)
	gb := decodeVars(t, b)

	if ga["url"] != "https://host/a" || gb["url"] != "https://host/b" {
		t.Fatalf("url mixed up: a=%v b=%v", ga["url"], gb["url"])
	}
	if w := written(t, ga); w != 42 {
		t.Fatalf("exporter a written = %d, want 42", w)
	}
	if w := written(t, gb); w != 7 {
		t.Fatalf("exporter b written = %d, want 7", w)
	}
}

// The update path reflects the latest written count in the JSON.
func TestProgressExporter_UpdateReflected(t *testing.T) {
	e := newProgressExporter(newTestSession("https://host/a", &Part{Id: 1, Start: 0, Stop: 99}))
	if w := written(t, decodeVars(t, e)); w != 0 {
		t.Fatalf("initial written = %d, want 0", w)
	}
	e.update(1, 55)
	if w := written(t, decodeVars(t, e)); w != 55 {
		t.Fatalf("after update written = %d, want 55", w)
	}
}

func written(t *testing.T, vars map[string]any) int64 {
	t.Helper()
	parts, ok := vars["parts"].([]any)
	if !ok || len(parts) == 0 {
		t.Fatalf("no parts in vars: %v", vars)
	}
	p := parts[0].(map[string]any)
	return int64(p["Written"].(float64))
}
