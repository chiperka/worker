package apiclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type progressHub struct {
	mu       sync.Mutex
	batches  [][]ProgressUpdate
	singles  []ProgressUpdate
	noBatch  bool
	release  chan struct{} // when set, batch requests wait for it
	requests int
}

func (h *progressHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/jobs/42/progress/batch":
		if h.noBatch {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if h.release != nil {
			<-h.release
		}
		var body struct {
			Steps []ProgressUpdate `json:"steps"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		h.mu.Lock()
		h.batches = append(h.batches, body.Steps)
		h.requests++
		h.mu.Unlock()
	case "/api/jobs/42/progress":
		var u ProgressUpdate
		json.NewDecoder(r.Body).Decode(&u)
		h.mu.Lock()
		h.singles = append(h.singles, u)
		h.requests++
		h.mu.Unlock()
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Write([]byte(`{"status":"ok"}`))
}

func TestProgressReporterSendsEverythingInOrder(t *testing.T) {
	h := &progressHub{}
	srv := httptest.NewServer(h)
	defer srv.Close()

	r := New(srv.URL, "", nil).NewProgressReporter(context.Background(), "42", "", "w1")
	for _, s := range []string{"a", "b", "c"} {
		r.Report(s, "running", 0, "")
		r.Report(s, "completed", 10, "")
	}
	r.Close(5 * time.Second)

	var got []string
	for _, b := range h.batches {
		for _, u := range b {
			got = append(got, u.Step+":"+u.Status)
		}
	}
	want := []string{"a:running", "a:completed", "b:running", "b:completed", "c:running", "c:completed"}
	if len(got) != len(want) {
		t.Fatalf("want %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("want %v, got %v", want, got)
		}
	}
}

func TestProgressReporterDoesNotBlockAndBatchesWhileTheHubIsSlow(t *testing.T) {
	h := &progressHub{release: make(chan struct{})}
	srv := httptest.NewServer(h)
	defer srv.Close()

	r := New(srv.URL, "", nil).NewProgressReporter(context.Background(), "42", "", "w1")
	start := time.Now()
	for i := 0; i < 20; i++ {
		r.Report("step", "running", 0, "")
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("Report must not wait for the hub")
	}
	close(h.release)
	r.Close(5 * time.Second)

	n := 0
	for _, b := range h.batches {
		n += len(b)
	}
	if n != 20 {
		t.Fatalf("want 20 updates delivered, got %d", n)
	}
	if h.requests > 3 {
		t.Fatalf("updates queued behind a slow request must go together, got %d requests", h.requests)
	}
}

func TestProgressReporterFallsBackForAnOlderHub(t *testing.T) {
	h := &progressHub{noBatch: true}
	srv := httptest.NewServer(h)
	defer srv.Close()

	r := New(srv.URL, "", nil).NewProgressReporter(context.Background(), "42", "", "w1")
	r.Report("a", "running", 0, "")
	r.Report("a", "failed", 5, "boom")
	r.Close(5 * time.Second)

	if len(h.singles) != 2 || h.singles[1].Status != "failed" || h.singles[1].Error != "boom" {
		t.Fatalf("want both updates sent one by one, got %+v", h.singles)
	}
}

func TestProgressReporterCloseIsBounded(t *testing.T) {
	h := &progressHub{release: make(chan struct{})}
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer close(h.release)

	r := New(srv.URL, "", nil).NewProgressReporter(context.Background(), "42", "", "w1")
	r.Report("a", "running", 0, "")
	start := time.Now()
	r.Close(200 * time.Millisecond)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Close must give up after its timeout, took %s", d)
	}
}
