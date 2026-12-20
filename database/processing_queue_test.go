package database

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPermanentProcessingError(t *testing.T) {
	permanent := []string{
		"recording row missing for x.mp4",
		"no successful master-archive link in the journal",
		"uploadg file entry not found for \"x.mp4\"",
	}
	for _, m := range permanent {
		if !permanentProcessingError(m) {
			t.Errorf("expected permanent: %q", m)
		}
	}
	transient := []string{
		"download master: context canceled",
		"all master downloads failed: Uploadg: HTTP 502",
		"all playback hosts failed for x.mp4",
	}
	for _, m := range transient {
		if permanentProcessingError(m) {
			t.Errorf("expected transient: %q", m)
		}
	}
}

func TestMultiNodeQueueGuards(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.RequestURI())
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/processing_queue"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"j1","filename":"a.mp4","attempts":5,"error":"HTTP 502","updated_at":"2020-01-01T00:00:00Z"}]`))
		case r.Method == http.MethodPatch && strings.Contains(r.URL.RawQuery, "status=eq.failed"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"j1"}]`))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test-key")

	// Empty nodeID must be a safe no-op (never wipe sibling nodes' live jobs).
	if err := c.RequeueProcessingJobs(""); err != nil {
		t.Fatalf("empty RequeueProcessingJobs: %v", err)
	}
	if len(seen) != 0 {
		t.Fatalf("empty RequeueProcessingJobs must not send HTTP request, got %v", seen)
	}

	if err := c.RequeueProcessingJobs("node-6a"); err != nil {
		t.Fatalf("RequeueProcessingJobs: %v", err)
	}
	if len(seen) != 1 || !strings.Contains(seen[0], "status=eq.processing") || !strings.Contains(seen[0], "claimed_by=eq.node-6a") {
		t.Fatalf("RequeueProcessingJobs must scope to claimed_by=eq.node-6a, got %v", seen)
	}

	if err := c.ReleaseProcessingJob("j2", "node-6b", 1); err != nil {
		t.Fatalf("ReleaseProcessingJob: %v", err)
	}
	last := seen[len(seen)-1]
	if !strings.Contains(last, "id=eq.j2") || !strings.Contains(last, "status=eq.processing") || !strings.Contains(last, "claimed_by=eq.node-6b") {
		t.Fatalf("ReleaseProcessingJob must guard status+claimed_by, got %s", last)
	}

	n, err := c.RequeueExhaustedProcessingJobs(5, time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("RequeueExhaustedProcessingJobs = (%d, %v), want (1, nil)", n, err)
	}
	last = seen[len(seen)-1]
	if !strings.Contains(last, "id=eq.j1") || !strings.Contains(last, "status=eq.failed") || !strings.Contains(last, "attempts=gte.5") {
		t.Fatalf("RequeueExhaustedProcessingJobs PATCH must guard status=eq.failed&attempts=gte.5, got %s", last)
	}
}

func TestHasActiveJobForHash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.RawQuery, "file_hash=eq.dup123") {
			_, _ = w.Write([]byte(`[{"id":"other-row"}]`))
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test-key")
	if !c.hasActiveJobForHash("dup123", "my-row") {
		t.Fatal("expected duplicate active hash to be detected")
	}
	if c.hasActiveJobForHash("dup123", "other-row") {
		t.Fatal("same row id must not block itself")
	}
	if c.hasActiveJobForHash("unique", "my-row") {
		t.Fatal("unique hash must not be blocked")
	}
}

func TestGetMasterJournalLinksByHash(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.RawQuery, "file_hash=eq.abc999") {
			t.Errorf("unexpected query: %s", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"host":"GoFileMaster","link":"https://store.gofile.io/download/web/1/a.mp4","created_at":"2026-12-20T04:29:09Z"},
			{"host":"MewPocket","link":"https://mew-pocket.de5.net/files/a.mp4","created_at":"2026-12-20T04:20:00Z"},
			{"host":"VOE.sx","link":"https://voe.sx/ignore-playback","created_at":"2026-12-20T04:30:00Z"}
		]`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, "test-key")
	links, err := c.GetMasterJournalLinksByHash("abc999")
	if err != nil {
		t.Fatalf("GetMasterJournalLinksByHash: %v", err)
	}
	if links["GoFileMaster"] == "" || links["MewPocket"] == "" {
		t.Fatalf("missing master links: %v", links)
	}
	if _, leaked := links["VOE.sx"]; leaked {
		t.Fatalf("playback host must not be returned as master link: %v", links)
	}
}
