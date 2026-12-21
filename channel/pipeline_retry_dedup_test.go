package channel

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/entity"
	"github.com/teacat/chaturbate-dvr/server"
)

// TestPipelineRetryRoundTrip verifies that the Retries counter survives a
// toDBState -> pipelineFromDBState round trip, which is what lets ResumePending
// observe how many times a failed pipeline has already been retried.
//
// Regression for the bug where failed pipelines retried forever on every
// restart with no bound — there was no retry counter persisted at all.
func TestPipelineRetryRoundTrip(t *testing.T) {
	p := &Pipeline{
		FileHash:     "abc123",
		FilePath:     "/tmp/x.mp4",
		Filename:     "alice_2025-01-01_12-00-00.mp4",
		Username:     "alice",
		CurrentStage: StageThumbnailUpload,
		Failed:       true,
		LastError:    "boom",
		Retries:      3,
		Links:        map[string]string{},
	}

	state := p.toDBState()
	if state.Retries != 3 {
		t.Fatalf("toDBState: Retries = %d, want 3", state.Retries)
	}

	restored := pipelineFromDBState(state)
	if restored.Retries != 3 {
		t.Fatalf("pipelineFromDBState: Retries = %d, want 3", restored.Retries)
	}
	if !restored.Failed || restored.LastError != "boom" {
		t.Fatalf("pipelineFromDBState: Failed=%v LastError=%q, want true/boom", restored.Failed, restored.LastError)
	}
}

// TestPipelineStateRetriesJSONField guards the JSON tag name so the Supabase
// column mapping stays stable ("retries").
func TestPipelineStateRetriesJSONField(t *testing.T) {
	s := database.PipelineState{Retries: 7}
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(b), `"retries":7`) {
		t.Fatalf("expected JSON to contain \"retries\":7, got %s", b)
	}
}

// TestPipelineQueueContainsHash exercises the dedup helper directly.
func TestPipelineQueueContainsHash(t *testing.T) {
	pq := &PipelineQueue{}
	pq.pipelines = []*Pipeline{
		{FileHash: "hash-a"},
		{FileHash: "hash-b"},
	}
	pq.mu.Lock()
	defer pq.mu.Unlock()
	if !pq.containsHash("hash-a") {
		t.Error("containsHash(hash-a) = false, want true")
	}
	if !pq.containsHash("hash-b") {
		t.Error("containsHash(hash-b) = false, want true")
	}
	if pq.containsHash("hash-c") {
		t.Error("containsHash(hash-c) = true, want false")
	}
	if pq.containsHash("") {
		t.Error("containsHash('') = true, want false (empty hash never matches)")
	}
}

// TestEnqueueFileClaimedSkipsInFlightEarlyOut is the regression test for the
// MoveToOutputDir bug: that path marks a file in-flight BEFORE the move (so
// the OutputDir watcher skips it) and then enqueues it.  The plain EnqueueFile
// saw that marker, logged "already uploading, skipping duplicate", and never
// added the pipeline — so freshly moved recordings were never uploaded until
// the next restart.
func TestEnqueueFileClaimedSkipsInFlightEarlyOut(t *testing.T) {
	oldConfig := server.Config
	defer func() { server.Config = oldConfig }()
	server.Config = &entity.Config{}

	// Hermetic by design (same pattern as TestPipelineQueueRestartableAfterStop):
	// the paths do not exist on disk, so the worker's pipeline fails fast at the
	// existence checks ("file not found") and scheduleRetry drops a vanished
	// file — no open handle, no network.  A real file here made the worker start
	// a LIVE upload that outlived the test; the still-open handle then broke
	// t.TempDir's RemoveAll cleanup ("being used by another process"), which
	// failed the pre-session gate and aborted whole node sessions at random
	// (observed live on node-2/node-4, 2026-12-15).
	dir := t.TempDir()
	path := filepath.Join(dir, "alice_2025-01-01_12-00-00.mp4")

	ch := &Channel{
		Config:   &entity.ChannelConfig{Username: "alice"},
		LogCh:    make(chan string, 20),
		UpdateCh: make(chan bool, 1),
	}
	pq := NewPipelineQueue(ch)

	// Simulate MoveToOutputDir: the caller claims the file in-flight before
	// enqueueing it.  EnqueueFileClaimed must STILL accept it.
	MarkUploadInFlight(path)
	t.Cleanup(func() { MarkUploadDone(path) })
	pq.EnqueueFileClaimed(path, "", 0)

	if got := pq.EnqueuedCount(); got != 1 {
		t.Fatalf("EnqueueFileClaimed: expected 1 accepted pipeline for a pre-marked file, got %d", got)
	}

	// The plain EnqueueFile must still treat a pre-marked file as a duplicate
	// — the early-out is bypassed only by the claimed variant, so ordinary
	// callers keep their dedup protection.
	second := filepath.Join(dir, "alice_2025-01-02_13-00-00.mp4")
	MarkUploadInFlight(second)
	pq.EnqueueFile(second)
	if got := pq.EnqueuedCount(); got != 1 {
		t.Fatalf("EnqueueFile with pre-marked file: expected 1 accepted pipeline total (dedup active), got %d", got)
	}

	// Join the workers before TempDir cleanup so nothing can race the removal.
	pq.Stop()
}

// TestPipelineQueueDedup verifies that EnqueueFile drops a duplicate when a
// pipeline for the same file is already queued or in flight.  Without this
// guard, two pipelines for one file would race on the same upload journal and
// double-add to UploadWg.
//
// Hermetic by design (same pattern as TestPipelineQueueRestartableAfterStop):
// the path does not exist on disk, so the worker's pipeline fails fast at the
// existence checks and scheduleRetry drops a vanished file — no open handle,
// no network.  A real file here made the worker start a LIVE upload that
// outlived the test; the still-open handle broke t.TempDir's RemoveAll cleanup
// ("being used by another process"), which failed the pre-session gate on the
// nodes and aborted whole sessions at random (observed live on node-2/node-4,
// 2026-12-15).
func TestPipelineQueueDedup(t *testing.T) {
	oldConfig := server.Config
	defer func() { server.Config = oldConfig }()
	server.Config = &entity.Config{}

	dir := t.TempDir()
	path := filepath.Join(dir, "alice_2025-01-01_12-00-00.mp4")

	ch := &Channel{
		Config:   &entity.ChannelConfig{Username: "alice"},
		LogCh:    make(chan string, 20),
		UpdateCh: make(chan bool, 1),
	}
	pq := NewPipelineQueue(ch)

	// Enqueue twice; the second must be dropped as a duplicate.  Use the
	// monotonic accepted-counter rather than len(pipelines), because workers
	// may already have dequeued the first pipeline for processing.
	pq.EnqueueFile(path)

	if got := pq.EnqueuedCount(); got != 1 {
		t.Fatalf("expected 1 accepted pipeline after first enqueue, got %d", got)
	}

	// Production guarantees a queued/in-flight pipeline holds the in-flight
	// marker from enqueue until its processing finishes.  The worker can fail
	// this vanished-file pipeline faster than the next statement runs, so
	// re-assert the marker before the duplicate attempt — the exact condition
	// the dedup guard exists for — instead of racing the worker's speed.
	MarkUploadInFlight(path)
	t.Cleanup(func() { MarkUploadDone(path) })
	pq.EnqueueFile(path)

	if got := pq.EnqueuedCount(); got != 1 {
		t.Fatalf("expected 1 accepted pipeline after duplicate enqueue, got %d", got)
	}

	// Join the workers before TempDir cleanup so nothing can race the removal.
	pq.Stop()
}
