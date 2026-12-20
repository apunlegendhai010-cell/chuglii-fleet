package database

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"
)

// Processing queue — the hand-off between recording nodes and the dedicated
// processing node (node-6).
//
// Recording nodes stop after archiving a finished recording to the master
// hosts (Uploadg) and enqueue a row here. The processing
// node claims rows, downloads the master copy, ffmpeg-processes it, uploads
// it to every playback host and saves the recording links/metadata.
//
// Table: public.processing_queue (migration 022).

// ProcessingJob is one row of the processing queue.
type ProcessingJob struct {
	ID        string  `json:"id,omitempty"`
	Filename  string  `json:"filename"`
	Username  string  `json:"username,omitempty"`
	FileHash  string  `json:"file_hash,omitempty"`
	Filesize  int64   `json:"filesize,omitempty"`
	Duration  float64 `json:"duration,omitempty"`
	Status    string  `json:"status,omitempty"`
	Attempts  int     `json:"attempts,omitempty"`
	Error     string  `json:"error,omitempty"`
	ClaimedBy string  `json:"claimed_by,omitempty"`
	ClaimedAt string  `json:"claimed_at,omitempty"`
	CreatedAt string  `json:"created_at,omitempty"`
	UpdatedAt string  `json:"updated_at,omitempty"`
}

// processingStaleClaim is how long a claimed-but-unfinished job may sit before
// another claim may take it over. Sessions hand over cleanly and requeue all
// processing rows at boot, so this is only a safety net for an overlapping
// claim.
const processingStaleClaim = 30 * time.Minute

// EnqueueProcessingJob inserts a recording into the processing queue.
// Idempotent: an existing row for the same filename is left untouched
// (ignore-duplicates) so a pipeline retry never re-queues an already-done job.
func (c *Client) EnqueueProcessingJob(job *ProcessingJob) error {
	body := map[string]interface{}{
		"filename":  job.Filename,
		"username":  job.Username,
		"file_hash": job.FileHash,
		"filesize":  job.Filesize,
		"duration":  job.Duration,
		"status":    "pending",
	}
	resp, err := c.requestPrefer("POST", "/processing_queue?on_conflict=filename", body,
		"resolution=ignore-duplicates,return=minimal")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("enqueue processing job %s: HTTP %d: %s", job.Filename, resp.StatusCode, string(b))
	}
	return nil
}

// ClaimNextProcessingJob atomically claims the oldest pending job for nodeID.
// Returns (nil, nil) when the queue has nothing claimable.
//
// First re-queues jobs whose claim went stale (processor session died) and
// failed jobs that still have retry budget after a short backoff.
// newestFirst flips the pick order to created_at.desc. The processor uses it
// while a master-host outage is armed: the recordings that just landed are the
// ones whose archive is on a healthy host, and the older backlog cannot be
// processed until that host recovers anyway — FIFO would park the queue behind
// hundreds of unprocessable rows.
// hasActiveJobForHash reports whether another processing_queue row with the
// same file_hash is currently in status='processing', preventing two matrix
// shards from duplicating work on duplicate-enqueued rows.
func (c *Client) hasActiveJobForHash(fileHash, excludeID string) bool {
	fileHash = strings.TrimSpace(fileHash)
	if fileHash == "" {
		return false
	}
	var rows []struct {
		ID string `json:"id"`
	}
	q := fmt.Sprintf("/processing_queue?select=id&status=eq.processing&file_hash=eq.%s&limit=2", url.QueryEscape(fileHash))
	if err := c.get(q, &rows); err != nil {
		return false // fail open so a transient GET glitch never stalls claiming
	}
	for _, r := range rows {
		if r.ID != "" && r.ID != excludeID {
			return true
		}
	}
	return false
}

func (c *Client) ClaimNextProcessingJob(nodeID string, maxAttempts int, retryBackoff time.Duration, newestFirst bool) (*ProcessingJob, error) {
	now := time.Now().UTC()

	// Stale claims → pending.
	staleCutoff := now.Add(-processingStaleClaim).Format(time.RFC3339)
	c.patchSilently(fmt.Sprintf("/processing_queue?status=eq.processing&claimed_at=lt.%s", url.QueryEscape(staleCutoff)),
		map[string]interface{}{"status": "pending", "claimed_by": "", "updated_at": now.Format(time.RFC3339)})

	// Failed jobs with retry budget → pending after the backoff.
	if maxAttempts > 0 {
		retryCutoff := now.Add(-retryBackoff).Format(time.RFC3339)
		c.patchSilently(fmt.Sprintf("/processing_queue?status=eq.failed&attempts=lt.%d&updated_at=lt.%s", maxAttempts, url.QueryEscape(retryCutoff)),
			map[string]interface{}{"status": "pending", "updated_at": now.Format(time.RFC3339)})
	}

	order := "created_at.asc"
	if newestFirst {
		order = "created_at.desc"
	}
	for attempt := 0; attempt < 5; attempt++ {
		var jobs []ProcessingJob
		if err := c.get("/processing_queue?status=eq.pending&order="+order+"&limit=5", &jobs); err != nil {
			return nil, fmt.Errorf("claim processing job: %w", err)
		}
		if len(jobs) == 0 {
			return nil, nil
		}
		var job *ProcessingJob
		for i := range jobs {
			if c.hasActiveJobForHash(jobs[i].FileHash, jobs[i].ID) {
				continue
			}
			job = &jobs[i]
			break
		}
		if job == nil {
			return nil, nil
		}
		rawNow := time.Now().UTC().Format(time.RFC3339Nano)
		resp, err := c.requestPrefer("PATCH",
			fmt.Sprintf("/processing_queue?id=eq.%s&status=eq.pending", url.QueryEscape(job.ID)),
			map[string]interface{}{
				"status":     "processing",
				"claimed_by": nodeID,
				"claimed_at": rawNow,
				"attempts":   job.Attempts + 1,
				"updated_at": rawNow,
			},
			"return=representation")
		if err != nil {
			return nil, fmt.Errorf("claim processing job: %w", err)
		}
		var claimed []ProcessingJob
		decErr := json.NewDecoder(resp.Body).Decode(&claimed)
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			continue
		}
		if decErr == nil && len(claimed) > 0 {
			return &claimed[0], nil
		}
		// Another processor claimed it between our select and patch — try the next.
	}
	return nil, nil
}

// RequeueProcessingJobs moves rows stuck in status='processing' belonging to
// THIS nodeID back to 'pending'. Safe for multi-node / matrix deployments:
// scoping to claimed_by prevents a restarting shard from stealing active jobs
// from sibling nodes. If nodeID is empty, it does nothing and relies on the
// stale-claim expiry inside ClaimNextProcessingJob.
func (c *Client) RequeueProcessingJobs(nodeID string) error {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return nil
	}
	return c.patch(fmt.Sprintf("/processing_queue?status=eq.processing&claimed_by=eq.%s", url.QueryEscape(nodeID)), map[string]interface{}{
		"status":     "pending",
		"claimed_by": "",
		"updated_at": time.Now().UTC().Format(time.RFC3339Nano),
	})
}

// ReleaseProcessingJob returns a claimed job to the queue without counting the
// attempt as a failure (used when the session ends mid-job or a quota outage
// hits). Guarded on status='processing' and claimed_by=nodeID so a late release
// can never overwrite another node's claim.
func (c *Client) ReleaseProcessingJob(id, nodeID string, prevAttempts int) error {
	q := fmt.Sprintf("/processing_queue?id=eq.%s&status=eq.processing", url.QueryEscape(id))
	if nodeID = strings.TrimSpace(nodeID); nodeID != "" {
		q += "&claimed_by=eq." + url.QueryEscape(nodeID)
	}
	return c.patch(q,
		map[string]interface{}{
			"status":     "pending",
			"claimed_by": "",
			"attempts":   prevAttempts,
			"updated_at": time.Now().UTC().Format(time.RFC3339Nano),
		})
}

// permanentProcessingError lists failure reasons that will never succeed on a
// retry (missing data), so the auto-recovery sweeper leaves them failed.
func permanentProcessingError(msg string) bool {
	m := strings.ToLower(msg)
	for _, needle := range []string{
		"recording row missing",
		"no successful master-archive link",
		"no machine-downloadable master link",
		"file entry not found",
		"not machine-downloadable",
		"requires recaptcha",
		"unrecoverable",
	} {
		if strings.Contains(m, needle) {
			return true
		}
	}
	return false
}

// RequeueExhaustedProcessingJobs re-opens jobs that exhausted their retry
// budget after a longer cool-down, unless the failure is permanent (missing
// row / missing master link). Recording/network failures get another fresh
// run of attempts so a transient outage never leaves recordings stuck failed.
func (c *Client) RequeueExhaustedProcessingJobs(maxAttempts int, olderThan time.Duration) (int, error) {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	var jobs []ProcessingJob
	path := fmt.Sprintf("/processing_queue?status=eq.failed&attempts=gte.%d&select=id,filename,attempts,error,updated_at&order=updated_at.asc&limit=100", maxAttempts)
	if err := c.get(path, &jobs); err != nil {
		return 0, err
	}
	cutoff := time.Now().UTC().Add(-olderThan)
	requeued := 0
	for _, j := range jobs {
		if permanentProcessingError(j.Error) {
			continue
		}
		if t, err := time.Parse(time.RFC3339, j.UpdatedAt); err == nil && t.After(cutoff) {
			continue
		}
		// Guard against multi-node races: only transition rows still in
		// status='failed' with attempts>=maxAttempts so a sibling node that
		// already re-opened and claimed the job is never reset.
		q := fmt.Sprintf("/processing_queue?id=eq.%s&status=eq.failed&attempts=gte.%d", url.QueryEscape(j.ID), maxAttempts)
		resp, err := c.requestPrefer("PATCH", q,
			map[string]interface{}{
				"status":     "pending",
				"attempts":   0,
				"error":      "",
				"claimed_by": "",
				"updated_at": time.Now().UTC().Format(time.RFC3339Nano),
			},
			"return=representation")
		if err != nil {
			continue
		}
		var updated []ProcessingJob
		decErr := json.NewDecoder(resp.Body).Decode(&updated)
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 400 || decErr != nil || len(updated) == 0 {
			continue
		}
		requeued++
	}
	return requeued, nil
}

// GetProcessingQueueStats returns counts per queue status for heartbeat /
// backlog monitoring. Uses exact count headers per status: a plain select is
// capped at PostgREST's 1000-row default, which made done=1000 permanently.
func (c *Client) GetProcessingQueueStats() (pending, processing, failed, done int, err error) {
	if pending, err = c.countRows("/processing_queue?status=eq.pending"); err != nil {
		return
	}
	if processing, err = c.countRows("/processing_queue?status=eq.processing"); err != nil {
		return
	}
	if failed, err = c.countRows("/processing_queue?status=eq.failed"); err != nil {
		return
	}
	done, err = c.countRows("/processing_queue?status=eq.done")
	return
}

// CompleteProcessingJob marks a job done.
func (c *Client) CompleteProcessingJob(id string) error {
	return c.patch(fmt.Sprintf("/processing_queue?id=eq.%s", url.QueryEscape(id)),
		map[string]interface{}{
			"status":     "done",
			"error":      "",
			"updated_at": time.Now().UTC().Format(time.RFC3339Nano),
		})
}

// FailProcessingJob records a failed attempt. attempts was already incremented
// at claim time; the caller decides the retry policy (attempts >= max → dead).
func (c *Client) FailProcessingJob(id, errMsg string) error {
	body := map[string]interface{}{
		"status":     "failed",
		"error":      errMsg,
		"updated_at": time.Now().UTC().Format(time.RFC3339Nano),
	}
	if permanentProcessingError(errMsg) {
		// Terminal: don't burn 4 more retries (10 min apart each) and don't
		// let ClaimNextProcessingJob pick it again. Re-open manually after
		// fixing the master link.
		body["attempts"] = 999
	}
	return c.patch(fmt.Sprintf("/processing_queue?id=eq.%s", url.QueryEscape(id)), body)
}

// patchSilently runs a best-effort PATCH whose failure must not break the
// caller (housekeeping updates).
func (c *Client) patchSilently(path string, body interface{}) {
	resp, err := c.requestWithRetry("PATCH", path, body)
	if err != nil {
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

// GetMasterJournalLinks returns the successful master-archive links for a
// recording filename, newest first per host. Legacy host names (Origrid /
// Hxfile / FreeDL) are included so older rows keep their master-only status;
// only the active download hosts in processnode/download.go are fetched.
func (c *Client) GetMasterJournalLinks(filename string) (map[string]string, error) {
	type entry struct {
		Host      string `json:"host"`
		Link      string `json:"link"`
		CreatedAt string `json:"created_at"`
	}
	var rows []entry
	path := fmt.Sprintf("/upload_journal?select=host,link,created_at&filename=eq.%s&status=eq.success&order=created_at.desc&limit=30",
		url.QueryEscape(filename))
	if err := c.get(path, &rows); err != nil {
		return nil, fmt.Errorf("master journal links: %w", err)
	}
	out := map[string]string{}
	for _, r := range rows {
		if r.Link == "" {
			continue
		}
		switch r.Host {
		// Hxfile/FreeDL/Origrid: retired 2026-12-16; kept for historical rows.
		// PeeStream/StreamOrigin (cold copies, 2026-12-17) were demoted the same
		// day (machine-downloadable policy) and stay playback-classified.
		case "Uploadg", "GoFileMaster", "MewPocket", "Origrid", "Hxfile", "FreeDL":
			if _, exists := out[r.Host]; !exists {
				out[r.Host] = r.Link
			}
		}
	}
	return out, nil
}

// GetMasterJournalLinksByHash returns the successful master-archive links for
// a recording's file_hash, newest first per host. Used as a fallback when a
// recording was renamed (e.g. "foo (1).mp4") after the journal row was written
// under the original filename.
func (c *Client) GetMasterJournalLinksByHash(fileHash string) (map[string]string, error) {
	fileHash = strings.TrimSpace(fileHash)
	if fileHash == "" {
		return map[string]string{}, nil
	}
	type entry struct {
		Host      string `json:"host"`
		Link      string `json:"link"`
		CreatedAt string `json:"created_at"`
	}
	var rows []entry
	path := fmt.Sprintf("/upload_journal?select=host,link,created_at&file_hash=eq.%s&status=eq.success&order=created_at.desc&limit=30",
		url.QueryEscape(fileHash))
	if err := c.get(path, &rows); err != nil {
		return nil, fmt.Errorf("master journal links by hash: %w", err)
	}
	out := map[string]string{}
	for _, r := range rows {
		if r.Link == "" {
			continue
		}
		switch r.Host {
		case "Uploadg", "GoFileMaster", "MewPocket", "Origrid", "Hxfile", "FreeDL":
			if _, exists := out[r.Host]; !exists {
				out[r.Host] = r.Link
			}
		}
	}
	return out, nil
}

// ReadableMasterFilenames returns recording filenames whose master archive sits
// on a host OTHER than the one currently quota-blocked (MewPocket or
// GoFileMaster), newest first, filtered to jobs that are actually pending in
// processing_queue so completed/failed rows never crowd out readable work.
func (c *Client) ReadableMasterFilenames(limit int) ([]string, error) {
	if limit <= 0 {
		limit = 200
	}
	type row struct {
		Filename string `json:"filename"`
	}
	var rows []row
	path := fmt.Sprintf("/upload_journal?select=filename&host=in.(MewPocket,GoFileMaster)&status=eq.success&order=created_at.desc&limit=%d", limit*4)
	if err := c.get(path, &rows); err != nil {
		return nil, fmt.Errorf("readable master filenames: %w", err)
	}
	seen := make(map[string]bool, len(rows))
	candidates := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.Filename == "" || seen[r.Filename] {
			continue
		}
		seen[r.Filename] = true
		candidates = append(candidates, r.Filename)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	// Cross-filter against pending queue rows so done/failed/processing
	// recordings do not starve older pending readable masters.
	pending := make(map[string]bool, len(candidates))
	const batch = 50
	for start := 0; start < len(candidates); start += batch {
		end := start + batch
		if end > len(candidates) {
			end = len(candidates)
		}
		var jobs []row
		qpath := "/processing_queue?select=filename&status=eq.pending&filename=in.(" + joinEscaped(candidates[start:end]) + ")"
		if err := c.get(qpath, &jobs); err != nil {
			return nil, fmt.Errorf("readable pending filter: %w", err)
		}
		for _, j := range jobs {
			if j.Filename != "" {
				pending[j.Filename] = true
			}
		}
	}
	out := make([]string, 0, len(pending))
	for _, name := range candidates {
		if pending[name] {
			out = append(out, name)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

// ClaimProcessingJobByName claims one pending job by filename. Returns (nil, nil)
// when that recording is not queued (already processed, or never queued).
func (c *Client) ClaimProcessingJobByName(nodeID, filename string) (*ProcessingJob, error) {
	var jobs []ProcessingJob
	path := fmt.Sprintf("/processing_queue?filename=eq.%s&status=eq.pending&order=created_at.desc&limit=1",
		url.QueryEscape(filename))
	if err := c.get(path, &jobs); err != nil {
		return nil, fmt.Errorf("claim processing job by name: %w", err)
	}
	if len(jobs) == 0 {
		return nil, nil
	}
	job := jobs[0]
	if c.hasActiveJobForHash(job.FileHash, job.ID) {
		return nil, nil
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	resp, err := c.requestPrefer("PATCH",
		fmt.Sprintf("/processing_queue?id=eq.%s&status=eq.pending", url.QueryEscape(job.ID)),
		map[string]interface{}{
			"status":     "processing",
			"claimed_by": nodeID,
			"claimed_at": now,
			"attempts":   job.Attempts + 1,
			"updated_at": now,
		},
		"return=representation")
	if err != nil {
		return nil, fmt.Errorf("claim processing job by name: %w", err)
	}
	var claimed []ProcessingJob
	decErr := json.NewDecoder(resp.Body).Decode(&claimed)
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode >= 400 || decErr != nil || len(claimed) == 0 {
		return nil, nil
	}
	return &claimed[0], nil
}
