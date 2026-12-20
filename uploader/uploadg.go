package uploader

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// uploadgAPIBase is a var so tests can point it at a fake server.
//
// Uploadg (uploadg.com) is the fleet's primary MASTER-ARCHIVE host: their
// WJunction thread and account settings state free accounts get 999 TB of
// storage with no file expiry and no deletion policy — verified live
// 2026-12-15: upload via POST /api/v1/uploads (Bearer token) returned a
// Drive entry with our sha256, and /api/v1/file-entries/{id}/shareable-link
// created a public link with "expires_at": null (never expires).
//
// Master hosts are ARCHIVE-only: their links are journaled but never shown
// on the site (they are file-host download pages, not players). See
// MastersUpload in masters.go.
//
// Auth: Authorization: Bearer <token> where the token is the
// "id|secret" string from uploadg.com/account-settings (env UPLOADG_TOKEN).
// The API spec requires honoring 429 + Retry-After; the shared
// isUploadRateLimited classifier already does.
var uploadgAPIBase = "https://uploadg.com/api/v1"

// UploadgUploader uploads master-archive copies to uploadg.com.
//
// One uploader may hold SEVERAL accounts' tokens ("id|secret", comma separated
// in UPLOADG_TOKEN / UPLOADG_TOKENS). The daily API download quota and the
// pending-upload buffer are per account, so uploads round-robin across tokens
// and a credential rejected (401/403) rotates to the next one instead of
// failing the upload outright.
type UploadgUploader struct {
	mu     sync.Mutex
	tokens []string
	idx    int
	token  string // active token (kept in sync with tokens[idx] for the call sites)
	client *http.Client
}

// rotateUploadToken advances the round-robin cursor and RETURNS the token the
// caller must use for its whole upload. The token is pinned by the caller (not
// read from u.token mid-flight): two concurrent uploads on one uploader used to
// race — one rotated the token while the other was between its upload and its
// shareable-link call, so the link was requested from the wrong account.
func (u *UploadgUploader) rotateUploadToken() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.tokens) == 0 {
		return ""
	}
	if len(u.tokens) > 1 {
		u.idx = (u.idx + 1) % len(u.tokens)
	}
	u.token = u.tokens[u.idx]
	return u.token
}

// nextToken returns the account token after prev (wrapping). ok is false when
// there is only one configured account.
func (u *UploadgUploader) nextToken(prev string) (string, bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.tokens) < 2 {
		return "", false
	}
	idx := u.idx
	for i, t := range u.tokens {
		if t == prev {
			idx = i
			break
		}
	}
	u.idx = (idx + 1) % len(u.tokens)
	u.token = u.tokens[u.idx]
	return u.token, true
}

// tokenCount reports how many accounts the uploader holds.
func (u *UploadgUploader) tokenCount() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.tokens)
}

// NewUploadgUploader creates a new Uploadg uploader instance.
func NewUploadgUploader(token string) *UploadgUploader {
	tokens := parseUploadgTokenList(token)
	if len(tokens) == 0 {
		tokens = UploadgTokens()
	}
	active := ""
	if len(tokens) > 0 {
		active = tokens[0]
	}
	return &UploadgUploader{
		tokens: tokens,
		token:  active,
		client: &http.Client{
			Timeout: 120 * time.Minute,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
				DisableCompression:  true,
				DialContext:         (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

// Upload uploads a file to Uploadg and returns the public share URL.
func (u *UploadgUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Uploadg and reports progress.
//
// Two-step flow (verified live):
//  1. POST /uploads (multipart "file") → FileEntry with the server-computed
//     sha256 — compared against the local file so a truncated transfer never
//     becomes a trusted master.
//  2. POST /file-entries/{id}/shareable-link → public link with
//     expires_at=null. Return https://uploadg.com/drive/s/<hash>.
func (u *UploadgUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	return u.uploadWithWait(filePath, progress, hostSemAcquireTimeout)
}

// archiveUploadgWait is how long a master move into the permanent archive waits
// for one of Uploadg's two fleet-wide upload slots. The processor promotes the
// only master copy of a recording here; skipping it (the 2-minute default) left
// the recording with no master at all, so waiting is always the better trade.
const archiveUploadgWait = 15 * time.Minute

// UploadForArchive uploads a file to Uploadg that MUST land: it waits up to
// archiveUploadgWait for an upload slot instead of reporting the host busy.
func (u *UploadgUploader) UploadForArchive(filePath string, progress ProgressFunc) (string, error) {
	return u.uploadWithWait(filePath, progress, archiveUploadgWait)
}

func (u *UploadgUploader) uploadWithWait(filePath string, progress ProgressFunc, wait time.Duration) (string, error) {
	// Spread consecutive uploads across the configured accounts (separate
	// pending-upload buffers, separate upload concurrency) and PIN the token
	// for this upload — every request of one attempt must use the same account.
	tok := u.rotateUploadToken()
	if tok == "" {
		return "", fmt.Errorf("Uploadg token not configured")
	}

	release, ok := acquireHostSemWithin("Uploadg", wait)
	if !ok {
		return "", fmt.Errorf("uploadg: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	// Enough attempts to walk every account when credentials are rejected.
	attempts := 3
	if n := u.tokenCount(); n > attempts {
		attempts = n
	}
	var lastErr error
	rejected := 1 // the starting token counts as tried
	for attempt := 1; attempt <= attempts; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}
		link, err := u.uploadOnce(filePath, tok, progress)
		if err == nil {
			return link, nil
		}
		lastErr = fmt.Errorf("upload file: %w", err)
		if isUploadRateLimited(err) {
			time.Sleep(uploadBackoff(attempt, err))
			continue
		}
		if isUploadAuthError(err) {
			if rejected >= u.tokenCount() {
				return "", fmt.Errorf("uploadg: %w (all %d configured accounts rejected the credential)", lastErr, rejected)
			}
			next, ok := u.nextToken(tok)
			if !ok {
				return "", lastErr
			}
			rejected++
			tok = next
			continue
		}
	}
	return "", lastErr
}

func (u *UploadgUploader) authedJSON(method, path, body, token string) (*http.Response, error) {
	req, err := http.NewRequest(method, uploadgAPIBase+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return u.client.Do(req)
}

func (u *UploadgUploader) uploadOnce(filePath, token string, progress ProgressFunc) (string, error) {
	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("stat file: %w", err)
	}
	if fi.Size() > uploadgDirectLimit {
		return u.uploadTUS(filePath, fi.Size(), token, progress)
	}

	// Step 1: upload (small files only — see uploadgDirectLimit).
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		nil, "file", filePath, "Uploadg", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", uploadgAPIBase+"/uploads", body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", contentType)
	req.ContentLength = contentLen

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		return "", fmt.Errorf("uploadg: rate limited (HTTP 429)")
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return "", fmt.Errorf("uploadg: credentials rejected (HTTP %d)", resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("upload failed with status %d: %s", resp.StatusCode, string(b))
	}

	var up struct {
		FileEntry struct {
			ID       int64  `json:"id"`
			Checksum string `json:"checksum"`
		} `json:"fileEntry"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&up); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}
	if up.FileEntry.ID == 0 {
		return "", fmt.Errorf("upload response missing file entry id")
	}

	// Integrity gate: the server hashed what it received. A mismatch means
	// the transfer truncated — retrying is correct, trusting it is not.
	if local := fileSHA256(filePath); local != "" && up.FileEntry.Checksum != "" &&
		!strings.EqualFold(local, up.FileEntry.Checksum) {
		return "", fmt.Errorf("uploadg: checksum mismatch (local %s vs server %s)", local[:16], up.FileEntry.Checksum[:16])
	}

	return u.finishUpload(up.FileEntry.ID, token)
}

// finishUpload creates the public shareable link for an uploaded file entry
// (the direct and TUS paths share this step).
func (u *UploadgUploader) finishUpload(entryID int64, token string) (string, error) {
	// Step 2: public shareable link (expires_at=null on free accounts).
	lr, err := u.authedJSON("POST", fmt.Sprintf("/file-entries/%d/shareable-link", entryID), "{}", token)
	if err != nil {
		return "", fmt.Errorf("create shareable link: %w", err)
	}
	defer lr.Body.Close()
	if lr.StatusCode == http.StatusUnauthorized || lr.StatusCode == http.StatusForbidden {
		// Same classifier as the upload POST so the caller rotates accounts.
		return "", fmt.Errorf("uploadg: credentials rejected (HTTP %d) on shareable link", lr.StatusCode)
	}
	if lr.StatusCode != http.StatusOK && lr.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(lr.Body, 8192))
		return "", fmt.Errorf("shareable link failed with status %d: %s", lr.StatusCode, string(b))
	}
	var sl struct {
		Link struct {
			Hash      string  `json:"hash"`
			ExpiresAt *string `json:"expires_at"`
		} `json:"link"`
	}
	if err := json.NewDecoder(lr.Body).Decode(&sl); err != nil {
		return "", fmt.Errorf("decode shareable link: %w", err)
	}
	if sl.Link.Hash == "" {
		return "", fmt.Errorf("shareable link response missing hash")
	}
	if sl.Link.ExpiresAt != nil && *sl.Link.ExpiresAt != "" {
		// The whole point of this host is permanence — surface any policy
		// change loudly instead of silently archiving to expiring links.
		return "", fmt.Errorf("uploadg: shareable link unexpectedly expires at %s (policy change?)", *sl.Link.ExpiresAt)
	}
	return "https://uploadg.com/drive/s/" + sl.Link.Hash, nil
}

// parseUploadgTokenList splits a comma-separated token list (also tolerates a
// single token or an empty string).
func parseUploadgTokenList(raw string) []string {
	var out []string
	for _, t := range strings.Split(raw, ",") {
		if t = strings.TrimSpace(t); t != "" {
			out = append(out, t)
		}
	}
	return out
}
