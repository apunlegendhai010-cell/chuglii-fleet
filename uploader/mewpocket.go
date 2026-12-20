package uploader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/server"
)

// MewPocket — the self-hosted file host (mew-pocket.de5.net) used as the second
// master-archive tier.
//
// It speaks the Catbox protocol: one multipart POST to /user/api.php with
// reqtype=fileupload + userhash, answered with the bare file URL as plain text.
// That is the whole integration — verified live 2026-12-18:
//
//	POST /user/api.php  (multipart: reqtype, userhash, fileToUpload)
//	→ 200 text/plain  https://mew-pocket.de5.net/files/<shortname>
//
// The returned link is stable, served with `Accept-Ranges: bytes` (206 on a
// Range request) and has no expiry, which is exactly what the processing node
// needs to pull the master back.
//
// WHY IT EXISTS: Uploadg enforces a DAILY API download limit
// (429 pat_download_limit_exceeded). Once that quota is spent the processing
// node cannot read any master and nothing reaches the site (2026-12-18: 17 h
// with zero new playback links). A second copy on a host with no download quota
// keeps the fan-out alive while Uploadg's window is closed.
const (
	mewPocketUploadPath  = "/user/api.php"
	mewPocketLargeInit   = "/api/hf/uploads"
	mewPocketMaxFieldLen = 64 * 1024

	// mewPocketPartConcurrency caps parallel presigned PUTs per master. The
	// hub's own browser client uses 4-8; 6 keeps a 2 GiB master moving without
	// starving the recording nodes' other uploads.
	mewPocketPartConcurrency = 6
	// mewPocketDefaultSmallCeiling is the Discord-transport limit the hub
	// reports in /api/config (maxFileSize). Used only when the probe fails.
	mewPocketDefaultSmallCeiling = 20 << 20
)

type MewPocketUploader struct {
	base     string
	userHash string
	token    string
	client   *http.Client

	ceilingMu sync.Mutex
	ceiling   int64
	ceilingAt time.Time
}

// NewMewPocketUploader builds the uploader from the environment. Everything is
// optional: with no base URL the host reports itself unavailable, so the fleet
// behaves exactly as before until the credentials are configured.
func NewMewPocketUploader() *MewPocketUploader {
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("MEWPOCKET_BASE_URL")), "/")
	if base == "" {
		base = strings.TrimRight(strings.TrimSpace(os.Getenv("MEWPOCKET_URL")), "/")
	}
	return &MewPocketUploader{
		base:     base,
		userHash: strings.TrimSpace(os.Getenv("MEWPOCKET_USERHASH")),
		token:    strings.TrimSpace(os.Getenv("MEWPOCKET_TOKEN")),
		client: &http.Client{
			// Masters are 1-4 GB: no client timeout, the caller's context
			// carries the deadline (same shape as the Uploadg tus uploader).
			Timeout: 0,
			Transport: &http.Transport{
				DialContext:         DohDialContext,
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
				TLSHandshakeTimeout: 20 * time.Second,
				// A 4 GB body must never be replayed: we set Content-Length
				// ourselves and stream from disk.
				ExpectContinueTimeout: time.Second,
			},
		},
	}
}

// Configured reports whether the host has enough configuration to be used.
func (u *MewPocketUploader) Configured() bool {
	return u != nil && u.base != "" && u.userHash != ""
}

// MaxFileSize reports the per-file ceiling for this tier (env override, default
// 8 GiB — the storage-bucket path allows far more, this is a sanity bound so a
// mis-sized file never starts a multi-GB upload it cannot finish).
func (u *MewPocketUploader) MaxFileSize() int64 {
	if v := strings.TrimSpace(os.Getenv("MEWPOCKET_MAX_FILE")); v != "" {
		if n := parseByteSize(v); n > 0 {
			return n
		}
	}
	return 8 << 30
}

// Upload uploads filePath and returns the public file URL. Small files go
// through the Catbox-compatible endpoint, everything larger through the
// presigned multipart path (the hub rejects >20 MB on /user/api.php).
func (u *MewPocketUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads filePath and returns the public file URL.
func (u *MewPocketUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if !u.Configured() {
		return "", fmt.Errorf("mewpocket: not configured (MEWPOCKET_BASE_URL / MEWPOCKET_USERHASH)")
	}
	if isHostTimedOut("MewPocket") || isFleetHostBackedOff("MewPocket") {
		return "", fmt.Errorf("mewpocket: skipped — host backed off until %s",
			hostTimedOutUntil("MewPocket").Format(time.RFC3339))
	}
	release, ok := acquireHostSem("MewPocket")
	if !ok {
		return "", fmt.Errorf("mewpocket: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	st, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: stat file: %w", err)
	}
	if max := u.MaxFileSize(); max > 0 && st.Size() > max {
		return "", fmt.Errorf("mewpocket: file is %d bytes, above the %d-byte tier ceiling — skipped",
			st.Size(), max)
	}

	// Which transport? The hub routes by size exactly like its own UI:
	// <= maxFileSize -> Discord (Catbox API), above it -> storage bucket.
	small := u.smallFileCeiling()
	large := st.Size() > small

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1<<uint(attempt)) * time.Second) // 2s, 4s
		}
		var (
			link string
			err  error
		)
		if large {
			link, err = u.uploadLarge(filePath, st.Size(), progress)
		} else {
			link, err = u.uploadOnce(filePath)
		}
		if err == nil {
			// Group the file in the operator's album. Best-effort: the upload
			// itself already succeeded and the link is what the journal needs.
			if album := u.albumFor(filePath); album != "" {
				if aerr := u.addToAlbum(album, link); aerr != nil {
					if strings.Contains(aerr.Error(), "limited to 500 files") {
						// The album is full (hub cap: 500 files). Rotate: create a
						// fresh album seeded with this file and publish it so every
						// node groups into it from now on.
						if rotated, rerr := u.rotateAlbum(filePath, album, link); rerr != nil {
							logMewPocketAlbumFailure(fmt.Errorf("%w (rotation failed: %v)", aerr, rerr))
						} else {
							log.Printf("mewpocket: album %s is full — rotated to %s", album, rotated)
						}
					} else {
						logMewPocketAlbumFailure(aerr)
					}
				}
			}
			return link, nil
		}
		lastErr = err
		// 4xx (auth, quota, size) is final; only transport/5xx are retried.
		if !isRetryableMewPocketError(err) {
			return "", err
		}
	}
	return "", lastErr
}

// uploadOnce performs a single Catbox-protocol upload, streaming the file so a
// 4 GB master is never buffered in RAM.
func (u *MewPocketUploader) uploadOnce(filePath string) (string, error) {
	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: stat file: %w", err)
	}

	var preamble bytes.Buffer
	mw := multipart.NewWriter(&preamble)
	if err := mw.WriteField("reqtype", "fileupload"); err != nil {
		return "", fmt.Errorf("mewpocket: write reqtype: %w", err)
	}
	if u.userHash != "" {
		if err := mw.WriteField("userhash", u.userHash); err != nil {
			return "", fmt.Errorf("mewpocket: write userhash: %w", err)
		}
	}
	if _, err := mw.CreateFormFile("fileToUpload", filepath.Base(filePath)); err != nil {
		return "", fmt.Errorf("mewpocket: create form file: %w", err)
	}
	closing := fmt.Sprintf("\r\n--%s--\r\n", mw.Boundary())
	contentType := mw.FormDataContentType()

	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: open file: %w", err)
	}
	defer file.Close()

	totalLen := int64(preamble.Len()) + fi.Size() + int64(len(closing))
	body := io.MultiReader(&preamble, file, bytes.NewReader([]byte(closing)))

	req, err := http.NewRequest(http.MethodPost, u.base+mewPocketUploadPath, body)
	if err != nil {
		return "", fmt.Errorf("mewpocket: create request: %w", err)
	}
	req.ContentLength = totalLen
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36")
	if u.token != "" {
		req.Header.Set("Authorization", "Bearer "+u.token)
	}
	if ref := strings.TrimRight(u.base, "/"); ref != "" {
		req.Header.Set("Referer", ref+"/")
	}

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("mewpocket: send request: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, mewPocketMaxFieldLen))
	if err != nil {
		return "", fmt.Errorf("mewpocket: read response: %w", err)
	}
	text := strings.TrimSpace(string(raw))

	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		// The userhash/token was rejected: stop trying on every recording.
		disableHostFor("MewPocket", 60*time.Minute, "HTTP 401 invalid userhash/token")
		return "", fmt.Errorf("mewpocket: status 401: %s", text)
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		// Above the host's per-file ceiling. Not a transport failure — other
		// masters still get the copy.
		return "", fmt.Errorf("mewpocket: status 413 (above the host's file ceiling): %s", text)
	case resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == 507:
		disableHostFor("MewPocket", 30*time.Minute, fmt.Sprintf("HTTP %d (storage unavailable/full)", resp.StatusCode))
		return "", fmt.Errorf("mewpocket: status %d: %s", resp.StatusCode, text)
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("mewpocket: status %d: %s", resp.StatusCode, text)
	}
	if text == "" {
		return "", fmt.Errorf("mewpocket: empty response")
	}
	if !strings.HasPrefix(text, "http://") && !strings.HasPrefix(text, "https://") {
		return "", fmt.Errorf("mewpocket: unexpected response: %s", text)
	}
	return text, nil
}

// smallFileCeiling is the size at or below which the hub's Discord transport is
// used (its own /api/config maxFileSize). Probing is best-effort: the default
// matches the live instance, and a wrong guess only costs one 413 that the
// caller turns into a per-file skip.
func (u *MewPocketUploader) smallFileCeiling() int64 {
	if u == nil || u.base == "" {
		return mewPocketDefaultSmallCeiling
	}
	// Cached for the session: this decides which transport to use, and the
	// fleet archives hundreds of recordings a day.
	u.ceilingMu.Lock()
	if !u.ceilingAt.IsZero() && time.Since(u.ceilingAt) < 30*time.Minute && u.ceiling > 0 {
		v := u.ceiling
		u.ceilingMu.Unlock()
		return v
	}
	u.ceilingMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var cfg struct {
		MaxFileSize int64 `json:"maxFileSize"`
	}
	if err := u.getJSON(ctx, "/api/config", &cfg); err != nil || cfg.MaxFileSize <= 0 {
		return mewPocketDefaultSmallCeiling
	}
	u.ceilingMu.Lock()
	u.ceiling = cfg.MaxFileSize
	u.ceilingAt = time.Now()
	u.ceilingMu.Unlock()
	return cfg.MaxFileSize
}

func (u *MewPocketUploader) getJSON(ctx context.Context, path string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := u.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("mewpocket %s HTTP %d: %s", path, resp.StatusCode, snippetText(body))
	}
	return json.Unmarshal(body, dst)
}

// uploadLarge stores the file in the hub's S3-compatible storage bucket using
// presigned multipart PUTs (verified live 2026-12-18: init -> 201 with an
// uploadId + capability token, /parts -> presigned URLs, complete -> 202
// {"status":"ready","url":...}). The bytes never pass through the hub's HTTP
// server, so a multi-GB master uploads at the bucket's own speed.
//
// The account gate on this path resolves `userhash` against the hub's user
// table, so a made-up hash is rejected — that is why MEWPOCKET_USERHASH is
// required for the tier (a Bearer token alone is not enough here).
func (u *MewPocketUploader) uploadLarge(filePath string, size int64, progress ProgressFunc) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Hour)
	defer cancel()

	hash, err := sha256OfFile(filePath)
	if err != nil {
		return "", err
	}

	var init struct {
		UploadID string `json:"uploadId"`
		Token    string `json:"token"`
		PartSize int64  `json:"partSize"`
		Complete bool   `json:"complete"`
		URL      string `json:"url"`
	}
	initBody := map[string]any{
		"originalName": filepath.Base(filePath),
		"mime":         mimeForName(filePath),
		"size":         size,
		"userhash":     u.userHash,
		"sha256":       hash,
	}
	if err := u.postJSON(ctx, mewPocketLargeInit, initBody, &init); err != nil {
		return "", err
	}
	if init.Complete && init.URL != "" {
		return init.URL, nil // the hub already had these exact bytes
	}
	if init.UploadID == "" || init.Token == "" {
		return "", fmt.Errorf("mewpocket: large init returned no uploadId/token")
	}

	partSize := init.PartSize
	if partSize <= 0 {
		partSize = 8 << 20
	}
	partCount := int((size + partSize - 1) / partSize)
	if partCount <= 0 {
		partCount = 1
	}
	numbers := make([]int, 0, partCount)
	for n := 1; n <= partCount; n++ {
		numbers = append(numbers, n)
	}

	partURLs, err := u.signParts(ctx, init.UploadID, init.Token, numbers)
	if err != nil {
		return "", err
	}

	f, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: open: %w", err)
	}
	defer f.Close()

	type donePart struct {
		number int
		size   int64
	}
	doneParts := make([]donePart, 0, partCount)
	var (
		doneMu   sync.Mutex
		uploaded int64
		firstErr error
		errMu    sync.Mutex
		wg       sync.WaitGroup
	)
	sem := make(chan struct{}, mewPocketPartConcurrency)

	for _, number := range numbers {
		wg.Add(1)
		go func(number int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			errMu.Lock()
			aborted := firstErr != nil
			errMu.Unlock()
			if aborted {
				return
			}

			offset := int64(number-1) * partSize
			length := partSize
			if offset+length > size {
				length = size - offset
			}
			buf := make([]byte, length)
			if _, rerr := f.ReadAt(buf, offset); rerr != nil && rerr != io.EOF {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("mewpocket: read part %d: %w", number, rerr)
				}
				errMu.Unlock()
				return
			}
			presigned, ok := partURLs[number]
			if !ok {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("mewpocket: no presigned url for part %d", number)
				}
				errMu.Unlock()
				return
			}
			if perr := u.putPart(ctx, presigned, buf); perr != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("mewpocket: part %d: %w", number, perr)
				}
				errMu.Unlock()
				return
			}
			doneMu.Lock()
			doneParts = append(doneParts, donePart{number: number, size: length})
			uploaded += length
			total := uploaded
			doneMu.Unlock()
			if progress != nil {
				progress("MewPocket", total, size)
			}
		}(number)
	}
	wg.Wait()
	if firstErr != nil {
		return "", firstErr
	}

	parts := make([]map[string]any, 0, len(doneParts))
	for _, p := range doneParts {
		parts = append(parts, map[string]any{"number": p.number, "size": p.size})
	}
	var fin struct {
		Status string `json:"status"`
		URL    string `json:"url"`
		Name   string `json:"name"`
	}
	completeBody := map[string]any{"token": init.Token, "parts": parts}
	if err := u.postJSON(ctx, mewPocketLargeInit+"/"+url.PathEscape(init.UploadID)+"/complete", completeBody, &fin); err != nil {
		return "", err
	}
	if fin.URL == "" {
		return "", fmt.Errorf("mewpocket: complete returned no url (status %q)", fin.Status)
	}
	return fin.URL, nil
}

// signParts asks the hub for presigned PUT URLs (re-signable: they expire).
func (u *MewPocketUploader) signParts(ctx context.Context, uploadID, token string, numbers []int) (map[int]string, error) {
	body := map[string]any{"token": token, "numbers": numbers}
	var out struct {
		Parts []struct {
			Number int    `json:"number"`
			URL    string `json:"url"`
		} `json:"parts"`
	}
	if err := u.postJSON(ctx, mewPocketLargeInit+"/"+url.PathEscape(uploadID)+"/parts", body, &out); err != nil {
		return nil, err
	}
	urls := make(map[int]string, len(out.Parts))
	for _, p := range out.Parts {
		if p.URL != "" {
			urls[p.Number] = p.URL
		}
	}
	if len(urls) == 0 {
		return nil, fmt.Errorf("mewpocket: no presigned part urls returned")
	}
	return urls, nil
}

// putPart uploads one part to its presigned bucket URL.
func (u *MewPocketUploader) putPart(ctx context.Context, presigned string, payload []byte) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1<<uint(attempt)) * time.Second)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, presigned, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.ContentLength = int64(len(payload))
		req.Header.Set("Content-Type", "application/octet-stream")
		resp, err := u.client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("presigned PUT HTTP %d: %s", resp.StatusCode, snippetText(body))
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			continue
		}
		return lastErr
	}
	return lastErr
}

func (u *MewPocketUploader) postJSON(ctx context.Context, path string, body any, dst any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.base+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if u.token != "" {
		req.Header.Set("Authorization", "Bearer "+u.token)
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return fmt.Errorf("mewpocket %s: %w", path, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		disableHostFor("MewPocket", 60*time.Minute, "HTTP 401 invalid userhash/token")
		return fmt.Errorf("mewpocket %s: status 401: %s", path, snippetText(respBody))
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		return fmt.Errorf("mewpocket %s: status 413 (above the host's file ceiling): %s", path, snippetText(respBody))
	case resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == 507:
		disableHostFor("MewPocket", 30*time.Minute, fmt.Sprintf("HTTP %d (storage unavailable/full)", resp.StatusCode))
		return fmt.Errorf("mewpocket %s: status %d: %s", path, resp.StatusCode, snippetText(respBody))
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return fmt.Errorf("mewpocket %s: status %d: %s", path, resp.StatusCode, snippetText(respBody))
	}
	if dst != nil {
		if err := json.Unmarshal(respBody, dst); err != nil {
			return fmt.Errorf("mewpocket %s: decode: %w (%s)", path, err, snippetText(respBody))
		}
	}
	return nil
}

// albumFor returns the album short the file belongs in: videos (masters) and
// images (thumbnails/sprites/previews) are kept apart so the operator can find
// and prune either class without touching the other.
func (u *MewPocketUploader) albumFor(filePath string) string {
	kind := mewPocketAlbumKind(filePath)
	if kind == "" {
		return ""
	}
	// A rotated album (the previous one hit the 500-file cap) is published
	// fleet-wide in app_settings and wins over the env default.
	if rotated := server.LoadMewPocketAlbum(kind); rotated != "" {
		return rotated
	}
	if kind == "video" {
		return strings.TrimSpace(os.Getenv("MEWPOCKET_ALBUM_VIDEO"))
	}
	return strings.TrimSpace(os.Getenv("MEWPOCKET_ALBUM_IMAGE"))
}

// mewPocketAlbumKind maps an extension to the album kind ("video"/"image").
func mewPocketAlbumKind(filePath string) string {
	switch strings.ToLower(filepath.Ext(filePath)) {
	case ".mp4", ".mkv", ".webm", ".mov", ".avi", ".m4v":
		return "video"
	case ".jpg", ".jpeg", ".png", ".webp", ".gif", ".avif":
		return "image"
	}
	return ""
}

// addToAlbum groups an uploaded file into the configured album. The album API
// keys on the file name WITH its extension (live: "files=y7so4p.bin" works,
// "files=y7so4p" answers "Added 0 file(s)") and needs the userhash — a Bearer
// token alone is not enough for album writes.
func (u *MewPocketUploader) addToAlbum(albumShort, fileURL string) error {
	name := mewPocketNameFromURL(fileURL)
	if name == "" || albumShort == "" {
		return fmt.Errorf("mewpocket album: nothing to add (name=%q album=%q)", name, albumShort)
	}
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("reqtype", "addtoalbum")
	_ = mw.WriteField("userhash", u.userHash)
	_ = mw.WriteField("short", albumShort)
	_ = mw.WriteField("files", name)
	if err := mw.Close(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.base+mewPocketUploadPath, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if u.token != "" {
		req.Header.Set("Authorization", "Bearer "+u.token)
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return fmt.Errorf("mewpocket album: %w", err)
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, mewPocketMaxFieldLen))
	resp.Body.Close()
	text := strings.TrimSpace(string(raw))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("mewpocket album: status %d: %s", resp.StatusCode, text)
	}
	// "Added 0 file(s)." means the hub did not accept the name — surface it so
	// a silently empty album cannot go unnoticed.
	if strings.Contains(text, "Added 0 file(s)") {
		return fmt.Errorf("mewpocket album: hub accepted the request but added 0 files (%s)", name)
	}
	return nil
}

// mewPocketNameFromURL turns https://host/files/<name>.[ext] into <name>.[ext].
func mewPocketNameFromURL(link string) string {
	link = strings.TrimSpace(link)
	if link == "" {
		return ""
	}
	if i := strings.IndexAny(link, "?#"); i >= 0 {
		link = link[:i]
	}
	return link[strings.LastIndex(link, "/")+1:]
}

func logMewPocketAlbumFailure(err error) {
	if err == nil {
		return
	}
	log.Printf("mewpocket: album grouping skipped: %v", err)
}

// Delete removes files by short name (owner-scoped) — used by the archive
// reaper, batched so one call covers up to 50 names.
func (u *MewPocketUploader) Delete(names []string) error {
	if !u.Configured() || len(names) == 0 {
		return nil
	}
	for start := 0; start < len(names); start += 50 {
		end := start + 50
		if end > len(names) {
			end = len(names)
		}
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		_ = mw.WriteField("reqtype", "deletefiles")
		_ = mw.WriteField("userhash", u.userHash)
		_ = mw.WriteField("files", strings.Join(names[start:end], " "))
		if err := mw.Close(); err != nil {
			return err
		}
		req, err := http.NewRequest(http.MethodPost, u.base+mewPocketUploadPath, &body)
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", mw.FormDataContentType())
		if u.token != "" {
			req.Header.Set("Authorization", "Bearer "+u.token)
		}
		resp, err := u.client.Do(req)
		if err != nil {
			return fmt.Errorf("mewpocket delete: %w", err)
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, mewPocketMaxFieldLen))
		resp.Body.Close()
		text := strings.TrimSpace(string(raw))
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("mewpocket delete: status %d: %s", resp.StatusCode, text)
		}
		// "Removed 0 file(s)." means the hub did not match the name (wrong owner
		// or already gone). Surface it: silently keeping a copy defeats the whole
		// point of the post-fan-out cleanup.
		if strings.Contains(text, "Removed 0 file(s)") {
			return fmt.Errorf("mewpocket delete: hub removed 0 files (%s)", strings.Join(names[start:end], " "))
		}
	}
	return nil
}

// parseByteSize accepts "8589934592", "512mb", "8gb", "2 gib" (case-insensitive)
// so the tier ceiling can be set in whatever form the operator prefers.
func parseByteSize(v string) int64 {
	s := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(v, "_", "")))
	s = strings.ReplaceAll(s, " ", "")
	mult := int64(1)
	for _, suffix := range []struct {
		suf string
		mul int64
	}{{"gib", 1 << 30}, {"gb", 1 << 30}, {"mib", 1 << 20}, {"mb", 1 << 20},
		{"kib", 1 << 10}, {"kb", 1 << 10}, {"b", 1}} {
		if strings.HasSuffix(s, suffix.suf) {
			mult = suffix.mul
			s = strings.TrimSuffix(s, suffix.suf)
			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || n <= 0 {
		return 0
	}
	return int64(n * float64(mult))
}

// isRetryableMewPocketError reports whether an upload error is worth another
// attempt: transport failures and 5xx (except 507/503, which are handled by the
// host backoff above) are transient; 4xx is final.
func isRetryableMewPocketError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "status 401") || strings.Contains(msg, "status 403") ||
		strings.Contains(msg, "status 413") {
		return false
	}
	if strings.Contains(msg, "status 5") || strings.Contains(msg, "send request") ||
		strings.Contains(msg, "read response") {
		return true
	}
	return false
}

// ─── helpers shared by both MewPocket paths ─────────────────────────────────

// sha256OfFile hashes the file in one streaming pass (masters are multi-GB, so
// this must never load the file into memory). MewPocket dedups on it: a re-run
// of the same recording returns the existing link without re-uploading.
func sha256OfFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("mewpocket: hash open: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("mewpocket: hash read: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// mimeForName maps the extensions the fleet archives to a content type the hub
// stores verbatim.
func mimeForName(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".webm":
		return "video/webm"
	case ".mkv":
		return "video/x-matroska"
	case ".mov":
		return "video/quicktime"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".png":
		return "image/png"
	case ".webp":
		return "image/webp"
	case ".gif":
		return "image/gif"
	}
	return "application/octet-stream"
}

// snippetText flattens a response body for an error message.
func snippetText(b []byte) string {
	s := strings.Join(strings.Fields(strings.TrimSpace(string(b))), " ")
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}

// MewPocketNameFromURL exposes the archive file name (name WITH extension) of a
// MewPocket link — the key the delete/album endpoints expect.
func MewPocketNameFromURL(link string) string { return mewPocketNameFromURL(link) }

// IsMewPocketVideoFile reports whether name carries a video extension eligible
// for master-transfer cleanup. Images (thumbnails, sprites, animated WEBP
// previews) must never be deleted by the video cleanup path.
func IsMewPocketVideoFile(name string) bool {
	return mewPocketAlbumKind(name) == "video"
}

// DeleteMasterFile removes one archived video master by its link. Used by the
// processing node once the playback fan-out has landed: the MewPocket copy is a
// transfer buffer, not the permanent archive, so it is dropped as soon as the
// recording is safe on the playback hosts. Refuses non-video files so
// thumbnails, sprites, and previews on MewPocket can never be deleted here.
func DeleteMasterFile(link string) error {
	name := mewPocketNameFromURL(link)
	if name == "" {
		return fmt.Errorf("mewpocket: no file name in %q", link)
	}
	if !IsMewPocketVideoFile(name) {
		return fmt.Errorf("mewpocket: refusing to delete non-video file %q (thumbnails/sprites/previews are protected)", name)
	}
	u := NewMewPocketUploader()
	if !u.Configured() {
		return fmt.Errorf("mewpocket: not configured")
	}
	return u.Delete([]string{name})
}

// rotateAlbum creates a new album seeded with the given file (MewPocket's
// createalbum needs at least one file) and publishes its short id fleet-wide.
// Title: the old album's title plus a date stamp, read from the public album API.
func (u *MewPocketUploader) rotateAlbum(filePath, oldShort, fileURL string) (string, error) {
	name := mewPocketNameFromURL(fileURL)
	if name == "" {
		return "", fmt.Errorf("mewpocket rotate: no file name")
	}
	title := "chuglii " + mewPocketAlbumKind(filePath) + "s"
	if oldTitle := u.albumTitle(oldShort); oldTitle != "" {
		title = oldTitle
	}
	title = fmt.Sprintf("%s %s", title, time.Now().UTC().Format("2006-01-02"))

	desc := "Thumbnails, sprites and previews for the chuglii fleet"
	if mewPocketAlbumKind(filePath) == "video" {
		desc = "Masters archived by the chuglii recording fleet"
	}

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	_ = mw.WriteField("reqtype", "createalbum")
	_ = mw.WriteField("userhash", u.userHash)
	_ = mw.WriteField("files", name)
	_ = mw.WriteField("title", title)
	_ = mw.WriteField("description", desc)
	if err := mw.Close(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.base+mewPocketUploadPath, &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if u.token != "" {
		req.Header.Set("Authorization", "Bearer "+u.token)
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("mewpocket rotate: %w", err)
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, mewPocketMaxFieldLen))
	resp.Body.Close()
	text := strings.TrimSpace(string(raw))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("mewpocket rotate: status %d: %s", resp.StatusCode, text)
	}
	short := ""
	if i := strings.LastIndex(text, "/a/"); i >= 0 {
		short = strings.Trim(strings.TrimSpace(text[i+3:]), "/")
		if j := strings.IndexAny(short, "/?#"); j >= 0 {
			short = short[:j]
		}
	}
	if short == "" {
		return "", fmt.Errorf("mewpocket rotate: no album short in %q", text)
	}
	kind := mewPocketAlbumKind(filePath)
	if err := server.PublishMewPocketAlbum(kind, short); err != nil {
		return short, fmt.Errorf("mewpocket rotate: created %s but could not publish it: %w", short, err)
	}
	return short, nil
}

// albumTitle reads the public title of an album (best effort, "" on failure).
func (u *MewPocketUploader) albumTitle(short string) string {
	if short == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.base+"/api/albums/"+short, nil)
	if err != nil {
		return ""
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return ""
	}
	var out struct {
		Album struct {
			Title string `json:"title"`
		} `json:"album"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8192)).Decode(&out); err != nil {
		return ""
	}
	return strings.TrimSpace(out.Album.Title)
}
