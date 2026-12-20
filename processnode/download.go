// Package processnode implements the dedicated processing node (node-6).
//
// Recording nodes archive finished recordings to the master hosts (Uploadg)
// and enqueue them on processing_queue. This node never
// records and is never assigned a channel: it claims queued jobs, downloads
// the master copy back from an archive host, processes the video with
// FFmpeg (faststart remux + thumbnail/sprite/preview generation) and uploads
// the processed video to every playback video host, saving links + metadata.
package processnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/teacat/chaturbate-dvr/internal"
	"github.com/teacat/chaturbate-dvr/uploader"
	"time"
)

const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

// downloadMasterURLs is the preference order for pulling a recording back
// from the master archives.
//
// MewPocket first: it is our own instance and the only tier with NO daily
// download quota and no anti-bot gate, so it is both the fastest and the only
// source that survives Uploadg's `pat_download_limit_exceeded` window (which
// starved the fleet for 17 h on 2026-12-18). Uploadg next — the permanent
// archive that holds every recording. Origrid is the legacy token page
// (/dl/<token>). Hxfile and FreeDL were dropped 2026-12-16: their free
// downloads are captcha-gated, so attempts only burn time; their copies remain
// for manual browser recovery via the journal.
var downloadMasterURLs = []string{"MewPocket", "Origrid", "Uploadg"}

// downloadMasterOrder picks the host order for this job. Uploadg stays first
// while its api is healthy — it is the permanent archive and by far the fastest
// path (MewPocket measured ~1 MB/s on 2026-12-19, so a 2 GB master took ~35 min).
// While the Uploadg download-quota breaker is armed the order flips, because
// Uploadg would only answer 429.
func downloadMasterOrder(links map[string]string) []string {
	// While the Uploadg download-quota breaker is armed, try MewPocket first
	// and fall back to GoFileMaster if both masters cannot serve it.
	if _, armed := uploadgQuotaOutageActive(); armed {
		return []string{"MewPocket", "GoFileMaster", "Origrid", "Uploadg"}
	}
	return []string{"Uploadg", "MewPocket", "GoFileMaster", "Origrid"}
}

// hasAnyHostLink reports whether any of the given hosts still has a master link.
func hasAnyHostLink(links map[string]string, hosts []string) bool {
	for _, h := range hosts {
		if links[h] != "" {
			return true
		}
	}
	return false
}

// DownloadMaster downloads a recording from one of its master-archive links
// into dest (a file path). When expectedHash is non-empty the downloaded
// bytes are sha256-checked against it (the journal's file hash).
// The host that actually served the file is returned so the caller can tell
// whether a healthy Uploadg read proves the quota outage is over (a successful
// MewPocket read says nothing about Uploadg and must not clear the fleet state).
func DownloadMaster(ctx context.Context, links map[string]string, dest, filename, expectedHash string, logf func(string, ...any)) (string, error) {
	var errs []string
	tried := false
	order := downloadMasterOrder(links)
	for hostIdx, host := range order {
		link := links[host]
		if link == "" {
			continue
		}
		tried = true
		logf("processing: downloading master from %s: %s", host, link)
		part := dest + ".part"
		// Keep an existing partial file: downloads resume with Range requests
		// across job retries and processor sessions. Only a hash mismatch or
		// a permanent/missing-file error discards it.
		var err error
		switch host {
		case "MewPocket":
			err = downloadMewPocket(ctx, link, part, logf)
		case "GoFileMaster":
			err = downloadGoFileMaster(ctx, link, part, logf)
		case "Origrid":
			err = downloadOrigrid(ctx, link, part, logf)
		case "Uploadg":
			err = downloadUploadg(ctx, link, filename, part, logf)
		case "FreeDL":
			err = downloadFreeDL(ctx, link, part, logf)
		}
		if err == nil {
			err = verifyDownloadedFile(part, expectedHash)
		}
		if err != nil {
			if isPermanentDownloadError(err) {
				os.Remove(part)
			}
			if isUploadgQuotaError(err) {
				// Daily download-quota outage on this host. If another host still
				// holds a copy (MewPocket), keep going — that is exactly what the
				// fallback tier is for. Only when nothing else is left does the
				// job abort: cycling hosts/attempts would just hammer the
				// rate-limited API, and the worker breaker releases the job
				// without burning an attempt.
				if hasAnyHostLink(links, order[hostIdx+1:]) {
					errs = append(errs, fmt.Sprintf("%s: %v", host, err))
					logf("processing: %s download refused (quota outage), trying the next host: %v", host, err)
					continue
				}
				logf("processing: %s download aborted (quota outage): %v", host, err)
				return "", fmt.Errorf("download master aborted (%s): %w", host, err)
			}
			errs = append(errs, fmt.Sprintf("%s: %v", host, err))
			logf("processing: %s download failed: %v", host, err)
			continue
		}
		if rnErr := os.Rename(part, dest); rnErr != nil {
			os.Remove(part)
			return host, fmt.Errorf("rename downloaded file: %w", rnErr)
		}
		return host, nil
	}
	if !tried {
		var hosts []string
		for h := range links {
			hosts = append(hosts, h)
		}
		return "", fmt.Errorf("no machine-downloadable master link (have: %s)", strings.Join(hosts, ","))
	}
	return "", fmt.Errorf("all master downloads failed: %s", strings.Join(errs, "; "))
}

// uploadgQuotaBody reports whether a 429 response body is the Uploadg daily
// API download quota error (distinct from a generic rate limit).
func uploadgQuotaBody(b []byte) bool {
	m := strings.ToLower(snippet(b))
	return strings.Contains(m, "pat_download_limit_exceeded") ||
		strings.Contains(m, "daily api download limit")
}

// isPermanentDownloadError reports whether a partial download file is known
// to be unusable and should be deleted instead of resumed on the next attempt.
func isPermanentDownloadError(err error) bool {
	if err == nil {
		return false
	}
	m := strings.ToLower(err.Error())
	for _, needle := range []string{
		"hash mismatch", "not found", "http 404", "http 410", "unrecognized",
		"requires recaptcha", "no download token", "invalid", "recording row missing",
	} {
		if strings.Contains(m, needle) {
			return true
		}
	}
	return false
}

// progressReader logs transfer progress about once a minute while copying a
// large master file, so the node log shows live progress for each job.
type progressReader struct {
	r     io.Reader
	done  int64
	total int64
	label string
	logf  func(string, ...any)
	last  time.Time
	start time.Time
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.done += int64(n)
	now := time.Now()
	if p.logf != nil && now.Sub(p.last) >= 60*time.Second {
		p.last = now
		if p.total > 0 {
			p.logf("processing: %s download progress %.0f/%.0f MB (%.0f%%)", p.label,
				float64(p.done)/1048576, float64(p.total)/1048576, 100*float64(p.done)/float64(p.total))
		} else {
			p.logf("processing: %s download progress %.0f MB", p.label, float64(p.done)/1048576)
		}
	}
	return n, err
}

// resumableStream downloads rawURL into dest, continuing an existing partial
// file with Range requests when the server supports it.
func resumableStream(ctx context.Context, client *http.Client, rawURL, dest string, headers map[string]string, logf func(string, ...any), label string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	var written int64
	var f *os.File
	if st, err := os.Stat(dest); err == nil && st.Size() > 0 {
		f, err = os.OpenFile(dest, os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		written = st.Size()
	} else {
		var err error
		f, err = os.Create(dest)
		if err != nil {
			return err
		}
	}
	defer f.Close()

	var total int64 = -1
	for attempt := 0; attempt < 500; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return err
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		if written > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", written))
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && total > 0 && written == total {
			resp.Body.Close()
			break
		}
		if resp.StatusCode != 200 && resp.StatusCode != 206 {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, snippet(b))
		}
		if resp.StatusCode == 206 {
			var rs, re, rt int64
			if cr := resp.Header.Get("Content-Range"); cr != "" {
				if _, perr := fmt.Sscanf(cr, "bytes %d-%d/%d", &rs, &re, &rt); perr == nil && rt > 0 {
					if rs != written {
						resp.Body.Close()
						return fmt.Errorf("range mismatch: server started at %d, wrote %d", rs, written)
					}
					total = rt
				}
			}
		} else if total < 0 {
			if cl := resp.Header.Get("Content-Length"); cl != "" {
				if n, perr := strconv.ParseInt(cl, 10, 64); perr == nil && n > 0 {
					total = written + n
				}
			}
		}
		if resp.StatusCode == 200 && written > 0 {
			if _, serr := f.Seek(0, io.SeekStart); serr != nil {
				resp.Body.Close()
				return serr
			}
			if terr := f.Truncate(0); terr != nil {
				resp.Body.Close()
				return terr
			}
			written = 0
			total = -1
			if cl := resp.Header.Get("Content-Length"); cl != "" {
				if n, perr := strconv.ParseInt(cl, 10, 64); perr == nil && n > 0 {
					total = n
				}
			}
		}
		pr := &progressReader{r: resp.Body, total: total, label: label, logf: logf, last: time.Now(), start: time.Now()}
		pr.done = written
		n, copyErr := io.Copy(f, pr)
		resp.Body.Close()
		written += n
		if copyErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("stream: %w", copyErr)
		}
		if total > 0 {
			if written >= total {
				break
			}
			if n == 0 {
				return fmt.Errorf("stalled at %d/%d bytes", written, total)
			}
			continue
		}
		if resp.StatusCode == 200 {
			break
		}
		return fmt.Errorf("206 response without a total size")
	}
	if total > 0 && written != total {
		return fmt.Errorf("incomplete: wrote %d of %d bytes", written, total)
	}
	return f.Close()
}

func verifyDownloadedFile(path, expectedHash string) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return fmt.Errorf("downloaded file is empty")
	}
	if expectedHash == "" {
		return nil
	}
	// The pipeline's file_hash is internal.FastFileHash (sha256 of first 64KB +
	// last 64KB + file size — see channel/pipeline.go), NOT a full-file sha256.
	// Real recordings therefore always mismatched a full-file sha256 here
	// (observed live: every node-6 job failed "sha256 mismatch" while the
	// Uploadg copy was intact). Compare the fast hash first; fall back to full
	// sha256 for callers/tests that pass a real sha256.
	if got, ferr := internal.FastFileHash(path); ferr == nil && strings.EqualFold(got, expectedHash) {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	full := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(full, expectedHash) {
		return fmt.Errorf("hash mismatch (size %d): got %s want %s", st.Size(), full[:16], expectedHash[:minInt(16, len(expectedHash))])
	}
	return nil
}

// ── Origrid ─────────────────────────────────────────────────────────────────
//
// The public page https://origrid.io/d/<id> embeds a signed download token;
// GET https://origrid.io/dl/<token> redirects to the file (supports Range).

var origridTokenRe = regexp.MustCompile(`token:"([^"]+)"`)

func downloadOrigrid(ctx context.Context, pageURL, dest string, logf func(string, ...any)) error {
	u, err := url.Parse(pageURL)
	if err != nil {
		return fmt.Errorf("parse origrid link: %w", err)
	}
	id := strings.Trim(strings.Trim(u.Path, "/"), " ")
	if i := strings.LastIndex(id, "/"); i >= 0 {
		id = id[i+1:]
	}
	if id == "" {
		return fmt.Errorf("origrid link has no file id: %s", pageURL)
	}
	page := "https://origrid.io/d/" + id

	client := &http.Client{Timeout: 30 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, page, nil)
	req.Header.Set("User-Agent", browserUA)
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("origrid page: %w", err)
	}
	html, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("origrid page HTTP %d", resp.StatusCode)
	}
	m := origridTokenRe.FindSubmatch(html)
	if len(m) < 2 {
		return fmt.Errorf("origrid page has no download token")
	}
	token := string(m[1])

	dlURL := "https://origrid.io/dl/" + token
	return resumableStream(ctx, &http.Client{Timeout: 0}, dlURL, dest, map[string]string{
		"User-Agent": browserUA,
		"Referer":    page,
	}, logf, "Origrid")
}

// ── Uploadg ─────────────────────────────────────────────────────────────────
//
// Share links are https://uploadg.com/drive/s/<hash>. Downloading requires
// the share-gate flow the web client uses:
//   1. GET the share page → csrf_token + session cookies
//   2. GET  /api/v1/share-gate/challenge?hash=<hash>      → PoW challenge
//   3. solve sha256(salt + number) == challenge (number <= maxnumber)
//   4. POST /api/v1/share-gate/verify                     → verified
//   5. POST /api/v1/shareable-links/<hash>/download-ticket → ticket + waitSeconds
//   6. entry hash from /api/v1/file-entries?hash=<hash>
//   7. GET  /api/v1/file-entries/download/<entryHash>?download_ticket=… → CDN

var (
	uploadgCSRFRe = regexp.MustCompile(`csrf_token":"([^"]+)"`)
	uploadgHashRe = regexp.MustCompile(`uploadg\.com/drive/s/([A-Za-z0-9]+)`)
)

type uploadgClient struct {
	base   string
	hash   string
	token  string
	csrf   string
	client *http.Client
}

func (c *uploadgClient) do(method, rawPath string, body io.Reader, headers map[string]string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(method, rawPath, body)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Origin", "https://uploadg.com")
	req.Header.Set("Referer", "https://uploadg.com/drive/s/"+c.hash)
	if c.csrf != "" {
		req.Header.Set("X-CSRF-TOKEN", c.csrf)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	return resp, b, nil
}

// uploadgDownloadMu serializes Uploadg master downloads. Uploadg's download
// ticket flow is account-scoped server-side: with several workers downloading
// different recordings at once the API handed back another job's file (size and
// hash exactly matched a concurrently-downloading recording — observed live on
// node-6, where every worker got the newest ticket's file). One download at a
// time keeps each ticket bound to its own file.
var uploadgDownloadMu sync.Mutex

// Downloads can run concurrently now that entries are matched by filename
// (the old cross-talk was the unfiltered /file-entries list returning another
// upload's entry, not the ticket itself). PROCESSOR_SERIAL_DOWNLOADS=1 keeps
// the old one-at-a-time behaviour as an escape hatch.
func uploadgSerialDownloads() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("PROCESSOR_SERIAL_DOWNLOADS")))
	return v == "1" || v == "true" || v == "yes"
}

// findEntryHash locates the Drive entry hash for a recording filename. The
// list API has no working name/hash filter, so page through entries and match
// the exact stored name.
func (c *uploadgClient) findEntryHash(filename string, auth map[string]string) (string, error) {
	type entry struct {
		Hash string `json:"hash"`
		Name string `json:"name"`
	}
	for page := 1; page <= 25; page++ {
		path := fmt.Sprintf("%s/file-entries?per_page=100&page=%d", c.base, page)
		resp, body, err := c.do(http.MethodGet, path, nil, auth)
		if err != nil {
			return "", fmt.Errorf("uploadg list entries: %w", err)
		}
		if resp.StatusCode != 200 {
			return "", fmt.Errorf("uploadg list entries HTTP %d: %s", resp.StatusCode, snippet(body))
		}
		var out struct {
			Pagination struct {
				Data []entry `json:"data"`
			} `json:"pagination"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return "", fmt.Errorf("uploadg list entries decode: %w", err)
		}
		if len(out.Pagination.Data) == 0 {
			break
		}
		for _, e := range out.Pagination.Data {
			if e.Hash != "" && (filename == "" || e.Name == filename) {
				return e.Hash, nil
			}
		}
		if len(out.Pagination.Data) < 100 {
			break // last page
		}
	}
	return "", fmt.Errorf("uploadg file entry not found for %q", filename)
}

// errUploadgEntryNotOwned means the file lives in a different Uploadg account
// than the token we tried — the caller should try the next account's token.
var errUploadgEntryNotOwned = errors.New("uploadg: entry belongs to another account")

// Per-token daily-quota cooldown: the API download limit is per account, so one
// exhausted token must not stop the others.
var (
	uploadgTokenQuotaMu sync.Mutex
	uploadgTokenQuota   = map[string]time.Time{}
	uploadgLastGoodMu   sync.Mutex
	uploadgLastGoodTok  string
)

// earliestCooldownToken returns the cooling token whose cooldown ends first.
func earliestCooldownToken(order []string) (string, bool) {
	uploadgTokenQuotaMu.Lock()
	defer uploadgTokenQuotaMu.Unlock()
	best := ""
	var bestUntil time.Time
	for _, t := range order {
		until, ok := uploadgTokenQuota[t]
		if !ok {
			continue
		}
		if best == "" || until.Before(bestUntil) {
			best, bestUntil = t, until
		}
	}
	return best, best != ""
}

func uploadgTokenCooling(token string) bool {
	uploadgTokenQuotaMu.Lock()
	defer uploadgTokenQuotaMu.Unlock()
	until, ok := uploadgTokenQuota[token]
	return ok && until.After(time.Now())
}

func markUploadgTokenQuota(token string) {
	// Reset at the next UTC midnight (+5m slack) — the provider's daily window.
	now := time.Now().UTC()
	reset := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).Add(24*time.Hour + 5*time.Minute)
	uploadgTokenQuotaMu.Lock()
	uploadgTokenQuota[token] = reset
	uploadgTokenQuotaMu.Unlock()
}

func clearUploadgTokenQuota(token string) {
	uploadgTokenQuotaMu.Lock()
	delete(uploadgTokenQuota, token)
	uploadgTokenQuotaMu.Unlock()
}

// downloadUploadg pulls a master from Uploadg trying the configured accounts in
// turn: the token that last worked goes first, then the others. A token whose
// daily download quota is spent is marked for the rest of the UTC day and
// skipped; a token that simply does not own the file (Uploadg's entry listing
// is per account) is passed over too.
func downloadUploadg(ctx context.Context, shareURL, filename, dest string, logf func(string, ...any)) error {
	tokens := uploader.UploadgDownloadTokens()
	if len(tokens) == 0 {
		return fmt.Errorf("uploadg: no token configured (UPLOADG_TOKEN)")
	}
	// Sticky order: last successful token first.
	uploadgLastGoodMu.Lock()
	lastGood := uploadgLastGoodTok
	uploadgLastGoodMu.Unlock()
	order := make([]string, 0, len(tokens))
	if lastGood != "" {
		for _, t := range tokens {
			if t == lastGood {
				order = append(order, t)
				break
			}
		}
	}
	for _, t := range tokens {
		if len(order) == 0 || t != lastGood {
			order = append(order, t)
		}
	}

	// If every account is in quota cooldown, probe the one whose cooldown ends
	// first: the provider's reset does not have to land on UTC midnight, and
	// this function is only reached once per worker cooldown when the breaker is
	// armed — answering "exhausted" without a request would re-arm the breaker
	// and never re-test a recovered account until midnight UTC.
	cooling := 0
	for _, t := range order {
		if uploadgTokenCooling(t) {
			cooling++
		}
	}
	if cooling == len(order) {
		if tok, ok := earliestCooldownToken(order); ok {
			clearUploadgTokenQuota(tok)
		}
	}

	var lastErr error
	quotaSeen := false
	ownedSeen := false
	for i, tok := range order {
		if uploadgTokenCooling(tok) {
			quotaSeen = true
			continue
		}
		err := downloadUploadgWithToken(ctx, shareURL, filename, dest, tok, logf)
		if err == nil {
			uploadgLastGoodMu.Lock()
			uploadgLastGoodTok = tok
			uploadgLastGoodMu.Unlock()
			clearUploadgTokenQuota(tok)
			return nil
		}
		if errors.Is(err, errUploadgEntryNotOwned) {
			ownedSeen = true
			logf("processing: uploadg token #%d does not own %s — trying the next account", i+1, filename)
			continue
		}
		if isUploadgQuotaError(err) {
			markUploadgTokenQuota(tok)
			quotaSeen = true
			logf("processing: uploadg token #%d daily download quota exhausted — trying the next account", i+1)
			continue
		}
		return err
	}
	if quotaSeen && !ownedSeen {
		// Every account we could use is out of quota for today.
		return errUploadgQuotaExhausted
	}
	if lastErr != nil {
		return lastErr
	}
	if quotaSeen {
		return errUploadgQuotaExhausted
	}
	if ownedSeen {
		return fmt.Errorf("uploadg file entry not found in any configured account for %q", filename)
	}
	return fmt.Errorf("uploadg download failed")
}

func downloadUploadgWithToken(ctx context.Context, shareURL, filename, dest, token string, logf func(string, ...any)) error {
	if uploadgSerialDownloads() {
		uploadgDownloadMu.Lock()
		defer uploadgDownloadMu.Unlock()
	}

	m := uploadgHashRe.FindStringSubmatch(shareURL)
	if len(m) < 2 {
		return fmt.Errorf("unrecognized uploadg share link: %s", shareURL)
	}
	jar, _ := cookiejar.New(nil)
	c := &uploadgClient{
		base:  "https://uploadg.com/api/v1",
		hash:  m[1],
		token: token,
		client: &http.Client{
			Jar:     jar,
			Timeout: 60 * time.Second,
		},
	}

	// 1. share page → csrf_token (+ cookies)
	resp, html, err := c.do(http.MethodGet, "https://uploadg.com/drive/s/"+c.hash, nil, map[string]string{"Accept": "text/html"})
	if err != nil {
		return fmt.Errorf("uploadg share page: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg share page HTTP %d", resp.StatusCode)
	}
	if cm := uploadgCSRFRe.FindSubmatch(html); len(cm) >= 2 {
		c.csrf = string(cm[1])
	}

	auth := map[string]string{
		"Authorization": "Bearer " + c.token,
		"Content-Type":  "application/json",
		"Accept":        "application/json",
	}

	// 1b. Ownership check FIRST: the /file-entries listing is per account, so a
	// token that does not own this recording fails here with one cheap call —
	// before spending a share-gate challenge/verify/ticket round on it. The
	// multi-token dispatcher then moves on to the next account's token.
	entryHash, err := c.findEntryHash(filename, auth)
	if err != nil {
		if strings.Contains(err.Error(), "file entry not found") {
			return errUploadgEntryNotOwned
		}
		return err
	}

	// 2. challenge
	resp, body, err := c.do(http.MethodGet, c.base+"/share-gate/challenge?hash="+url.QueryEscape(c.hash), nil, auth)
	if err != nil {
		return fmt.Errorf("uploadg challenge: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg challenge HTTP %d: %s", resp.StatusCode, snippet(body))
	}
	var ch struct {
		Algorithm string `json:"algorithm"`
		Challenge string `json:"challenge"`
		Salt      string `json:"salt"`
		MaxNumber int    `json:"maxnumber"`
		Signature string `json:"signature"`
		Expires   int64  `json:"expires"`
	}
	if err := json.Unmarshal(body, &ch); err != nil {
		return fmt.Errorf("decode uploadg challenge: %w", err)
	}

	// 3. proof of work: sha256(salt + decimal(number)) == challenge
	target, err := hex.DecodeString(ch.Challenge)
	if err != nil {
		return fmt.Errorf("uploadg challenge hex: %w", err)
	}
	number := -1
	sum := make([]byte, 32)
	for i := 0; i <= ch.MaxNumber; i++ {
		h := sha256.Sum256([]byte(ch.Salt + strconv.Itoa(i)))
		if string(h[:]) == string(target) {
			copy(sum, h[:])
			number = i
			break
		}
	}
	if number < 0 {
		return fmt.Errorf("uploadg proof-of-work not solved within %d", ch.MaxNumber)
	}

	// 4. verify
	verifyBody, _ := json.Marshal(map[string]any{
		"salt": ch.Salt, "challenge": ch.Challenge, "number": number,
		"signature": ch.Signature, "expires": ch.Expires, "hash": c.hash,
		"botd": map[string]any{"bot": false, "kind": "none"},
	})
	resp, body, err = c.do(http.MethodPost, c.base+"/share-gate/verify", strings.NewReader(string(verifyBody)), auth)
	if err != nil {
		return fmt.Errorf("uploadg verify: %w", err)
	}
	if resp.StatusCode != 200 {
		// The share-gate verify endpoint 429s with {"message":"Too Many
		// Attempts."} while the account's daily download quota is exhausted —
		// surface the quota sentinel so the worker breaker pauses claiming
		// instead of cycling every job's attempts against a hard daily limit.
		if resp.StatusCode == http.StatusTooManyRequests && strings.Contains(strings.ToLower(snippet(body)), "too many attempts") {
			return errUploadgQuotaExhausted
		}
		return fmt.Errorf("uploadg verify HTTP %d: %s", resp.StatusCode, snippet(body))
	}

	// 5. download ticket
	resp, body, err = c.do(http.MethodPost, c.base+"/shareable-links/"+url.QueryEscape(c.hash)+"/download-ticket", strings.NewReader("{}"), auth)
	if err != nil {
		return fmt.Errorf("uploadg ticket: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg ticket HTTP %d: %s", resp.StatusCode, snippet(body))
	}
	var ticket struct {
		Ticket      string `json:"ticket"`
		WaitSeconds int    `json:"waitSeconds"`
	}
	if err := json.Unmarshal(body, &ticket); err != nil || ticket.Ticket == "" {
		return fmt.Errorf("uploadg ticket missing in response: %s", snippet(body))
	}

	// (entryHash was resolved up front by the ownership check.)

	// The share gate enforces a short wait between ticket and download.
	if ticket.WaitSeconds > 0 && ticket.WaitSeconds < 60 {
		time.Sleep(time.Duration(ticket.WaitSeconds+1) * time.Second)
	}

	// 7. download (the API redirects to the CDN; keep cookies + Bearer).
	// The CDN sometimes answers 206 Partial Content with only part of the file
	// (or a short body), which previously passed io.Copy as "complete" and
	// produced a silently truncated master (hash mismatch — observed live on
	// node-6). Download with Range requests, require Content-Range/Content-
	// Length completeness, and resume from the bytes already written until the
	// whole file is on disk.
	dlClient := &http.Client{
		Jar:     jar,
		Timeout: 0,
		Transport: &http.Transport{
			DialContext: uploader.DohDialContext,
		},
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	var written int64
	var f *os.File
	if st, statErr := os.Stat(dest); statErr == nil && st.Size() > 0 {
		// Resume the partial download from a previous attempt/session.
		f, err = os.OpenFile(dest, os.O_RDWR|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		written = st.Size()
	} else {
		f, err = os.Create(dest)
		if err != nil {
			return err
		}
	}
	defer f.Close()
	total := int64(-1)
	dlURLBase := fmt.Sprintf("%s/file-entries/download/%s?download_ticket=%s",
		c.base, url.PathEscape(entryHash), url.QueryEscape(ticket.Ticket))

	for attempt := 0; attempt < 500; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		nonce := fmt.Sprintf("%d-%.8x", time.Now().UnixMilli(), time.Now().UnixNano()&0xffffffff)
		dlURL := dlURLBase + "&_download_nonce=" + nonce
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", browserUA)
		req.Header.Set("Authorization", "Bearer "+c.token)
		req.Header.Set("Referer", "https://uploadg.com/drive/s/"+c.hash)
		if written > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", written))
		}
		resp2, err := dlClient.Do(req)
		if err != nil {
			return fmt.Errorf("uploadg download: %w", err)
		}
		if resp2.StatusCode == http.StatusRequestedRangeNotSatisfiable && total > 0 && written == total {
			resp2.Body.Close()
			break
		}
		if resp2.StatusCode != 200 && resp2.StatusCode != 206 {
			b, _ := io.ReadAll(io.LimitReader(resp2.Body, 4096))
			resp2.Body.Close()
			// Daily download quota: fail fast with the quota sentinel so the
			// worker breaker engages instead of retrying for hours.
			if resp2.StatusCode == http.StatusTooManyRequests && uploadgQuotaBody(b) {
				return errUploadgQuotaExhausted
			}
			return fmt.Errorf("uploadg download HTTP %d: %s", resp2.StatusCode, snippet(b))
		}
		// Resolve the expected total from Content-Range (206) or Content-Length (200).
		if resp2.StatusCode == 206 {
			if cr := resp2.Header.Get("Content-Range"); cr != "" {
				// bytes start-end/total
				var rs, re, rt int64
				if _, perr := fmt.Sscanf(cr, "bytes %d-%d/%d", &rs, &re, &rt); perr == nil && rt > 0 {
					if rs != written {
						resp2.Body.Close()
						return fmt.Errorf("uploadg range mismatch: server started at %d, wrote %d", rs, written)
					}
					total = rt
				}
			}
		} else if total < 0 {
			if cl := resp2.Header.Get("Content-Length"); cl != "" {
				if n, perr := strconv.ParseInt(cl, 10, 64); perr == nil && n > 0 {
					total = written + n
				}
			}
		}
		if resp2.StatusCode == 200 && written > 0 {
			// Server ignored Range: restart the body from zero.
			if _, serr := f.Seek(0, io.SeekStart); serr != nil {
				resp2.Body.Close()
				return serr
			}
			if terr := f.Truncate(0); terr != nil {
				resp2.Body.Close()
				return terr
			}
			written = 0
			total = -1
			if cl := resp2.Header.Get("Content-Length"); cl != "" {
				if n, perr := strconv.ParseInt(cl, 10, 64); perr == nil && n > 0 {
					total = n
				}
			}
		}
		pr := &progressReader{r: resp2.Body, total: total, label: "Uploadg", logf: logf, last: time.Now(), start: time.Now()}
		pr.done = written
		n, copyErr := io.Copy(f, pr)
		resp2.Body.Close()
		written += n
		if copyErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("uploadg download stream: %w", copyErr)
		}
		if total > 0 {
			if written >= total {
				break
			}
			if n == 0 {
				return fmt.Errorf("uploadg download stalled at %d/%d bytes", written, total)
			}
			continue // request the remaining bytes with Range
		}
		// No length metadata at all: a single 200 body is the best we can do.
		if resp2.StatusCode == 200 {
			break
		}
		return fmt.Errorf("uploadg download: 206 response without a total size")
	}
	if total > 0 && written != total {
		return fmt.Errorf("uploadg download incomplete: wrote %d of %d bytes", written, total)
	}
	return f.Close()
}

// ── SibSoft master downloads (FreeDL) ──────────────────────────────────────
//
// FreeDL (freedl.ink) is a SibSoft XFileSharing site. Free downloads work
// through a form: GET the share page → POST
// op=download2 + id + rand → either a direct media response or a second
// page that requires a wait + reCAPTCHA. When the site asks for reCAPTCHA
// the downloader returns a clear permanent error so the caller skips to the
// next master host instead of hanging.

var (
	sibsoftInputRe  = regexp.MustCompile(`(?is)<input[^>]*name=["']([^"']+)["'][^>]*value=["']([^"']*)["']`)
	sibsoftInputRe2 = regexp.MustCompile(`(?is)<input[^>]*value=["']([^"']*)["'][^>]*name=["']([^"']+)["']`)
	sibsoftDirectRe = regexp.MustCompile(`(?i)href=["'](https?://[^"']+\.(?:mp4|mkv|webm|mov|avi)(?:\?[^"']*)?|https?://[^"']*dl[^"']*cgi[^"']*)["']`)
)

func sibsoftParseInputs(html []byte) map[string]string {
	vals := map[string]string{}
	for _, m := range sibsoftInputRe.FindAllSubmatch(html, -1) {
		vals[string(m[1])] = string(m[2])
	}
	for _, m := range sibsoftInputRe2.FindAllSubmatch(html, -1) {
		if _, ok := vals[string(m[2])]; !ok {
			vals[string(m[2])] = string(m[1])
		}
	}
	return vals
}

// downloadFreeDL pulls a master copy from freedl.ink via the shared SibSoft
// flow (10 GB per-file cap; retired from the active master tier 2026-12-16).
func downloadFreeDL(ctx context.Context, pageURL, dest string, logf func(string, ...any)) error {
	return downloadSibSoft(ctx, "https://freedl.ink/", pageURL, dest, "FreeDL", logf)
}

// downloadSibSoft is the shared SibSoft XFileSharing free-download flow used
// by the FreeDL master host. siteBase is only used for the initial Referer;
// pageURL is the file page (host/<code>.html). The client dials through DoH
// for networks whose local DNS blackholes this host family.
func downloadSibSoft(ctx context.Context, siteBase, pageURL, dest, label string, logf func(string, ...any)) error {
	pageURL = strings.TrimSpace(pageURL)
	if !strings.HasPrefix(pageURL, "http") {
		return fmt.Errorf("%s: unrecognized link %s", strings.ToLower(label), pageURL)
	}
	jar, _ := cookiejar.New(nil)
	client := &http.Client{
		Jar:     jar,
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			DialContext: uploader.DohDialContext,
		},
	}
	ua := map[string]string{
		"User-Agent": browserUA,
		"Accept":     "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
		"Referer":    siteBase,
	}
	resp, html, err := func() (*http.Response, []byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, pageURL, nil)
		if err != nil {
			return nil, nil, err
		}
		for k, v := range ua {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, nil, err
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		return resp, b, nil
	}()
	if err != nil {
		return fmt.Errorf("%s page: %w", strings.ToLower(label), err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s page HTTP %d", strings.ToLower(label), resp.StatusCode)
	}
	// Hosts redirect their file pages to mirror domains (freedl.ink →
	// frdl.hk). The download form lives on the FINAL url, so POST there.
	pageURL = resp.Request.URL.String()
	vals := sibsoftParseInputs(html)
	if vals["id"] == "" {
		return fmt.Errorf("%s page has no download form", strings.ToLower(label))
	}
	if vals["rand"] == "" {
		// FreeDL fills rand/hash via JS after its createAds ad-gate call —
		// an anti-bot design a plain HTTP client cannot pass.
		return fmt.Errorf("%s download form is JS-populated (anti-bot gate) — not machine-downloadable", label)
	}
	form := url.Values{}
	form.Set("op", "download2")
	form.Set("id", vals["id"])
	form.Set("rand", vals["rand"])
	form.Set("referer", pageURL)
	form.Set("method_free", "")
	form.Set("method_premium", "")
	form.Set("adblock_detected", "0")

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, pageURL, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	for k, v := range ua {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Referer", pageURL)
	dlClient := &http.Client{
		Jar:     jar,
		Timeout: 0,
		Transport: &http.Transport{
			DialContext: uploader.DohDialContext,
		},
	}
	dresp, err := dlClient.Do(req)
	if err != nil {
		return fmt.Errorf("%s post: %w", strings.ToLower(label), err)
	}
	defer dresp.Body.Close()
	ct := strings.ToLower(dresp.Header.Get("Content-Type"))
	cd := strings.ToLower(dresp.Header.Get("Content-Disposition"))
	if dresp.StatusCode == 200 && (strings.Contains(cd, "attachment") || strings.HasPrefix(ct, "video/") || strings.Contains(ct, "octet-stream")) {
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return err
		}
		if err := writeStreamToFile(dresp.Body, dest); err != nil {
			return fmt.Errorf("%s stream: %w", strings.ToLower(label), err)
		}
		logf("processing: %s download complete (%s)", label, ct)
		return nil
	}
	if dresp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(dresp.Body, 4096))
		return fmt.Errorf("%s download HTTP %d: %s", strings.ToLower(label), dresp.StatusCode, snippet(b))
	}
	body, _ := io.ReadAll(io.LimitReader(dresp.Body, 2<<20))
	lower := strings.ToLower(string(body))
	if strings.Contains(lower, "g-recaptcha") || strings.Contains(lower, "wrong captcha") ||
		strings.Contains(lower, "recaptcha") || strings.Contains(lower, "hcaptcha") {
		return fmt.Errorf("%s requires reCAPTCHA for free downloads — not machine-downloadable (use the Uploadg master)", label)
	}
	if m := sibsoftDirectRe.FindSubmatch(body); len(m) >= 2 {
		direct := strings.ReplaceAll(string(m[1]), "&amp;", "&")
		logf("processing: %s direct link found, downloading", label)
		return resumableStream(ctx, &http.Client{Jar: jar, Timeout: 0}, direct, dest, map[string]string{
			"User-Agent": browserUA,
			"Referer":    pageURL,
		}, logf, label)
	}
	return fmt.Errorf("%s: download page did not yield a file or direct link", strings.ToLower(label))
}

// streamToFile downloads url into dest with optional extra headers.
func streamToFile(ctx context.Context, rawURL, dest string, headers map[string]string) error {
	client := &http.Client{Timeout: 0}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 206 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("download HTTP %d: %s", resp.StatusCode, snippet(b))
	}
	return writeStreamToFile(resp.Body, dest)
}

func writeStreamToFile(r io.Reader, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		os.Remove(dest)
		return err
	}
	return f.Close()
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
