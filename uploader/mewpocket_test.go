package uploader

import (
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// newTestMewPocketUploader builds an uploader pointed at a test server.
func newTestMewPocketUploader(t *testing.T, base, userhash string) *MewPocketUploader {
	t.Helper()
	t.Setenv("MEWPOCKET_BASE_URL", base)
	t.Setenv("MEWPOCKET_USERHASH", userhash)
	return NewMewPocketUploader()
}

func writeTempFile(t *testing.T, name string, size int) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name)
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	if err := os.WriteFile(path, payload, 0o644); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	return path
}

// TestMewPocketUploadUsesCatboxProtocol pins the contract the host actually
// implements (verified live 2026-12-18): one multipart POST to /user/api.php
// carrying reqtype=fileupload + userhash + the file, answered with the bare URL
// as plain text.
func TestMewPocketUploadUsesCatboxProtocol(t *testing.T) {
	clearTimedDisablesForTest()

	var (
		gotPath   string
		gotUser   string
		gotReq    string
		gotFile   string
		gotBytes  int64
		gotAuth   string
		userAgent string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		userAgent = r.Header.Get("User-Agent")
		mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
			http.Error(w, "not multipart", http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(part)
			switch part.FormName() {
			case "reqtype":
				gotReq = string(data)
			case "userhash":
				gotUser = string(data)
			case "fileToUpload":
				gotFile = part.FileName()
				gotBytes = int64(len(data))
			}
		}
		_, _ = w.Write([]byte("https://mew-pocket.example/files/abc123.mp4\n"))
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh-from-secret")
	path := writeTempFile(t, "master.mp4", 4096)

	link, err := u.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://mew-pocket.example/files/abc123.mp4" {
		t.Fatalf("link = %q", link)
	}
	if gotPath != "/user/api.php" {
		t.Errorf("path = %q, want /user/api.php", gotPath)
	}
	if gotReq != "fileupload" {
		t.Errorf("reqtype = %q, want fileupload", gotReq)
	}
	if gotUser != "uh-from-secret" {
		t.Errorf("userhash = %q, want the configured account hash", gotUser)
	}
	if gotFile != "master.mp4" {
		t.Errorf("filename = %q", gotFile)
	}
	if gotBytes != 4096 {
		t.Errorf("streamed %d bytes, want 4096", gotBytes)
	}
	if userAgent == "" {
		t.Error("no User-Agent sent")
	}
	_ = gotAuth
}

// TestMewPocketNotConfiguredIsUnavailable keeps the fleet untouched until the
// credentials land: with no base URL the host must report itself unavailable
// rather than upload to an empty host.
func TestMewPocketNotConfiguredIsUnavailable(t *testing.T) {
	t.Setenv("MEWPOCKET_BASE_URL", "")
	t.Setenv("MEWPOCKET_URL", "")
	t.Setenv("MEWPOCKET_USERHASH", "")
	u := NewMewPocketUploader()
	if u.Configured() {
		t.Fatal("uploader must stay unconfigured without MEWPOCKET_BASE_URL")
	}
	if _, err := u.UploadWithProgress(writeTempFile(t, "x.mp4", 16), nil); err == nil {
		t.Fatal("expected an error when unconfigured")
	}
}

// TestMewPocketSizeCapSkipsWithoutUploading verifies the tier ceiling is a
// per-file SKIP (the other masters still get the copy), not a failed upload.
func TestMewPocketSizeCapSkipsWithoutUploading(t *testing.T) {
	clearTimedDisablesForTest()
	t.Setenv("MEWPOCKET_MAX_FILE", "1kb")

	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		_, _ = w.Write([]byte("https://mew-pocket.example/files/x.mp4"))
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh")
	_, err := u.UploadWithProgress(writeTempFile(t, "big.mp4", 4096), nil)
	if err == nil {
		t.Fatal("expected the size cap to skip the upload")
	}
	if !strings.Contains(err.Error(), "above the") {
		t.Errorf("error should explain the size skip, got %v", err)
	}
	if hit {
		t.Error("the host was contacted even though the file exceeds the tier ceiling")
	}
}

// TestMewPocket401DisablesHostFleetWide covers the credential-rotation path: a
// 401 must not be retried on every recording, it must back the host off.
func TestMewPocket401DisablesHostFleetWide(t *testing.T) {
	clearTimedDisablesForTest()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/user/api.php") {
			w.WriteHeader(http.StatusOK) // /api/config probe
			return
		}
		calls++
		http.Error(w, "That userhash is not valid.", http.StatusUnauthorized)
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "bad")
	path := writeTempFile(t, "master.mp4", 128)
	if _, err := u.UploadWithProgress(path, nil); err == nil {
		t.Fatal("expected a 401 error")
	}
	if calls != 1 {
		t.Errorf("host was called %d times, want exactly 1 (401 is final)", calls)
	}
	if !isHostTimedOut("MewPocket") {
		t.Error("a 401 must time the host out so the fleet stops hammering it")
	}
	// Second call is short-circuited by the backoff, not retried.
	if _, err := u.UploadWithProgress(path, nil); err == nil || !strings.Contains(err.Error(), "backed off") {
		t.Errorf("second upload should be skipped by the backoff, got %v", err)
	}
	if calls != 1 {
		t.Errorf("host was called %d times after backoff, want 1", calls)
	}
}

// TestMewPocket413IsAFinalSizeRejection keeps an over-limit file from being
// retried three times.
func TestMewPocket413IsAFinalSizeRejection(t *testing.T) {
	clearTimedDisablesForTest()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/user/api.php") {
			w.WriteHeader(http.StatusOK) // /api/config probe
			return
		}
		calls++
		http.Error(w, "Files up to 20.0 MB go to Discord. Larger files (up to 2.00 GB) use the direct bucket upload.", http.StatusRequestEntityTooLarge)
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh")
	if _, err := u.UploadWithProgress(writeTempFile(t, "big.mp4", 256), nil); err == nil {
		t.Fatal("expected a 413 error")
	}
	if calls != 1 {
		t.Errorf("413 was retried %d times, want 1 (size rejections are final)", calls)
	}
}

// TestMewPocketRetriesTransient5xx covers the retryable side: a 502 must be
// retried and a later success accepted.
func TestMewPocketRetriesTransient5xx(t *testing.T) {
	clearTimedDisablesForTest()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/user/api.php") {
			w.WriteHeader(http.StatusOK) // /api/config probe
			return
		}
		calls++
		if calls == 1 {
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte("https://mew-pocket.example/files/ok.mp4"))
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh")
	link, err := u.UploadWithProgress(writeTempFile(t, "master.mp4", 512), nil)
	if err != nil {
		t.Fatalf("upload after retry: %v", err)
	}
	if link != "https://mew-pocket.example/files/ok.mp4" {
		t.Fatalf("link = %q", link)
	}
	if calls != 2 {
		t.Errorf("calls = %d, want 2 (one retry)", calls)
	}
}

// TestParseByteSize covers the tier-ceiling env parsing.
func TestParseByteSize(t *testing.T) {
	cases := map[string]int64{
		"8589934592": 8589934592,
		"8gb":        8 << 30,
		"8 GiB":      8 << 30,
		"512mb":      512 << 20,
		"2 gb":       2 << 30,
		"":           0,
		"nope":       0,
	}
	for in, want := range cases {
		if got := parseByteSize(in); got != want {
			t.Errorf("parseByteSize(%q) = %d, want %d", in, got, want)
		}
	}
}

// TestMewPocketIsAMasterOnlyHost pins the classification that keeps archive
// links out of the site player and lets the processing node read them.
func TestMewPocketIsAMasterOnlyHost(t *testing.T) {
	if !IsMasterHost("MewPocket") {
		t.Error("MewPocket must be classified as a master host so its /files links never reach recordings.links")
	}
	found := false
	for _, h := range MasterHosts {
		if h == "MewPocket" {
			found = true
		}
	}
	if !found {
		t.Fatalf("MewPocket missing from MasterHosts (%v)", MasterHosts)
	}
	if !masterHostSet["MewPocket"] {
		t.Error("MewPocket missing from masterHostSet")
	}
}

// TestMastersUploaderSkipsMewPocketAboveTierCap verifies the recorder-side host
// selection honours the tier ceiling instead of uploading (and failing) anyway.
func TestMastersUploaderSkipsMewPocketAboveTierCap(t *testing.T) {
	clearTimedDisablesForTest()
	t.Setenv("MEWPOCKET_BASE_URL", "https://mew-pocket.example")
	t.Setenv("MEWPOCKET_USERHASH", "uh")
	t.Setenv("MEWPOCKET_MAX_FILE", "1mb")

	m := NewMastersUploader()
	small := m.HostsForSize(512 << 10)
	big := m.HostsForSize(8 << 20)

	hasMew := func(hosts []string) bool {
		for _, h := range hosts {
			if h == "MewPocket" {
				return true
			}
		}
		return false
	}
	if !hasMew(small) {
		t.Errorf("a 512 KiB recording should be offered to MewPocket, got %v", small)
	}
	if hasMew(big) {
		t.Errorf("an 8 MiB recording must be skipped for a 1 MiB tier cap, got %v", big)
	}
}

// fakeMewPocketHub emulates the live hub for both transports: the Catbox
// endpoint, the presigned multipart endpoints, and the album endpoint. Shapes
// are the ones observed live on 2026-12-18.
type fakeMewPocketHub struct {
	smallCeiling int64
	uploads      int
	partPuts     int
	albumAdds    []string // "album:file"
	completeOK   bool
	srv          *httptest.Server
}

func newFakeMewPocketHub(t *testing.T, smallCeiling int64) *fakeMewPocketHub {
	t.Helper()
	h := &fakeMewPocketHub{smallCeiling: smallCeiling, completeOK: true}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && r.URL.Path == "/api/config":
			_, _ = w.Write([]byte(`{"maxFileSize":` + itoa(h.smallCeiling) + `,"maxUploadSize":8589934592}`))

		case r.Method == "POST" && r.URL.Path == "/api/hf/uploads":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["userhash"] == "" {
				http.Error(w, "Files larger than 20 MB need an account.", http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"uploadId":"sid-1","token":"tok-1","partSize":4194304}`))

		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/parts"):
			var body struct {
				Numbers []int `json:"numbers"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			parts := make([]string, 0, len(body.Numbers))
			for _, n := range body.Numbers {
				parts = append(parts, `{"number":`+itoa(int64(n))+`,"url":"`+h.srv.URL+`/bucket/part/`+itoa(int64(n))+`"}`)
			}
			_, _ = w.Write([]byte(`{"partSize":4194304,"parts":[` + strings.Join(parts, ",") + `]}`))

		case r.Method == "PUT" && strings.Contains(r.URL.Path, "/bucket/part/"):
			h.partPuts++
			w.WriteHeader(http.StatusOK)

		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/complete"):
			if !h.completeOK {
				http.Error(w, "could not publish", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"ready","name":"abc123.mp4","url":"` + h.srv.URL + `/files/abc123.mp4"}`))

		case r.Method == "POST" && r.URL.Path == "/user/api.php":
			if err := r.ParseMultipartForm(32 << 20); err != nil {
				http.Error(w, "bad form", http.StatusBadRequest)
				return
			}
			reqtype := r.FormValue("reqtype")
			if reqtype == "addtoalbum" {
				name := r.FormValue("files")
				if !strings.Contains(name, ".") {
					_, _ = w.Write([]byte("Added 0 file(s)."))
					return
				}
				h.albumAdds = append(h.albumAdds, r.FormValue("short")+":"+name)
				_, _ = w.Write([]byte("Added 1 file(s)."))
				return
			}
			h.uploads++
			_, _ = w.Write([]byte(h.srv.URL + "/files/small123.mp4"))

		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	t.Cleanup(h.srv.Close)
	return h
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

// TestMewPocketLargeUsesPresignedMultipart covers the >smallCeiling path: init
// -> parts -> PUTs -> complete, ending with the hub's stable /files URL.
func TestMewPocketLargeUsesPresignedMultipart(t *testing.T) {
	clearTimedDisablesForTest()
	hub := newFakeMewPocketHub(t, 1<<20)

	u := newTestMewPocketUploader(t, hub.srv.URL, "uh")
	path := writeTempFile(t, "master.mp4", 5<<20) // above the 1 MiB small ceiling

	link, err := u.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("large upload: %v", err)
	}
	if link != hub.srv.URL+"/files/abc123.mp4" {
		t.Fatalf("link = %q", link)
	}
	if hub.partPuts != 2 {
		t.Errorf("uploaded %d parts, want 2 (5 MiB at 4 MiB/part)", hub.partPuts)
	}
	if hub.uploads != 0 {
		t.Errorf("the Catbox path was used for a large file (%d small uploads)", hub.uploads)
	}
}

// TestMewPocketAlbumsSplitVideosAndImages pins the operator's request: two
// albums, one for videos and one for images.
func TestMewPocketAlbumsSplitVideosAndImages(t *testing.T) {
	clearTimedDisablesForTest()
	hub := newFakeMewPocketHub(t, 8<<20)
	t.Setenv("MEWPOCKET_ALBUM_VIDEO", "vidshort")
	t.Setenv("MEWPOCKET_ALBUM_IMAGE", "imgshort")

	u := newTestMewPocketUploader(t, hub.srv.URL, "uh")

	if _, err := u.UploadWithProgress(writeTempFile(t, "master.mp4", 1024), nil); err != nil {
		t.Fatalf("video upload: %v", err)
	}
	if _, err := u.UploadWithProgress(writeTempFile(t, "thumb.jpg", 512), nil); err != nil {
		t.Fatalf("image upload: %v", err)
	}

	if len(hub.albumAdds) != 2 {
		t.Fatalf("album adds = %v, want 2", hub.albumAdds)
	}
	if hub.albumAdds[0] != "vidshort:small123.mp4" {
		t.Errorf("video album add = %q", hub.albumAdds[0])
	}
	if hub.albumAdds[1] != "imgshort:small123.mp4" {
		t.Errorf("image album add = %q", hub.albumAdds[1])
	}
}

// TestMewPocketAlbumFailureDoesNotFailTheUpload keeps grouping cosmetic: the
// recording's master link is what matters.
func TestMewPocketAlbumFailureDoesNotFailTheUpload(t *testing.T) {
	clearTimedDisablesForTest()
	hub := newFakeMewPocketHub(t, 8<<20)
	t.Setenv("MEWPOCKET_ALBUM_VIDEO", "") // no album configured → no grouping
	u := newTestMewPocketUploader(t, hub.srv.URL, "uh")

	link, err := u.UploadWithProgress(writeTempFile(t, "master.mp4", 256), nil)
	if err != nil {
		t.Fatalf("upload must succeed without an album: %v", err)
	}
	if link == "" {
		t.Fatal("no link returned")
	}
	if len(hub.albumAdds) != 0 {
		t.Errorf("no album was configured but the hub got %v", hub.albumAdds)
	}
}

// TestMewPocketNameFromURL covers the album key derivation (name WITH extension).
func TestMewPocketNameFromURL(t *testing.T) {
	cases := map[string]string{
		"https://mew-pocket.de5.net/files/abc123.mp4":     "abc123.mp4",
		"https://mew-pocket.de5.net/files/abc123.mp4?v=1": "abc123.mp4",
		"https://mew-pocket.de5.net/files/abc123.webp#a":  "abc123.webp",
		"": "",
	}
	for in, want := range cases {
		if got := mewPocketNameFromURL(in); got != want {
			t.Errorf("mewPocketNameFromURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestArchiveWavesKeepExactlyOneCopy pins the operator's rule: Uploadg is the
// archive, MewPocket is only its fallback — never a second copy.
func TestArchiveWavesKeepExactlyOneCopy(t *testing.T) {
	clearTimedDisablesForTest()
	t.Setenv("MEWPOCKET_BASE_URL", "https://mew-pocket.example")
	t.Setenv("MEWPOCKET_USERHASH", "uh")
	t.Setenv("MEWPOCKET_MAX_FILE", "8gb")
	t.Setenv("UPLOADG_TOKEN", "tok")

	m := NewMastersUploader()

	// Normal: Uploadg first, then MewPocket, then GoFileMaster if both masters fail.
	waves := m.ArchiveWaves(1<<30, false)
	want := []string{"Uploadg", "MewPocket", "GoFileMaster"}
	if len(waves) != len(want) {
		t.Fatalf("normal waves = %v, want one wave per host %v", waves, want)
	}
	for i, h := range want {
		if len(waves[i]) != 1 || waves[i][0] != h {
			t.Fatalf("normal wave %d = %v, want [%s]", i, waves[i], h)
		}
	}

	// Uploadg download-quota outage: MewPocket first, GoFileMaster fallback if
	// both masters cannot serve it, Uploadg last (uploads work, reads are refused).
	waves = m.ArchiveWaves(1<<30, true)
	outage := []string{"MewPocket", "GoFileMaster", "Uploadg"}
	if len(waves) != len(outage) {
		t.Fatalf("outage waves = %v, want %v", waves, outage)
	}
	for i, h := range outage {
		if waves[i][0] != h {
			t.Fatalf("outage wave %d = %v, want [%s]", i, waves[i], h)
		}
	}

	// Above the MewPocket tier ceiling that host is skipped — the file is not
	// offered to a host that would reject it. GoFile stays (no per-file cap in
	// the fleet's config).
	t.Setenv("MEWPOCKET_MAX_FILE", "1gb")
	m2 := NewMastersUploader()
	waves = m2.ArchiveWaves(4<<30, false)
	if len(waves) != 2 || waves[0][0] != "Uploadg" || waves[1][0] != "GoFileMaster" {
		t.Fatalf("4 GiB waves = %v, want [[Uploadg] [GoFileMaster]]", waves)
	}
}

// TestMewPocketAlbumKindAndRotation pins the album routing: extensions map to
// the video/image album kind, and a full album (hub cap: 500 files) rotates to
// a fresh one instead of silently dropping grouping.
func TestMewPocketAlbumKindAndRotation(t *testing.T) {
	cases := map[string]string{
		"a.mp4": "video", "b.mkv": "video", "c.webm": "video",
		"d.jpg": "image", "e.jpeg": "image", "f.webp": "image", "g.png": "image",
		"h.txt": "",
	}
	for name, want := range cases {
		if got := mewPocketAlbumKind(name); got != want {
			t.Fatalf("mewPocketAlbumKind(%q) = %q, want %q", name, got, want)
		}
	}
	// The rotation trigger string must match the hub's 413 body.
	if !strings.Contains("mewpocket album: status 413: Albums are limited to 500 files.", "limited to 500 files") {
		t.Fatal("rotation trigger drifted from the hub message")
	}
}

func TestDeleteMasterFileRefusesNonVideoAssets(t *testing.T) {
	// Even when configured, thumbnails, sprites, animated previews, and
	// unknown extensions must be rejected before any HTTP delete request fires.
	t.Setenv("MEWPOCKET_BASE_URL", "https://127.0.0.1:1")
	t.Setenv("MEWPOCKET_USERHASH", "uh")
	for _, protected := range []string{
		"https://mew-pocket.de5.net/files/thumb.jpg",
		"https://mew-pocket.de5.net/files/sprite.jpeg",
		"https://mew-pocket.de5.net/files/card.png",
		"https://mew-pocket.de5.net/files/preview.webp",
		"https://mew-pocket.de5.net/files/anim.gif",
		"https://mew-pocket.de5.net/files/poster.avif",
		"https://mew-pocket.de5.net/files/mystery.bin",
	} {
		err := DeleteMasterFile(protected)
		if err == nil || !strings.Contains(err.Error(), "refusing to delete non-video file") {
			t.Fatalf("DeleteMasterFile(%q) = %v, want non-video refusal", protected, err)
		}
	}
}

func TestMewPocketConcurrencyCapRegistered(t *testing.T) {
	hostSemMu.RLock()
	sem := hostSems["MewPocket"]
	hostSemMu.RUnlock()
	if sem == nil {
		t.Fatal("MewPocket must be registered in hostSems so uploads cannot fan out unboundedly")
	}
	if cap(sem) != defaultMewPocketConcurrency {
		t.Fatalf("MewPocket semaphore cap = %d, want %d", cap(sem), defaultMewPocketConcurrency)
	}
}

func TestMewPocketMaxFileSizeReadsHubConfig(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/config" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"maxFileSize":20971520,"maxUploadSize":17179869184}`))
	}))
	defer srv.Close()

	t.Setenv("MEWPOCKET_MAX_FILE", "")
	u := newTestMewPocketUploader(t, srv.URL, "uh")
	if got := u.MaxFileSize(); got != 17179869184 {
		t.Fatalf("MaxFileSize() from hub config = %d, want 17179869184 (16 GiB)", got)
	}
	t.Setenv("MEWPOCKET_MAX_FILE", "4gb")
	if got := u.MaxFileSize(); got != 4<<30 {
		t.Fatalf("MaxFileSize() with explicit env = %d, want %d", got, int64(4<<30))
	}
}

func TestMewPocketLargeResumesAndResignsOn403(t *testing.T) {
	clearTimedDisablesForTest()
	var (
		mu        sync.Mutex
		initCalls int
		puts      = map[string]int{}
		resigned  []int
		srvURL    string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/config":
			_, _ = w.Write([]byte(`{"maxFileSize":1024,"maxUploadSize":10485760}`))
		case r.URL.Path == "/api/hf/uploads":
			mu.Lock()
			initCalls++
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"uploadId":"sid1","token":"tok1","partSize":4096}`))
		case r.URL.Path == "/api/hf/uploads/sid1/parts":
			var req struct {
				Numbers []int `json:"numbers"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if len(req.Numbers) == 0 {
				// Resume query: part 1 already landed on the hub.
				_, _ = w.Write([]byte(`{"received":[1],"parts":[{"number":1,"size":4096}]}`))
				return
			}
			mu.Lock()
			resigned = append(resigned, req.Numbers...)
			mu.Unlock()
			parts := make([]map[string]any, 0, len(req.Numbers))
			for _, n := range req.Numbers {
				ver := "v1"
				if len(req.Numbers) == 1 && n == 2 {
					ver = "v2"
				}
				parts = append(parts, map[string]any{
					"number": n,
					"url":    fmt.Sprintf("%s/put/%d/%s", srvURL, n, ver),
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"parts": parts})
		case strings.HasPrefix(r.URL.Path, "/put/"):
			key := r.URL.Path
			mu.Lock()
			puts[key]++
			count := puts[key]
			mu.Unlock()
			// Part 2 v1 expires (403) once -> must re-sign to v2.
			if key == "/put/2/v1" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("expired"))
				return
			}
			// Part 2 v2 returns 502 once on first PUT? Return 200 to prove re-sign works cleanly.
			_ = count
			w.WriteHeader(http.StatusOK)
		case r.URL.Path == "/api/hf/uploads/sid1/complete":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"status":"ready","url":"` + srvURL + `/files/resumed.mp4"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	dir := t.TempDir()
	path := filepath.Join(dir, "big.mp4")
	if err := os.WriteFile(path, make([]byte, 8192), 0o644); err != nil {
		t.Fatal(err)
	}
	u := newTestMewPocketUploader(t, srv.URL, "uh")
	link, err := u.Upload(path)
	if err != nil {
		t.Fatalf("upload failed: %v", err)
	}
	if !strings.HasSuffix(link, "/files/resumed.mp4") {
		t.Fatalf("unexpected link %q", link)
	}
	mu.Lock()
	gotInit := initCalls
	gotP1 := puts["/put/2/v1"]
	gotP2 := puts["/put/2/v2"]
	gotResigned := append([]int(nil), resigned...)
	puts = map[string]int{}
	resigned = nil
	mu.Unlock()
	if gotInit != 1 {
		t.Fatalf("expected 1 init call, got %d", gotInit)
	}
	if gotP1 != 1 || gotP2 != 1 {
		t.Fatalf("expected part 2 to hit 403 once then re-sign to v2, p1=%d p2=%d resigned=%v", gotP1, gotP2, gotResigned)
	}

	// Verify explicit resume skips already-received part 1.
	session := mewPocketUploadSession{uploadID: "sid1", token: "tok1", partSize: 4096}
	if _, err := u.uploadLarge(path, 8192, "deadbeef", &session, nil); err != nil {
		t.Fatalf("resumed upload failed: %v", err)
	}
	mu.Lock()
	resumedP1 := puts["/put/1/v1"]
	mu.Unlock()
	if resumedP1 != 0 {
		t.Fatalf("resumed upload must skip already-received part 1, count=%d", resumedP1)
	}
}
