package processnode

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
)

func TestNormalizeOutputName(t *testing.T) {
	cases := map[string]string{
		"user_2026-12-16_07-22-55.mp4":            "user_2026-12-16_07-22-55.mp4",
		"user_2026-12-16_07-22-55.mp4.merged.mp4": "user_2026-12-16_07-22-55.mp4",
		"user_2026-12-16_07-22-55.mp4.merged":     "user_2026-12-16_07-22-55.mp4",
		"user_2026-12-16.mkv":                     "user_2026-12-16.mp4",
		"a.mp4.merged.mp4.merged.mp4":             "a.mp4",
	}
	for in, want := range cases {
		if got := normalizeOutputName(in); got != want {
			t.Errorf("normalizeOutputName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCacheFilePathStablePerHash(t *testing.T) {
	cfg := &Config{WorkDir: `D:\videos`}
	j1 := &database.ProcessingJob{Filename: "a.mp4", FileHash: "abcdef0123456789"}
	j2 := &database.ProcessingJob{Filename: "b.mp4", FileHash: "abcdef0123456789"}
	p1 := cacheFilePath(cfg, j1)
	p2 := cacheFilePath(cfg, j2)
	if p1 != p2 {
		t.Fatalf("same file_hash should map to same cache path: %s vs %s", p1, p2)
	}
	if !strings.Contains(p1, "cache") || !strings.HasSuffix(p1, ".mp4") {
		t.Fatalf("unexpected cache path %q", p1)
	}
	j3 := &database.ProcessingJob{Filename: "weird name?.mp4"}
	if p3 := cacheFilePath(cfg, j3); strings.ContainsAny(p3, "? ") {
		t.Fatalf("cache path not sanitized: %q", p3)
	}
}

func TestSibSoftParseInputs(t *testing.T) {
	html := []byte(`<form method="POST" action=""><input type="hidden" name="op" value="download2"><input type="hidden" name="id" value="abc12345"><input type="hidden" name="rand" value="rndval"><input value="x" name="referer"></form>`)
	v := sibsoftParseInputs(html)
	if v["op"] != "download2" || v["id"] != "abc12345" || v["rand"] != "rndval" || v["referer"] != "x" {
		t.Fatalf("unexpected parsed inputs: %#v", v)
	}
}

func TestIsPermanentDownloadError(t *testing.T) {
	if !isPermanentDownloadError(errString("provider requires reCAPTCHA for free downloads")) {
		t.Fatal("reCAPTCHA error should be permanent")
	}
	if isPermanentDownloadError(errString("context canceled")) {
		t.Fatal("canceled should not be permanent")
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func TestPruneCacheSkipsActiveFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{WorkDir: dir}
	if err := os.MkdirAll(cfg.cacheDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	active := filepath.Join(cfg.cacheDir(), "active.mp4")
	idle := filepath.Join(cfg.cacheDir(), "idle.mp4")
	if err := os.WriteFile(active, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idle, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Make the active file the oldest: without the active guard it would be
	// evicted first.
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(active, old, old); err != nil {
		t.Fatal(err)
	}
	acquireActiveCache(active)
	defer releaseActiveCache(active)
	pruneCacheWithLimit(cfg, 10)
	if _, err := os.Stat(active); err != nil {
		t.Fatalf("active cache file was pruned: %v", err)
	}
	if _, err := os.Stat(idle); !os.IsNotExist(err) {
		t.Fatalf("idle cache file should have been pruned, stat err=%v", err)
	}
}

// TestPlaybackLinksFromJournalExcludesMastersAndFailures guards the
// publish-from-journal fast path: only successful, non-master (site-facing)
// links may be republished, otherwise the uploader's archive hosts would leak
// into the site player.
func TestPlaybackLinksFromJournalExcludesMastersAndFailures(t *testing.T) {
	entries := []database.UploadJournal{
		{Host: "Vidara", Status: "success", Link: "https://vidara.so/e/a"},
		{Host: "GoFile", Status: "success", Link: "https://gofile.io/d/b"},
		{Host: "Uploadg", Status: "success", Link: "https://uploadg.com/drive/s/c"},
		{Host: "Origrid", Status: "success", Link: "https://origrid.com/d"},
		{Host: "Uqload", Status: "failed", Link: ""},
		{Host: "Vidara", Status: "success", Link: "https://vidara.so/e/dup"},
	}
	got := playbackLinksFromJournal(entries)
	if len(got) != 2 {
		t.Fatalf("want 2 playback links, got %d (%v)", len(got), got)
	}
	if _, ok := got["Uploadg"]; ok {
		t.Error("master-archive host Uploadg must never become a playback link")
	}
	if _, ok := got["Origrid"]; ok {
		t.Error("legacy master host Origrid must never become a playback link")
	}
	if got["Vidara"] != "https://vidara.so/e/a" {
		t.Errorf("first link per host must win, got %q", got["Vidara"])
	}
}

// TestFanoutPublishMinHostsIsReachable pins the threshold below a realistic
// full fan-out so the fast path can actually trigger.
func TestFanoutPublishMinHostsIsReachable(t *testing.T) {
	if fanoutPublishMinHosts < 4 || fanoutPublishMinHosts > 8 {
		t.Fatalf("fanoutPublishMinHosts = %d, want between 4 and 8", fanoutPublishMinHosts)
	}
}

// TestMewPocketCleanupPlan pins the lifecycle of the transfer copy: it is
// deleted after the fan-out, but a copy that is the ONLY master must be promoted
// to the permanent archive first — deleting it outright loses the recording.
func TestMewPocketCleanupPlan(t *testing.T) {
	journal := func(entries ...[2]string) []database.UploadJournal {
		out := make([]database.UploadJournal, 0, len(entries))
		for _, e := range entries {
			out = append(out, database.UploadJournal{Host: e[0], Status: e[1], Link: "https://mew-pocket.de5.net/files/abc123.mp4"})
		}
		return out
	}

	// MewPocket + Uploadg: a real master exists, so nothing has to be promoted.
	name, sole := mewPocketCleanupPlan(journal(
		[2]string{"Uploadg", "success"},
		[2]string{"MewPocket", "success"},
	))
	if name != "abc123.mp4" || sole {
		t.Fatalf("with a permanent Uploadg copy: got (%q, sole=%v), want (abc123.mp4, sole=false)", name, sole)
	}

	// MewPocket only: it IS the sole master — the caller must promote it before
	// deleting, otherwise the full chain freezes. This is the 2026-12-19 bug.
	name, sole = mewPocketCleanupPlan(journal([2]string{"MewPocket", "success"}))
	if name != "abc123.mp4" || !sole {
		t.Fatalf("a MewPocket-only master must be flagged sole, got (%q, sole=%v)", name, sole)
	}

	// No MewPocket copy at all: nothing to do.
	if name, _ = mewPocketCleanupPlan(journal([2]string{"Uploadg", "success"})); name != "" {
		t.Fatalf("without a MewPocket copy nothing must happen, got %q", name)
	}

	// A failed MewPocket row is not a copy.
	if name, _ = mewPocketCleanupPlan(journal(
		[2]string{"Uploadg", "success"},
		[2]string{"MewPocket", "failed"},
	)); name != "" {
		t.Fatalf("a failed MewPocket row must not trigger a delete, got %q", name)
	}

	// Non-video assets (thumbnails, sprites, animated WEBP previews) must never
	// be selected for deletion even if they somehow appear in the journal.
	for _, asset := range []string{
		"https://mew-pocket.de5.net/files/thumb.jpg",
		"https://mew-pocket.de5.net/files/sprite.png",
		"https://mew-pocket.de5.net/files/preview.webp",
	} {
		entries := []database.UploadJournal{
			{Host: "Uploadg", Status: "success", Link: "https://uploadg.com/drive/s/abc"},
			{Host: "MewPocket", Status: "success", Link: asset},
		}
		if name, _ = mewPocketCleanupPlan(entries); name != "" {
			t.Fatalf("non-video asset %q must never be deleted, got %q", asset, name)
		}
	}
}

// TestPromotionKeepsMasterOnFailure pins the rule that matters: if the master
// cannot be moved into the permanent archive, the MewPocket copy stays. A
// recording with eight playback links and no master cannot be re-distributed.
func TestPromotionKeepsMasterOnFailure(t *testing.T) {
	dir := t.TempDir()

	// No UPLOADG_TOKEN in this environment: promotion must decline, not panic.
	t.Setenv("UPLOADG_TOKEN", "")
	if promoteSoleMasterToUploadg(&database.ProcessingJob{FileHash: "h", Filename: "f.mp4"}, filepath.Join(dir, "missing.mp4"), func(string, ...any) {}, func(string, ...any) {}) {
		t.Fatal("without a token the promotion must decline")
	}

	// Token present but no local file: still decline, never delete.
	t.Setenv("UPLOADG_TOKEN", "fake")
	if promoteSoleMasterToUploadg(&database.ProcessingJob{FileHash: "h", Filename: "f.mp4"}, filepath.Join(dir, "missing.mp4"), func(string, ...any) {}, func(string, ...any) {}) {
		t.Fatal("without a local master the promotion must decline")
	}

	// A zero-byte cache file is not a master either.
	empty := filepath.Join(dir, "empty.mp4")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if promoteSoleMasterToUploadg(&database.ProcessingJob{FileHash: "h", Filename: "f.mp4"}, empty, func(string, ...any) {}, func(string, ...any) {}) {
		t.Fatal("an empty file must not be promoted")
	}
}

// TestCleanupSkipsWhenDisabled: MEWPOCKET_DELETE_AFTER_FANOUT=0 leaves the copy.
func TestCleanupSkipsWhenDisabled(t *testing.T) {
	t.Setenv("MEWPOCKET_DELETE_AFTER_FANOUT", "0")
	// Nothing to assert beyond "does not delete / does not panic": the journal
	// lookup needs a database, so an early return is the only safe behaviour.
	cleanupMewPocketMaster(&database.ProcessingJob{FileHash: "h", Filename: "f.mp4"}, "", func(string, ...any) {}, func(string, ...any) {})
}

// TestGoFileContentID pins the id extraction from a resolved GoFile direct link
// (the delete endpoint needs the content id, not the URL).
func TestGoFileContentID(t *testing.T) {
	cases := map[string]string{
		"https://store-eu-par-25.gofile.io/download/web/ca348f2f-dbc6-41fa-bda5-8a887c8fc230/probe.bin": "ca348f2f-dbc6-41fa-bda5-8a887c8fc230",
		"https://store-eu-par-25.gofile.io/download/web/abc123/clip.mp4?token=x":                        "abc123",
		"https://example.com/whatever.mp4":                                                              "",
	}
	for link, want := range cases {
		if got := goFileContentID(link); got != want {
			t.Fatalf("goFileContentID(%q) = %q, want %q", link, got, want)
		}
	}
}
