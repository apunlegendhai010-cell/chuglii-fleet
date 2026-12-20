package uploader

import "testing"

// TestUploadgTokenParsingAndRotation pins the multi-account plumbing: tokens
// are parsed from a comma list, uploads rotate across accounts, an auth
// failure rotates to the next token, and the download leg ALSO sees legacy
// accounts (a master is only downloadable by the account that uploaded it).
func TestUploadgTokenParsingAndRotation(t *testing.T) {
	t.Setenv("UPLOADG_TOKEN", "800|aaa, 801|bbb ,802|ccc")
	t.Setenv("UPLOADG_TOKENS", "")
	t.Setenv("UPLOADG_LEGACY_TOKEN", "779|old")
	t.Setenv("UPLOADG_LEGACY_TOKENS", "")

	toks := UploadgTokens()
	if len(toks) != 3 || toks[0] != "800|aaa" || toks[2] != "802|ccc" {
		t.Fatalf("UploadgTokens() = %v", toks)
	}
	if UploadgTokenCount() != 3 || !UploadgTokenConfigured() {
		t.Fatal("count/configured wrong")
	}
	dl := UploadgDownloadTokens()
	if len(dl) != 4 || dl[3] != "779|old" {
		t.Fatalf("UploadgDownloadTokens() = %v, want 3 upload tokens + legacy", dl)
	}

	u := NewUploadgUploader("800|aaa,801|bbb")
	first := u.rotateUploadToken()
	if first == "" {
		t.Fatal("rotateUploadToken must return the pinned token")
	}
	second := u.rotateUploadToken()
	if second == first {
		t.Fatal("rotateUploadToken must move to the next account")
	}
	next, ok := u.nextToken(second)
	if !ok || next == second {
		t.Fatalf("nextToken(%q) = %q, %v — must rotate to the other account", second, next, ok)
	}
	if next != first {
		t.Fatalf("nextToken wrapped to %q, want %q (two accounts)", next, first)
	}

	// A single token ring never rotates.
	single := NewUploadgUploader("800|only")
	if tok := single.rotateUploadToken(); tok != "800|only" {
		t.Fatalf("single ring returned %q", tok)
	}
	if _, ok := single.nextToken("800|only"); ok {
		t.Fatal("a single-token ring must not report another token")
	}
}
