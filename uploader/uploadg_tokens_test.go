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
	if u.token == "" {
		t.Fatal("no active token")
	}
	first := u.token
	u.rotateUploadToken()
	if u.token == first {
		t.Fatal("rotateUploadToken must move to the next account")
	}
	second := u.token
	if !u.rotateToken() {
		t.Fatal("rotateToken must report a rotation with 2 tokens")
	}
	if u.token == second {
		t.Fatal("rotateToken must change the active token")
	}

	// A single token ring never rotates.
	single := NewUploadgUploader("800|only")
	if single.rotateToken() {
		t.Fatal("a single-token ring must not rotate")
	}
}
