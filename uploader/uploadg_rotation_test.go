package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestUploadgUploadRotatesOnAuthRejectionAndPinsToken pins the two behaviours
// the multi-account uploader depends on:
//   - a rejected credential (401) rotates to the next account and the upload
//     finishes with that account, and
//   - every request of ONE upload (POST /uploads and the shareable-link call)
//     uses the SAME token — the upload used to read a mutable field, so a
//     concurrent upload's rotation could switch the account between the two
//     calls and the shareable link was requested from the wrong account.
func TestUploadgUploadRotatesOnAuthRejectionAndPinsToken(t *testing.T) {
	payload := []byte("uploadg-rotation-test")
	sum := sha256.Sum256(payload)
	checksum := hex.EncodeToString(sum[:])

	var mu sync.Mutex
	var uploadTokens, linkTokens []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		switch {
		case r.URL.Path == "/uploads":
			mu.Lock()
			uploadTokens = append(uploadTokens, auth)
			mu.Unlock()
			if auth == "800|dead" {
				http.Error(w, `{"message":"Unauthenticated"}`, http.StatusUnauthorized)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{
				"fileEntry": map[string]any{"id": 7, "checksum": checksum},
			})
		case strings.HasSuffix(r.URL.Path, "/shareable-link"):
			mu.Lock()
			linkTokens = append(linkTokens, auth)
			mu.Unlock()
			if auth == "800|dead" {
				http.Error(w, `{"message":"Unauthenticated"}`, http.StatusUnauthorized)
				return
			}
			json.NewEncoder(w).Encode(map[string]any{
				"link": map[string]any{"hash": "abc123", "expires_at": nil},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	old := uploadgAPIBase
	uploadgAPIBase = srv.URL
	defer func() { uploadgAPIBase = old }()

	dir := t.TempDir()
	path := filepath.Join(dir, "master.mp4")
	if err := os.WriteFile(path, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewUploadgUploader("800|dead,801|live")
	link, err := u.Upload(path)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link == "" || link != "https://uploadg.com/drive/s/abc123" {
		t.Fatalf("link = %q", link)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(uploadTokens) == 0 {
		t.Fatal("no upload calls")
	}
	if len(linkTokens) != 1 || linkTokens[0] != "801|live" {
		t.Fatalf("shareable-link token = %v, want the account that accepted the upload", linkTokens)
	}
	// Whichever token the round-robin started on, the upload must have ENDED on
	// the live account — and never used the dead account for the link call.
	if uploadTokens[len(uploadTokens)-1] != "801|live" {
		t.Fatalf("upload attempts = %v, want the last one on 801|live", uploadTokens)
	}
}

// TestUploadgAuthRejectedErrorIsClassified guards the rotation trigger: the
// uploader's own 401/403 message must match isUploadAuthError, otherwise a
// dead account would never rotate.
func TestUploadgAuthRejectedErrorIsClassified(t *testing.T) {
	cases := []string{
		"upload file: uploadg: credentials rejected (HTTP 401)",
		"uploadg: credentials rejected (HTTP 403)",
		"uploadg: credentials rejected (HTTP 401) on shareable link",
	}
	for _, c := range cases {
		if !isUploadAuthError(fmt.Errorf("%s", c)) {
			t.Fatalf("isUploadAuthError(%q) = false — rotation would never fire", c)
		}
	}
}
