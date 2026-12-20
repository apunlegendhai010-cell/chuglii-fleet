package uploader

import (
	"os"
	"strings"
)

// UploadgTokens returns the configured Uploadg API tokens in order.
//
// Each token is the "id|secret" string from uploadg.com/account-settings.
// Multiple tokens (comma-separated, in UPLOADG_TOKENS or UPLOADG_TOKEN) mean
// multiple Uploadg ACCOUNTS: the daily API download limit is per account, so
// the fleet's read allowance scales with the number of tokens — and each
// account has its own 10 GB pending-upload buffer, which is why uploads also
// spread across them.
func UploadgTokens() []string {
	raw := strings.TrimSpace(os.Getenv("UPLOADG_TOKENS"))
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("UPLOADG_TOKEN"))
	}
	if raw == "" {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	for _, t := range strings.Split(raw, ",") {
		t = strings.TrimSpace(t)
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	return out
}

// UploadgTokenConfigured reports whether at least one Uploadg token is set.
func UploadgTokenConfigured() bool { return len(UploadgTokens()) > 0 }

// UploadgTokenCount reports how many Uploadg accounts are configured.
func UploadgTokenCount() int { return len(UploadgTokens()) }

// UploadgDownloadTokens returns every token the download leg may use: the
// active upload tokens first, then any LEGACY account tokens listed in
// UPLOADG_LEGACY_TOKENS (comma-separated).
//
// Why legacy accounts matter: a master is only downloadable by the account
// that uploaded it (the /file-entries listing is per account). Recordings
// archived before a token rotation live in the old account, so dropping its
// token would make the whole backlog unreadable — the new tokens are for
// uploads, the old one stays for reading what it owns.
func UploadgDownloadTokens() []string {
	out := append([]string{}, UploadgTokens()...)
	seen := map[string]bool{}
	for _, t := range out {
		seen[t] = true
	}
	raw := strings.TrimSpace(os.Getenv("UPLOADG_LEGACY_TOKENS"))
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("UPLOADG_LEGACY_TOKEN"))
	}
	for _, t := range strings.Split(raw, ",") {
		t = strings.TrimSpace(t)
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	return out
}
