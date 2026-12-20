package processnode

import "testing"

// TestUploadgPerTokenQuotaCooldown pins the per-account cooldown bookkeeping
// that lets the downloader skip one exhausted account instead of the whole
// fleet, plus the earliest-token probe used when everything is cooling.
func TestUploadgPerTokenQuotaCooldown(t *testing.T) {
	clearUploadgTokenQuota("a|1")
	clearUploadgTokenQuota("b|2")
	defer clearUploadgTokenQuota("a|1")
	defer clearUploadgTokenQuota("b|2")

	if uploadgTokenCooling("a|1") {
		t.Fatal("fresh token must not be cooling")
	}
	markUploadgTokenQuota("a|1")
	if !uploadgTokenCooling("a|1") {
		t.Fatal("marked token must be cooling")
	}
	if uploadgTokenCooling("b|2") {
		t.Fatal("another account must stay usable")
	}
	markUploadgTokenQuota("b|2")
	if tok, ok := earliestCooldownToken([]string{"a|1", "b|2"}); !ok || (tok != "a|1" && tok != "b|2") {
		t.Fatalf("earliestCooldownToken = %q (ok=%v), want one of the cooling tokens", tok, ok)
	}
	clearUploadgTokenQuota("a|1")
	if uploadgTokenCooling("a|1") {
		t.Fatal("cleared token must be usable again")
	}
}
