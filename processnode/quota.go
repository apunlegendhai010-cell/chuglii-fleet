package processnode

import (
	"errors"
	"strings"
	"sync/atomic"
	"time"
)

// Uploadg enforces a DAILY download quota on the account's API token. When
// the quota is exhausted, every master download fails with
// `pat_download_limit_exceeded` (and the share-gate verify endpoint answers
// 429 "Too Many Attempts") until the provider resets the window.
//
// Observed live 2026-12-17: the quota ran out at ~14:06 UTC and the worker
// pool then burned 1,600+ failed requests across ~2.5 h — every queued job
// cycled its full 5 attempts against endpoints that were already
// rate-limiting us, growing the "Too Many Attempts" pressure while zero
// recordings could be processed. Uploads (recorder-side master archiving)
// are unaffected by the download quota, so the recording pipeline keeps
// producing masters; only node-6's download leg stalls.
//
// The breaker turns the outage into a fleet-visible cooldown: the worker
// loop pauses claiming, the failing job is released WITHOUT burning an
// attempt, one probe job every cooldown re-tests the quota, and the queue
// resumes automatically once the provider resets it.

var (
	// errUploadgQuotaExhausted is returned by the Uploadg download path when
	// the account's daily API download quota is gone (or the share gate is
	// 429ing alongside it). Matched by isUploadgQuotaError.
	errUploadgQuotaExhausted = errors.New("uploadg daily API download quota exhausted")

	uploadgQuotaUntil atomic.Value // time.Time — outage holds until
	lastQuotaAlert    atomic.Value // time.Time — last operator alert
)

const (
	// uploadgQuotaCooldown is how long the breaker pauses the queue after a
	// quota 429. When it lapses the workers claim jobs again as a probe; if
	// the quota is still gone the first failure re-arms the outage for
	// another cooldown. 30 min keeps wasted probes near zero while still
	// resuming within ~30 min of the provider's actual reset.
	uploadgQuotaCooldown = 30 * time.Minute
)

// noteUploadgQuotaOutage arms (or extends) the quota-outage cooldown.
// Returns the time until which claims are paused.
func noteUploadgQuotaOutage() time.Time {
	until := time.Now().Add(uploadgQuotaCooldown)
	if prev, ok := uploadgQuotaUntil.Load().(time.Time); ok && until.Before(prev) {
		return prev
	}
	uploadgQuotaUntil.Store(until)
	return until
}

// uploadgQuotaOutageActive reports whether the breaker currently pauses
// claiming, and until when.
func uploadgQuotaOutageActive() (time.Time, bool) {
	t, ok := uploadgQuotaUntil.Load().(time.Time)
	return t, ok && t.After(time.Now())
}

// clearUploadgQuotaOutage resets the local breaker once an Uploadg read succeeds
// so this node agrees with the cleared fleet state.
func clearUploadgQuotaOutage() {
	uploadgQuotaUntil.Store(time.Time{})
}

// isUploadgQuotaError reports whether err is the Uploadg daily download
// quota 429 (as opposed to a transient network/HTTP failure).
func isUploadgQuotaError(err error) bool {
	if err == nil {
		return false
	}
	m := strings.ToLower(err.Error())
	if strings.Contains(m, "pat_download_limit_exceeded") ||
		strings.Contains(m, "daily api download limit") ||
		strings.Contains(m, "daily api download quota") {
		return true
	}
	// The share-gate verify endpoint 429s with "Too Many Attempts" alongside
	// the quota outage; without this match the workers would keep spinning on
	// verify and never reach the download endpoint where the quota message
	// itself appears.
	return strings.Contains(m, "uploadg verify http 429") && strings.Contains(m, "too many attempts")
}

// noteUploadgQuotaAlert sends the operator alert at most once per 2 h per
// outage, so a long overnight quota stall pings once instead of every job.
func noteUploadgQuotaAlert(cfg *Config) {
	if t, ok := lastQuotaAlert.Load().(time.Time); ok && time.Since(t) < 2*time.Hour {
		return
	}
	lastQuotaAlert.Store(time.Now())
	sendAlert(cfg, cfg.NodeID+": Uploadg daily API download quota exhausted — processing paused, "+
		"jobs released without attempt burn; auto-resumes via probe when the provider resets "+
		"(recorder uploads unaffected)")
}

// mastersAllOnUploadg reports whether every master-archive link for a recording
// is on Uploadg. While the Uploadg daily download quota is exhausted those
// recordings cannot be processed, so the worker parks them instead of spending a
// download attempt, while recordings archived on a healthy tier (MewPocket) keep
// flowing through.
func mastersAllOnUploadg(masters map[string]string) bool {
	if len(masters) == 0 {
		return false
	}
	for _, l := range masters {
		if !strings.Contains(l, "uploadg.") {
			return false
		}
	}
	return true
}
