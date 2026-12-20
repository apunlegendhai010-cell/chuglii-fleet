package uploader

import (
	"fmt"
	"os"
	"strings"
	"sync"
)

// Master-archive tier.
//
// These hosts are ARCHIVE-only: every finished recording gets one durable
// copy here in addition to the playback fan-out. Their links are journaled
// (host names below) but never flow into recordings.links / embed_url —
// they are file-host download pages, not players, and must never appear in
// the site's server switcher. The pipeline enforces that split via
// IsMasterHost.
//
// BuzzHeavier was evaluated and REJECTED for this tier (2026-12-15): free
// accounts get a 4-day base expiry (verified live — even account-keyed
// uploads), machine downloads are blocked by Turnstile, so nothing can keep
// the copies alive. Its €18/TB permanent plan remains an option if the
// tier ever needs a third host.

// MasterHosts lists the ACTIVE archive-tier hosts we upload to.
//
// POLICY (user decision 2026-12-17): a master host MUST be
// machine-downloadable — the processor has to pull the bytes back to
// re-distribute. Upload-only "cold copies" were tried (PeeStream, StreamOrigin,
// both wired 2026-12-17) and DEMOTED the same day after proper download tests:
// PeeStream's /dl/ flow requires an interactive login and it has no
// direct-link API; StreamOrigin's API has no download endpoint at all. Both
// now serve in the PLAYBACK fan-out instead (where PeeStream already was;
// StreamOrigin was registered there), where their never-delete retention and
// original-quality copies still add viewer-facing redundancy.
//
//   - Uploadg (999 TB, never expires — verified expires_at=null) is the
//     primary and currently the only active master (share-gate download flow
//     is the processor's primary source).
//   - Origrid would be the natural second (download flow already implemented,
//     master-keeper touches its links every 10 days) but its 50 GB free
//     storage is FULL — and 49.4 GiB of those bytes are Origrid-ONLY masters
//     (recordings from the 2026-12-16 Uploadg 422 storm whose primary master
//     never landed), so they must not be deleted. Restore path: free quota
//     (paid Plus, or let the unprotected copies lapse) — then re-add Origrid
//     to this list; the Contributor tier (<=25 GB stored for 30 days) makes
//     its links never expire.
//
// Retired from the active tier// Retired from the active tier (all moved to LegacyMasterHosts — their
// existing journaled links remain master-only so old archive pages never leak
// into recordings.links / the site player):
//   - Origrid (2026-12-16): free plan caps storage at 50 GB — fleet filled it.
//   - Hxfile (2026-12-16): REMOVED from the codebase (captcha-gated free
//     downloads, premium-only API direct links). Historical journal rows remain
//     recognized as legacy master-only links for data safety.
//   - FreeDL (2026-12-16, same day as integration): uploads fine but free
//     downloads run a 60 s countdown + hCaptcha + an ad-gate, and its API
//     blocks direct links entirely ("This function not allowed in API").
//
// MewPocket (mew-pocket.de5.net, our own instance) was added 2026-12-18 as the
// quota-free second master: Uploadg's daily API DOWNLOAD limit (429
// pat_download_limit_exceeded) starves the processing node for hours every day,
// and no retry logic can work around a hard daily cap. The recording node
// archives to it in addition to Uploadg, and node-6 prefers it when pulling the
// master back (no download quota, Range/resume). Its links are master-only for
// exactly the same reason Uploadg's are: /files/<name> is a download page, not
// a player.
var MasterHosts = []string{"Uploadg", "GoFileMaster", "MewPocket"}

// LegacyMasterHosts are retired archive-tier hosts. Never uploaded to
// anymore, but their existing journal links remain master-only.
var LegacyMasterHosts = []string{"Origrid", "Hxfile", "FreeDL"}

// masterJournalHosts are the fan-out hosts whose journal links must never
// leak into playback upload_links.
var masterJournalHosts = []string{"Uploadg", "MewPocket", "GoFileMaster"}

var masterHostSet = func() map[string]bool {
	m := map[string]bool{}
	for _, h := range masterJournalHosts {
		m[h] = true
	}
	for _, h := range LegacyMasterHosts {
		m[h] = true
	}
	return m
}()

// IsMasterHost reports whether the given host is an archive-tier host whose
// links must be journaled but never shown on the site (download-page link
// shapes). PeeStream is a fan-out master but NOT journal-classified — its
// links are genuine players in both stages.
func IsMasterHost(host string) bool { return masterHostSet[host] }

// masterFileSizeCaps maps master hosts to their free per-file caps. Files
// larger than the cap are SKIPPED for that host (per-file skip, not a
// failure — the other masters still receive the copy).
var masterFileSizeCaps = map[string]int64{
	"FreeDL": freedlMaxFileSize,
}

// masterHostsForSize returns the archive hosts worth trying for a file of the
// given size: a host whose per-file ceiling the file exceeds is skipped instead
// of being attempted and failing.
func masterHostsForSize(m *MastersUploader, size int64) []string {
	avail := m.AvailableMasters()
	if size <= 0 {
		return avail
	}
	out := make([]string, 0, len(avail))
	for _, h := range avail {
		if cap, ok := masterFileSizeCaps[h]; ok && size > cap {
			continue
		}
		if h == "MewPocket" && m.mewPocket != nil {
			if lim := m.mewPocket.MaxFileSize(); lim > 0 && size > lim {
				continue
			}
		}
		out = append(out, h)
	}
	return out
}

// MasterHostsForSize exposes the archive-host ceiling logic to callers that
// only need to know whether a second master copy is possible at all.
func (m *MastersUploader) HostsForSize(size int64) []string {
	m.AvailableMasters()
	return masterHostsForSize(m, size)
}

// MastersUploader uploads one file to every configured archive host in
// parallel and returns per-host results. Failures are per-host: an archive
// host being down never blocks the recording (the playback fan-out already
// succeeded by the time this runs) and never disables video hosts.
type MastersUploader struct {
	uploadg   *UploadgUploader
	freedl    *FreedlUploader
	mewPocket *MewPocketUploader
	goFile    *GoFileMasterUploader
	available map[string]uploaderFunc
	once      sync.Once
}

// NewMastersUploader builds the archive-tier uploader set from env.
func NewMastersUploader() *MastersUploader {
	return &MastersUploader{
		uploadg:   NewUploadgUploader(strings.Join(UploadgTokens(), ",")),
		freedl:    NewFreedlUploader(),
		mewPocket: NewMewPocketUploader(),
		goFile:    NewGoFileMasterUploader(),
	}
}

// AvailableMasters returns the archive host names that have credentials.
func (m *MastersUploader) AvailableMasters() []string {
	m.once.Do(func() {
		m.available = map[string]uploaderFunc{}
		if m.uploadg.token != "" {
			m.available["Uploadg"] = m.uploadg.UploadWithProgress
		}
		if m.freedl.keys.count() > 0 {
			m.available["FreeDL"] = m.freedl.UploadWithProgress
		}
		if m.mewPocket.Configured() {
			m.available["MewPocket"] = m.mewPocket.UploadWithProgress
		}
		if m.goFile.Configured() {
			m.available["GoFileMaster"] = m.goFile.UploadWithProgress
		}
	})
	out := make([]string, 0, len(m.available))
	for _, h := range MasterHosts {
		if _, ok := m.available[h]; ok {
			out = append(out, h)
		}
	}
	return out
}

// Upload uploads the file to every available archive host in parallel.
func (m *MastersUploader) Upload(filePath string) []UploadResult {
	return m.UploadTo(filePath, m.AvailableMasters())
}

// UploadTo uploads the file only to the given archive hosts (a subset of
// AvailableMasters) in parallel. Callers pass only the hosts that do NOT
// already have the file per the upload journal, so retries never create
// duplicate archive copies.
func (m *MastersUploader) UploadTo(filePath string, hosts []string) []UploadResult {
	m.AvailableMasters() // ensure m.available is initialised
	results := make([]UploadResult, len(hosts))
	var wg sync.WaitGroup
	for i, host := range hosts {
		fn, ok := m.available[host]
		if !ok {
			results[i] = UploadResult{Host: host, Error: fmt.Errorf("archive host %s not available", host)}
			continue
		}
		wg.Add(1)
		go func(i int, host string, fn uploaderFunc) {
			defer wg.Done()
			// Per-file free caps (FreeDL 10 GB): per-file
			// skip, not a failure — the other masters still receive it.
			if cap, ok := masterFileSizeCaps[host]; ok {
				if fi, err := os.Stat(filePath); err == nil && fi.Size() > cap {
					results[i] = UploadResult{Host: host, Error: fmt.Errorf(
						"skipped: file larger than %s's %d MB free cap (%d bytes)", host, cap/(1024*1024), fi.Size())}
					return
				}
			}
			link, err := fn(filePath, nil)
			if err == nil && strings.TrimSpace(link) == "" {
				// A success with no share URL must never reach the journal:
				// it created "Uploadg success" rows with an empty link that
				// left recordings un-downloadable for the processor (observed
				// 2026-12-16: bunnyclide/delorathecookie stuck on Hxfile only).
				err = fmt.Errorf("%s: upload reported success but returned an empty link", host)
			}
			results[i] = UploadResult{Host: host, DownloadLink: link, Error: err}
		}(i, host, fn)
	}
	wg.Wait()
	return results
}

// ─── single-copy archive plan ───────────────────────────────────────────────
//
// POLICY (user decision 2026-12-20): one archive copy per recording, in fixed
// priority: Uploadg (multi-account token rotation) -> GoFileMaster ->
// MewPocket (last-resort third fallback). Earlier MewPocket/Uploadg swap during
// Uploadg's download-quota outage is retired.
//
//	wave 1: Uploadg (or MewPocket while Uploadg's DOWNLOAD quota is exhausted)
//	wave 2: the other host, only if wave 1 archived nothing
//
// Uploadg's daily API download limit is the reason for the swap: uploads to
// Uploadg keep working while downloads are refused, so a recorder that keeps
// writing there produces masters node-6 cannot read (that is exactly the 17 h
// outage of 2026-12-18). While that outage is live the recorder writes to
// MewPocket instead — still exactly one copy, just on the host the processor can
// actually read.

// ArchiveWaves returns the ordered groups of archive hosts to try for a file of
// the given size. Callers upload wave by wave and stop at the first wave that
// archived the file, which keeps exactly one copy.
func (m *MastersUploader) ArchiveWaves(size int64, uploadgBlocked bool) [][]string {
	m.AvailableMasters()
	avail := masterHostsForSize(m, size)
	if len(avail) == 0 {
		return nil
	}
	has := func(host string) bool {
		for _, h := range avail {
			if h == host {
				return true
			}
		}
		return false
	}

	// Fixed operator priority (2026-12-20): Uploadg first (permanent archive,
	// multi-account token rotation), then GoFileMaster, then MewPocket as the
	// third and last fallback. The Uploadg download-quota state no longer swaps
	// the archive order; keeping the permanent archive first is the rule.
	_ = uploadgBlocked
	order := []string{"Uploadg", "GoFileMaster", "MewPocket"}
	var waves [][]string
	for _, h := range order {
		if has(h) {
			waves = append(waves, []string{h})
		}
	}
	// Any other configured archive host (FreeDL historically) is a last resort.
	seen := map[string]bool{}
	for _, h := range order {
		seen[h] = true
	}
	for _, h := range avail {
		if !seen[h] {
			waves = append(waves, []string{h})
		}
	}
	return waves
}
