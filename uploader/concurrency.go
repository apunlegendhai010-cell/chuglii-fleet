package uploader

import (
	"os"
	"strconv"
	"sync"
	"time"
)

// Per-host concurrency caps.  These are the primary throughput throttle for
// uploads: each host only accepts a bounded number of simultaneous requests
// before it starts rate-limiting (HTTP 429).  The defaults are tuned for
// maximum throughput while staying under the rate-limit thresholds; when a
// host does respond 429 the uploader already backs off and retries.
const (
	// defaultGoFileConcurrency is higher because GoFile's fleet tolerates
	// more parallel uploads than the smaller file hosts.
	defaultGoFileConcurrency = 24
	// defaultHostConcurrency applies to every other configured host.
	defaultHostConcurrency = 16
	// defaultUploadgConcurrency is deliberately tiny: Uploadg is the only
	// active MASTER-ARCHIVE host, and its account-level limits are shared by
	// the WHOLE fleet (5 recording nodes + the processor) — a 10 GB pending
	// resumable-upload buffer and one-tus-create-at-a-time (HTTP 422/423,
	// observed fleet-wide 2026-12-17: 337 failed vs 487 OK in 24 h). Five
	// nodes each running the default 16-way fan-out against one account
	// guarantees buffer exhaustion at every session-end burst. Each node
	// keeping 2 in flight + the tus-create retry/backoff spreads the load.
	defaultUploadgConcurrency = 2
	// defaultMewPocketConcurrency caps parallel uploads per node to our own
	// MewPocket hub so 5 recorders + node-6 cannot overwhelm it simultaneously.
	defaultMewPocketConcurrency = 6
	defaultGoFileMasterConcurrency = 4
)

// scaledCap divides a fleet-wide master-host cap across PROCESSOR_SHARD_COUNT
// matrix shards (rounded up, min 1) so running 2-4 parallel processor nodes
// does not multiply aggregate pressure on shared master hosts.
func scaledCap(base int) int {
	n := 1
	if v := os.Getenv("PROCESSOR_SHARD_COUNT"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 1 {
			n = parsed
		}
	}
	if n <= 1 {
		return base
	}
	c := (base + n - 1) / n
	if c < 1 {
		return 1
	}
	return c
}

var (
	hostSemMu sync.RWMutex
	hostSems  = map[string]chan struct{}{
		// Every host cap is scaled by PROCESSOR_SHARD_COUNT so multiple processor
		// shards do not multiply aggregate pressure on shared upload hosts
		// (recorders leave PROCESSOR_SHARD_COUNT unset => n=1, unchanged).
		// Video upload hosts
		"GoFile":     make(chan struct{}, scaledCap(defaultGoFileConcurrency)),
		"VOE.sx":     make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"Streamtape": make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"Mixdrop":    make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"LuluStream": make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"DoodStream": make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"Upload18":   make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"Dropload":   make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"FileHost":   make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"AnonMP4":    make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"VikingFile": make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"AsiaStream": make(chan struct{}, scaledCap(5)),
		// Master-archive tier (see defaultUploadgConcurrency above; scaled by PROCESSOR_SHARD_COUNT).
		"Uploadg":      make(chan struct{}, scaledCap(defaultUploadgConcurrency)),
		"GoFileMaster": make(chan struct{}, scaledCap(defaultGoFileMasterConcurrency)),
		"MewPocket":    make(chan struct{}, scaledCap(defaultMewPocketConcurrency)),
		// Image upload hosts (thumbnails, sprites, previews)
		"Catbox":         make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"Pixhost":        make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"freeimage.host": make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"ImgChest":       make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"Imgbox":         make(chan struct{}, scaledCap(defaultHostConcurrency)),
		"ImgBB":          make(chan struct{}, scaledCap(defaultHostConcurrency)),
	}
)

// hostSemAcquireTimeout bounds how long acquireHostSem waits for a free
// upload slot on a saturated host before declaring that host "busy" for the
// file.  Bounded acquisition is mandatory: an unbounded block (the pre-fix
// behavior) let one slow/torpedoed host queue park asset-generation and
// pipeline goroutines forever — observed on node-13 as 10-15 minute
// thumbnail-stage stalls and "proceeding without thumbnails".  When a host
// is saturated we degrade gracefully (skip the host for this file; the
// pipeline/backfill retries later) instead of parking a goroutine
// indefinitely.
const hostSemAcquireTimeout = 2 * time.Minute

// acquireHostSem waits up to hostSemAcquireTimeout for an upload slot on the
// named host.  It returns a non-nil release func (release, true) when a slot
// is acquired, or (nil, false) when the host stayed saturated for the whole
// budget — callers must then fail the host for this file (a transient
// "busy" error → the pipeline progresses and the file is retried/backfilled
// later).  Unknown hosts return a no-op release with ok=true so they are
// never accidentally throttled or failed.
func acquireHostSem(host string) (release func(), ok bool) {
	return acquireHostSemWithin(host, hostSemAcquireTimeout)
}

// acquireHostSemWithin is acquireHostSem with an explicit wait budget. Most
// callers use the 2-minute default (a saturated host is skipped so the pipeline
// keeps moving), but an upload that cannot be deferred — moving the only master
// copy into the permanent archive — waits much longer instead of giving up.
func acquireHostSemWithin(host string, wait time.Duration) (release func(), ok bool) {
	hostSemMu.RLock()
	sem := hostSems[host]
	hostSemMu.RUnlock()
	if sem == nil {
		return func() {}, true
	}
	// Fast path: slot immediately free.
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	default:
	}
	if wait <= 0 {
		wait = hostSemAcquireTimeout
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	case <-timer.C:
		return nil, false
	}
}

// SetHostConcurrency replaces the per-host upload semaphores with a new
// capacity so operators can trade concurrency for rate-limit headroom.
// Call at startup before any upload goroutines are running.
func SetHostConcurrency(perHost int) {
	if perHost <= 0 {
		return
	}
	hostSemMu.Lock()
	defer hostSemMu.Unlock()
	for h := range hostSems {
		hostSems[h] = make(chan struct{}, perHost)
	}
	// Uploadg keeps its own tiny fleet-contention cap — retuning the generic
	// hosts must not undo it (see defaultUploadgConcurrency).
	hostSems["Uploadg"] = make(chan struct{}, defaultUploadgConcurrency)
}

// SetHostConcurrencyTiered replaces the per-host upload semaphores with
// distinct capacities: GoFile (whose fleet tolerates more parallel uploads)
// gets goFile slots, every other host gets other.  Used by the VM-sized
// startup tuning (config.VMSizedConcurrency); an operator who sets
// --upload-host-concurrency explicitly uses SetHostConcurrency instead.
// Call at startup before any upload goroutines are running.
func SetHostConcurrencyTiered(goFile, other int) {
	if goFile <= 0 {
		goFile = defaultGoFileConcurrency
	}
	if other <= 0 {
		other = defaultHostConcurrency
	}
	hostSemMu.Lock()
	defer hostSemMu.Unlock()
	hostSems["GoFile"] = make(chan struct{}, goFile)
	for h := range hostSems {
		if h != "GoFile" {
			hostSems[h] = make(chan struct{}, other)
		}
	}
	// Uploadg keeps its own tiny fleet-contention cap (see above).
	hostSems["Uploadg"] = make(chan struct{}, defaultUploadgConcurrency)
}
