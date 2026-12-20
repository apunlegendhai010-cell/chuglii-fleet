package processnode

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/teacat/chaturbate-dvr/channel"
	"github.com/teacat/chaturbate-dvr/config"
	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/server"
	"github.com/teacat/chaturbate-dvr/uploader"
)

// Logger is the small logging surface the processing node uses.
type Logger interface {
	Info(format string, a ...any)
	Warn(format string, a ...any)
	Error(format string, a ...any)
}

type stdLogger struct{}

func (stdLogger) Info(f string, a ...any)  { log.Printf("INFO "+f, a...) }
func (stdLogger) Warn(f string, a ...any)  { log.Printf("WARN "+f, a...) }
func (stdLogger) Error(f string, a ...any) { log.Printf("ERROR "+f, a...) }

// Config controls the dedicated processing node worker.
type Config struct {
	NodeID       string
	WorkDir      string
	PollInterval time.Duration
	MaxAttempts  int
	RetryBackoff time.Duration
	// Workers is how many queued recordings are processed concurrently. Each
	// job downloads its own master copy and uploads to all playback hosts;
	// the uploader's host semaphores keep per-host concurrency bounded.
	Workers int
	// JobTimeout caps a single job (download + ffmpeg + thumbnails + uploads)
	// so one wedged transfer cannot occupy a worker forever.
	JobTimeout time.Duration
	// MinFreeGB pauses claiming when the work volume has less free space.
	MinFreeGB int
	// CompressMode controls the video pipeline: "auto" (default) transcodes
	// only when the source is not web-ready H.264/AAC or is above the bitrate
	// cap, "always" forces the x264 CRF transcode, "off" only stream-copies.
	CompressMode   string
	Compress       bool // legacy alias: true → always
	CRF            int
	Preset         string
	MaxHeight      int // 0 = keep source resolution (no downscale)
	MaxBitrateKbps int // 0 = no bitrate cap (quality-preserving)
	AudioBitrate   string
	Loudnorm       bool
	// TranscodeConcurrency caps how many workers may run a full x264 transcode
	// at once (default 1: one encode uses all 4 runner cores).
	TranscodeConcurrency int
	// CacheKeepGB bounds the retained raw-master cache (resume + same-hash
	// dedup). Partial .part files are kept for resume regardless.
	CacheKeepGB int
	// RecoverAfter is how long an exhausted (failed x MaxAttempts) job must
	// sit before the maintenance loop re-opens it (unless permanently dead).
	RecoverAfter time.Duration
	// BacklogAlert sends PROCESSOR_ALERT_WEBHOOK when pending jobs exceed it.
	BacklogAlert int
	AlertWebhook string
	// MaintenanceLeader controls whether this node runs the periodic queue
	// maintenance loop (re-opening exhausted jobs and backlog alerts). Defaults
	// to true for single-node mode; in multi-node/matrix mode only shard #1
	// should enable it to avoid duplicate alerts and redundant sweeps.
	MaintenanceLeader bool
	Logger            Logger
}

// DefaultConfig returns the processing-node defaults.
func DefaultConfig() Config {
	return Config{
		NodeID:               "node-6",
		WorkDir:              "D:\\videos",
		PollInterval:         20 * time.Second,
		MaxAttempts:          5,
		RetryBackoff:         10 * time.Minute,
		Workers:              3,
		JobTimeout:           60 * time.Minute,
		MinFreeGB:            20,
		CompressMode:         "auto",
		CRF:                  18,
		Preset:               "faster",
		MaxHeight:            0,
		AudioBitrate:         "192k",
		CacheKeepGB:          15,
		RecoverAfter:         time.Hour,
		BacklogAlert:         25,
		TranscodeConcurrency: 1,
		MaintenanceLeader:    true,
		Logger:               stdLogger{},
	}
}

func (c *Config) ensureDirs() error {
	if err := os.MkdirAll(c.WorkDir, 0o755); err != nil {
		return err
	}
	if err := os.MkdirAll(c.scratchDir(), 0o755); err != nil {
		return err
	}
	return os.MkdirAll(c.cacheDir(), 0o755)
}

func (c *Config) scratchDir() string { return filepath.Join(c.WorkDir, "scratch") }
func (c *Config) cacheDir() string   { return filepath.Join(c.WorkDir, "cache") }

// activeJobCount is reported in the node heartbeat as current_load.
var activeJobCount atomic.Int32

// uploadgQuotaStateRepublished is the unix second of the last throttled
// republish, so keeping the fleet state fresh costs one write per minute.
var uploadgQuotaStateRepublished atomic.Int64

// republishUploadgQuotaState re-asserts the armed state at most once a minute.
func republishUploadgQuotaState(until time.Time) {
	if until.IsZero() {
		return
	}
	now := time.Now().Unix()
	if last := uploadgQuotaStateRepublished.Load(); now-last < 60 {
		return
	}
	uploadgQuotaStateRepublished.Store(now)
	if perr := server.PublishUploadgDownloadQuotaState(until, "pat_download_limit_exceeded"); perr == nil {
		uploadgQuotaStatePublished.Store(true)
	}
}

// uploadgQuotaStatePublished is set when this session published an Uploadg
// download-quota outage to the fleet state, so the "quota is over" write only
// happens once instead of on every completed job.
var uploadgQuotaStatePublished atomic.Bool

// Run is the processing node main loop. It never records and holds no
// channel: it heartbeats as a role='processor' node, claims queued jobs from
// processing_queue, downloads the master copy, processes and uploads it.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Logger == nil {
		cfg.Logger = stdLogger{}
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 60 * time.Minute
	}
	if err := cfg.ensureDirs(); err != nil {
		return fmt.Errorf("processor work dir: %w", err)
	}
	client := server.GetDBClient()
	if client == nil {
		return fmt.Errorf("processor: Supabase not configured")
	}

	// Re-open ONLY rows left in status='processing' by THIS nodeID so a
	// restarting matrix shard never steals active jobs from sibling nodes.
	// Orphaned rows from dead nodes are recovered by the stale-claim timeout.
	if err := client.RequeueProcessingJobs(cfg.NodeID); err != nil {
		cfg.Logger.Warn("[%s] boot requeue of processing rows: %v", cfg.NodeID, err)
	}
	pruneCache(&cfg)
	if cfg.MaintenanceLeader {
		if n, rerr := client.RequeueExhaustedProcessingJobs(cfg.MaxAttempts, cfg.RecoverAfter); rerr != nil {
			cfg.Logger.Warn("[%s] boot requeue of exhausted jobs: %v", cfg.NodeID, rerr)
		} else if n > 0 {
			cfg.Logger.Info("[%s] re-opened %d failed job(s) that exhausted their retries", cfg.NodeID, n)
		}
	}

	go heartbeatLoop(ctx, client, &cfg)
	if cfg.MaintenanceLeader {
		go maintenanceLoop(ctx, client, &cfg)
	} else {
		cfg.Logger.Info("[%s] maintenance loop disabled (non-leader shard)", cfg.NodeID)
	}

	LogStartupBanner(&cfg)
	cfg.Logger.Info("[%s] processing node online — %d worker(s), poll %s, job timeout %s",
		cfg.NodeID, cfg.Workers, cfg.PollInterval, cfg.JobTimeout)

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			workerLoop(ctx, client, &cfg, idx)
		}(i)
	}
	wg.Wait()
	cfg.Logger.Info("[%s] processing node stopped", cfg.NodeID)
	return nil
}

// workerLoop claims and processes jobs until the session context ends.
func workerLoop(ctx context.Context, client *database.Client, cfg *Config, idx int) {
	for {
		if ctx.Err() != nil {
			return
		}
		// Disk guard: never start a multi-GB download when the work volume is
		// nearly full. Sleep and re-check instead of claiming (and failing) a
		// job that cannot fit.
		if cfg.MinFreeGB > 0 {
			if free, ferr := freeDiskBytes(cfg.WorkDir); ferr == nil && free < uint64(cfg.MinFreeGB)<<30 {
				cfg.Logger.Warn("[%s/w%d] low disk space on %s: %.1f GB free (< %d GB) — pausing claims",
					cfg.NodeID, idx, cfg.WorkDir, float64(free)/(1<<30), cfg.MinFreeGB)
				if !sleepCtx(ctx, 2*time.Minute) {
					return
				}
				continue
			}
		}
		// Uploadg daily download-quota breaker. Old behaviour paused ALL claims
		// while the outage was armed, which also froze the recordings archived on
		// a healthy host (MewPocket) — the queue then looked dead even though
		// work was available. Instead: keep claiming, newest first (the fresh
		// recordings are the ones with a usable master), and skip a job whose
		// masters are all on the blocked host without touching its retry budget.
		quotaOutage := false
		quotaUntil := time.Time{}
		if until, active := uploadgQuotaOutageActive(); active {
			quotaOutage = true
			quotaUntil = until
			if idx == 0 {
				cfg.Logger.Warn("[%s/w%d] uploadg download quota outage until %s — preferring recordings archived on a readable host",
					cfg.NodeID, idx, until.Format(time.RFC3339))
			}
		}
		// During the outage, queue order is meaningless: hundreds of rows are
		// Uploadg-only and unreadable, while a few have a master on the healthy
		// tier. Ask for those candidates by name first, otherwise the loop would
		// keep parking on the blocked head of the queue and the readable work
		// would never drain.
		var job *database.ProcessingJob
		if quotaOutage {
			if names, nErr := client.ReadableMasterFilenames(50); nErr == nil && len(names) > 0 {
				// Offset start position across workers/nodes so sibling shards
				// do not all race on row 0 in lockstep.
				start := (idx*7 + int(time.Now().UnixNano()&0xff)) % len(names)
				for i := 0; i < len(names); i++ {
					name := names[(start+i)%len(names)]
					cand, cErr := client.ClaimProcessingJobByName(cfg.NodeID, name)
					if cErr != nil {
						cfg.Logger.Warn("[%s/w%d] claim readable %s: %v", cfg.NodeID, idx, name, cErr)
						break
					}
					if cand != nil {
						job = cand
						break
					}
				}
			}
		}
		var err error
		if job == nil {
			// FRESH-FIRST: only worker 0 drains the backlog oldest-first; every
			// other worker takes the NEWEST pending recording. FIFO on a 1,225-row
			// backlog published 2-day-old recordings while today's sat at the tail
			// — the site showed "last upload 6 h ago" (2026-12-20 04:00Z) even
			// though the processor was busy the whole time.
			newestFirst := quotaOutage || idx > 0
			job, err = client.ClaimNextProcessingJob(cfg.NodeID, cfg.MaxAttempts, cfg.RetryBackoff, newestFirst)
		}
		if err != nil {
			cfg.Logger.Warn("[%s/w%d] claim job: %v", cfg.NodeID, idx, err)
			if !sleepCtx(ctx, cfg.PollInterval) {
				return
			}
			continue
		}
		if job == nil {
			if !sleepCtx(ctx, cfg.PollInterval) {
				return
			}
			continue
		}

		// A job whose only master is on the quota-blocked host cannot progress:
		// hand it straight back (retry budget untouched) and look at the next row
		// instead of burning a download attempt on it.
		if quotaOutage {
			// Keep the fleet-wide state honest for the whole armed window. The
			// recorders read it to decide whether to archive to Uploadg or to the
			// fallback tier; it was cleared by a MewPocket download on
			// 2026-12-19 and the recorders went back to Uploadg-only archives
			// while its reads were still blocked.
			republishUploadgQuotaState(quotaUntil)
			if masters, mErr := client.GetMasterJournalLinks(job.Filename); mErr == nil {
				if len(masters) == 0 && job.FileHash != "" {
					if byHash, hErr := client.GetMasterJournalLinksByHash(job.FileHash); hErr == nil {
						masters = byHash
					}
				}
				if len(masters) > 0 && mastersAllOnUploadg(masters) {
					if rErr := client.ReleaseProcessingJob(job.ID, cfg.NodeID, job.Attempts-1); rErr != nil {
						cfg.Logger.Warn("[%s/w%d] release uploadg-blocked %s: %v", cfg.NodeID, idx, job.Filename, rErr)
					}
					// Park briefly: the newest row is still the blocked one, so a
					// tight loop would only hammer the queue. 30 s is short enough
					// that a fresh recording is picked up almost immediately.
					if !sleepCtx(ctx, 30*time.Second) {
						return
					}
					continue
				}
			}
		}

		cfg.Logger.Info("[%s/w%d] claimed job %s (attempt %d/%d)", cfg.NodeID, idx, job.Filename, job.Attempts, cfg.MaxAttempts)
		activeJobCount.Add(1)
		jobCtx, cancel := context.WithTimeout(ctx, cfg.JobTimeout)
		jobErr := func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic: %v", r)
				}
			}()
			return processJob(jobCtx, client, cfg, job)
		}()
		cancel()
		activeJobCount.Add(-1)

		// Clean the scratch area on both outcomes.
		os.RemoveAll(filepath.Join(cfg.scratchDir(), job.ID))

		if jobErr != nil {
			if ctx.Err() != nil {
				// Session is ending — release the claim WITHOUT counting the
				// attempt as failed; the next session picks it up immediately.
				cfg.Logger.Info("[%s/w%d] session ending mid-job for %s — releasing to the queue", cfg.NodeID, idx, job.Filename)
				if rerr := client.ReleaseProcessingJob(job.ID, cfg.NodeID, job.Attempts-1); rerr != nil {
					cfg.Logger.Warn("[%s/w%d] release job %s: %v", cfg.NodeID, idx, job.Filename, rerr)
				}
				return
			}
			if isUploadgQuotaError(jobErr) {
				// Daily quota outage — release WITHOUT counting the attempt so
				// every queued job keeps its full retry budget for when the
				// provider resets, arm the breaker, and alert the operator once.
				until := noteUploadgQuotaOutage()
				cfg.Logger.Error("[%s/w%d] uploadg download quota exhausted — releasing %s with attempts preserved (claims pause until %s)",
					cfg.NodeID, idx, job.Filename, until.Format(time.RFC3339))
				noteUploadgQuotaAlert(cfg)
				// Tell the recorder fleet: masters archived to Uploadg during
				// this window are unreadable, so they must archive to MewPocket
				// instead. One copy either way — never two.
				if perr := server.PublishUploadgDownloadQuotaState(until, "pat_download_limit_exceeded"); perr != nil {
					cfg.Logger.Warn("[%s] could not publish the quota state: %v", cfg.NodeID, perr)
				} else {
					uploadgQuotaStatePublished.Store(true)
				}
				if rerr := client.ReleaseProcessingJob(job.ID, cfg.NodeID, job.Attempts-1); rerr != nil {
					cfg.Logger.Warn("[%s/w%d] release job %s: %v", cfg.NodeID, idx, job.Filename, rerr)
				}
				continue
			}
			cfg.Logger.Error("[%s/w%d] job %s failed (attempt %d/%d): %v", cfg.NodeID, idx, job.Filename, job.Attempts, cfg.MaxAttempts, jobErr)
			if ferr := client.FailProcessingJob(job.ID, jobErr.Error()); ferr != nil {
				cfg.Logger.Warn("[%s/w%d] could not record failure for %s: %v", cfg.NodeID, idx, job.Filename, ferr)
			}
			continue
		}
		if cerr := client.CompleteProcessingJob(job.ID); cerr != nil {
			cfg.Logger.Error("[%s/w%d] could not mark %s done: %v", cfg.NodeID, idx, job.Filename, cerr)
		} else {
			cfg.Logger.Info("[%s/w%d] job %s done", cfg.NodeID, idx, job.Filename)
		}
	}
}

func heartbeatLoop(ctx context.Context, client *database.Client, cfg *Config) {
	host, _ := os.Hostname()
	registered := false
	for {
		if !registered {
			// Register (or refresh) the node row with role='processor' so the
			// assignment controller never treats this node as a recorder.
			// NOTE: status='draining' on purpose — the DB fair-share claim
			// functions treat status='online' nodes as channel-eligible, and a
			// processor must never receive channel assignments. The controller
			// already skips role='processor' nodes, and draining keeps the
			// DB claim/redirect trigger from ever picking a processor.
			row := &database.Node{
				NodeID:          cfg.NodeID,
				Hostname:        host,
				InstanceLabel:   os.Getenv("INSTANCE_LABEL"),
				SoftwareVersion: "processor",
				Status:          "draining",
				CurrentLoad:     0,
				Role:            "processor",
			}
			if err := client.UpsertNode(row); err != nil {
				cfg.Logger.Warn("[%s] register (will retry): %v", cfg.NodeID, err)
			} else {
				registered = true
			}
		}
		// HeartbeatNode writes last_heartbeat=now(); UpsertNode alone does not
		// (its JSON omits the empty timestamp), which left the row stale.
		if registered {
			if err := client.HeartbeatNode(cfg.NodeID, int(activeJobCount.Load())); err != nil {
				cfg.Logger.Warn("[%s] heartbeat: %v", cfg.NodeID, err)
			}
		}
		if !sleepCtx(ctx, time.Minute) {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// processJob runs one recording through: (cache/resume) download from master
// archive → ffmpeg process → thumbnails + playback uploads in parallel → save
// links + metadata.
func processJob(ctx context.Context, client *database.Client, cfg *Config, job *database.ProcessingJob) error {
	logf := cfg.Logger.Info
	warnf := cfg.Logger.Warn
	jobStart := time.Now()

	filename := job.Filename
	workDir := filepath.Join(cfg.scratchDir(), job.ID)
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return fmt.Errorf("mkdir scratch: %w", err)
	}
	if err := os.MkdirAll(cfg.cacheDir(), 0o755); err != nil {
		return fmt.Errorf("mkdir cache: %w", err)
	}

	// ── 1. master links from the journal ────────────────────────────────
	links, err := client.GetMasterJournalLinks(filename)
	if err != nil {
		return fmt.Errorf("master links: %w", err)
	}
	if len(links) == 0 && job.FileHash != "" {
		// Renamed/deduped files (e.g. "name (1).mp4") still share the same
		// file_hash as the original upload_journal row.
		if byHash, hErr := client.GetMasterJournalLinksByHash(job.FileHash); hErr == nil && len(byHash) > 0 {
			links = byHash
			logf("processing: %s matched %d master link(s) by file_hash %s", filename, len(links), shortHash(job.FileHash))
		}
	}
	if len(links) == 0 {
		return fmt.Errorf("no successful master-archive link in the journal for %s", filename)
	}

	// ── 2. metadata row (written by the recording node at enqueue) ──────
	// Checked BEFORE downloading so a missing row fails fast without pulling
	// a multi-GB master copy.
	rec, err := client.GetRecording(filename)
	if err != nil || rec == nil {
		return fmt.Errorf("recording row missing for %s: %v", filename, err)
	}
	username := rec.Username
	if username == "" {
		username = job.Username
	}

	// ── 2b. Fast path: the fan-out already landed in an earlier attempt ──
	// A retry used to re-download the whole master only to rediscover that every
	// playback host already holds a link (the journal records each success).
	// With the Uploadg daily DOWNLOAD quota in play those pointless re-downloads
	// are what starved the queue on 2026-12-18: 500+ recordings sat unpublished
	// while their links were already journaled, and each retry spent gigabytes
	// of the quota to learn nothing. If the journal already covers the fan-out,
	// publish from it — no download, no ffmpeg, no uploads.
	if jLinks, jEmbed, ok := journalFanout(job.FileHash); ok {
		dur := rec.Duration
		fileSize := rec.Filesize
		logf("processing: %s fan-out already complete in the journal (%d hosts) — publishing without re-downloading the master", filename, len(jLinks))
		if err := persistRecording(username, filename, rec, fileSize, dur, jEmbed, jLinks,
			channel.ThumbnailResult{}); err != nil {
			return err
		}
		logf("processing: %s published from journal (%d hosts, no master download)", filename, len(jLinks))
		// Promote from the persisted master cache if it survived the last run.
		cached := cacheFilePath(cfg, job)
		if st, serr := os.Stat(cached); serr != nil || st.Size() == 0 {
			cached = ""
		}
		cleanupMewPocketMaster(job, cached, logf, warnf)
		cleanupGoFileMaster(job, cached, logf, warnf)
		return nil
	}

	// ── 3. download the master copy (cached/resumable) ──────────────────
	fileHash := job.FileHash
	cachePath := cacheFilePath(cfg, job)
	// Protect this cache file from pruneCache while it is being downloaded,
	// remuxed, thumbnailed or uploaded. Without this, a finishing job's prune
	// could delete an older-mtime cache file that another worker is still
	// reading, making ffmpeg fail mid-remux/seek (exit 255) on an in-use master.
	acquireActiveCache(cachePath)
	defer releaseActiveCache(cachePath)
	rawPath := cachePath
	var downloadDur time.Duration
	if st, serr := os.Stat(cachePath); serr == nil && st.Size() > 0 {
		if verr := verifyDownloadedFile(cachePath, fileHash); verr == nil {
			logf("processing: %s using cached master (%d bytes, download skipped)", filename, st.Size())
		} else {
			warnf("processing: cached master for %s is invalid (%v) — re-downloading", filename, verr)
			os.Remove(cachePath)
			os.Remove(cachePath + ".part")
		}
	}
	masterHost := ""
	if st, serr := os.Stat(cachePath); serr != nil || st.Size() == 0 {
		dlStart := time.Now()
		var dlErr error
		masterHost, dlErr = DownloadMaster(ctx, links, cachePath, filename, fileHash, logf)
		if dlErr != nil {
			return fmt.Errorf("download master: %w", dlErr)
		}
		downloadDur = time.Since(dlStart)
		logf("processing: %s master served by %s", filename, masterHost)
	}
	// A completed cache file and any leftover .part are the same content; drop
	// the part once the master is verified.
	os.Remove(cachePath + ".part")
	st0, err := os.Stat(cachePath)
	if err != nil {
		return fmt.Errorf("master file missing after download: %w", err)
	}
	logf("processing: %s master ready (%d bytes) in %s", filename, st0.Size(), downloadDur.Round(time.Millisecond))
	// Only a successful UPLOADG read proves the Uploadg quota outage is over —
	// a MewPocket read says nothing about it. Clearing the fleet state on a
	// MewPocket download made the recorders go back to Uploadg-only archives
	// while the quota was still dead (found live 2026-12-19 09:46Z: state said
	// "clear" while the quota was still armed locally).
	if masterHost == "Uploadg" {
		clearUploadgQuotaOutage()
		if uploadgQuotaStatePublished.CompareAndSwap(true, false) {
			if cerr := server.ClearUploadgDownloadQuotaState(); cerr != nil {
				warnf("processing: could not clear the Uploadg quota state: %v", cerr)
			}
		}
	}

	// ── 4. ffmpeg process (faststart MP4 remux, optional CRF transcode) ──
	procDir := filepath.Join(workDir, "processed")
	if err := os.MkdirAll(procDir, 0o755); err != nil {
		return fmt.Errorf("mkdir processed: %w", err)
	}
	processedPath := filepath.Join(procDir, normalizeOutputName(filename))
	remuxStart := time.Now()
	prepPath, prepErr := prepareVideo(ctx, rawPath, processedPath, rec.Duration, cfg, logf, warnf)
	if prepErr != nil {
		if processedPath != rawPath {
			os.Remove(processedPath)
		}
		return fmt.Errorf("video processing failed for %s: %w", filename, prepErr)
	}
	if prepPath != "" {
		processedPath = prepPath
	}
	remuxDur := time.Since(remuxStart)

	st, err := os.Stat(processedPath)
	if err != nil {
		return fmt.Errorf("processed file missing: %w", err)
	}
	fileSize := st.Size()
	dur := rec.Duration
	if d, derr := channel.VideoDurationSeconds(processedPath); derr == nil && d > 0 {
		dur = d
	}
	logf("processing: %s processed (%d bytes, %.0fs)", filename, fileSize, dur)

	// ── 5+6. thumbnails / sprite / preview in parallel with playback uploads ──
	// Thumbnail generation uploads 3 assets to several image hosts; running it
	// concurrently with the video uploads cuts per-job wall time noticeably.
	type thumbOut struct {
		th  channel.ThumbnailResult
		dur time.Duration
	}
	thumbCh := make(chan thumbOut, 1)
	go func() {
		t0 := time.Now()
		th := channel.GenerateThumbnailForFile(processedPath)
		if th.ThumbURL != "" {
			if err := server.SavePreviewLinks(filename, th.ThumbURL, th.SpriteURL, th.PreviewURL,
				th.ThumbMirrors, th.SpriteMirrors, th.PreviewMirrors); err != nil {
				warnf("processing: could not save preview links eagerly for %s: %v", filename, err)
			}
		}
		thumbCh <- thumbOut{th: th, dur: time.Since(t0)}
	}()

	uploadStart := time.Now()
	links2, embedURL, uploadErr := uploadToPlaybackHosts(filename, processedPath, fileHash, fileSize, cfg)
	uploadDur := time.Since(uploadStart)
	tout := <-thumbCh
	th := tout.th
	// A thumbnail/sprite/preview miss is COSMETIC: the expensive part (the
	// playback fan-out) has already succeeded and written its journal rows, and
	// the presentation assets are backfilled later by the fleet thumbnail
	// warmer / channel/asset_late.go. Returning an error here threw away every
	// finished upload and made the next attempt re-download the whole master —
	// exactly the failure class that stalled the fleet on 2026-12-18 (55 of 55
	// job failures were "thumbnail generation failed", 0 completions in 5.5 h,
	// all of them AFTER uploading to all 10 playback hosts).
	if th.ThumbURL == "" {
		warnf("processing: no thumbnail for %s — saving the %s links anyway (assets backfill later)", filename, "playback")
	}
	if uploadErr != nil {
		return uploadErr
	}

	// ── 7. persist recording metadata + links + thumbnails ──────────────
	timestamp := rec.Timestamp
	if timestamp == "" {
		timestamp = time.Now().UTC().Format("2006-01-02T15:04:05Z")
	}
	if err := persistRecording(username, filename, rec, fileSize, dur, embedURL, links2, th); err != nil {
		return err
	}

	// ── 8. metrics + cache retention ────────────────────────────────────
	totalDur := time.Since(jobStart)
	logf("processing-stats: filename=%s hash=%s total_ms=%d download_ms=%d remux_ms=%d thumb_ms=%d upload_ms=%d size_mb=%.1f hosts_ok=%d",
		filename, shortHash(fileHash), totalDur.Milliseconds(), downloadDur.Milliseconds(),
		remuxDur.Milliseconds(), tout.dur.Milliseconds(), uploadDur.Milliseconds(),
		float64(fileSize)/(1<<20), len(links2))
	logf("processing: %s uploaded to %d playback hosts and saved", filename, len(links2))
	// The MewPocket/GoFile copies are transfer buffers: the recording is now on
	// the playback hosts, so free that storage. Pass rawPath so promoting a sole
	// master preserves the untouched original recording in Uploadg.
	cleanupMewPocketMaster(job, rawPath, logf, warnf)
	cleanupGoFileMaster(job, rawPath, logf, warnf)
	pruneCache(cfg)
	return nil
}

// ── cache / output-name / validation helpers ───────────────────────────────

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

// cacheFilePath is the persistent raw-master path for a job. Keyed by
// file_hash so a retry/session restart resumes or skips the download, and a
// duplicate recording with the same content hits the cache too.
func cacheFilePath(cfg *Config, job *database.ProcessingJob) string {
	key := strings.ToLower(strings.TrimSpace(job.FileHash))
	if key == "" {
		sum := sha256.Sum256([]byte(job.Filename))
		key = hex.EncodeToString(sum[:16])
	}
	var b strings.Builder
	for _, r := range key {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		b.WriteString("job")
	}
	return filepath.Join(cfg.cacheDir(), b.String()+".mp4")
}

// normalizeOutputName cleans merged-segment names (e.g.
// user_2026-12-16_07-22-55.mp4.merged.mp4 → user_2026-12-16_07-22-55.mp4)
// and forces an .mp4 extension for the processed file.
func normalizeOutputName(name string) string {
	base := filepath.Base(name)
	for {
		low := strings.ToLower(base)
		if strings.HasSuffix(low, ".merged.mp4") {
			base = base[:len(base)-len(".merged.mp4")]
			continue
		}
		if strings.HasSuffix(low, ".merged") {
			base = base[:len(base)-len(".merged")]
			continue
		}
		break
	}
	if strings.ToLower(filepath.Ext(base)) != ".mp4" {
		base = strings.TrimSuffix(base, filepath.Ext(base)) + ".mp4"
	}
	return base
}

// validateMediaDuration checks the file is a readable, non-empty media file
// whose duration agrees with the recorded duration (when both are known).
// Guards against uploading a truncated/corrupt master.
func validateMediaDuration(path string, expected float64) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return fmt.Errorf("media file is empty")
	}
	got, derr := channel.VideoDurationSeconds(path)
	if derr != nil || got <= 0 {
		if expected > 0 {
			return fmt.Errorf("ffprobe could not read duration: %v", derr)
		}
		return nil // no expectation (e.g. partial test files)
	}
	if expected > 0 {
		tol := math.Max(60, 0.35*expected)
		if math.Abs(got-expected) > tol {
			return fmt.Errorf("duration mismatch: got %.0fs want %.0fs (tolerance %.0fs)", got, expected, tol)
		}
	}
	return nil
}

// pruneCache bounds retained completed cache files to CacheKeepGB (oldest
// removed first). Partial .part files are kept for resume and only removed
// when older than 14 days.
// Active cache files: cache filename -> reference count. pruneCache skips
// every path in this map so a finishing job can never evict a master another
// worker is still reading.
var (
	activeCacheMu   sync.Mutex
	activeCacheRefs = map[string]int{}
)

func acquireActiveCache(path string) {
	if path == "" {
		return
	}
	activeCacheMu.Lock()
	activeCacheRefs[path]++
	activeCacheMu.Unlock()
}

func releaseActiveCache(path string) {
	if path == "" {
		return
	}
	activeCacheMu.Lock()
	if n := activeCacheRefs[path]; n <= 1 {
		delete(activeCacheRefs, path)
	} else {
		activeCacheRefs[path] = n - 1
	}
	activeCacheMu.Unlock()
}

func isActiveCachePath(path string) bool {
	activeCacheMu.Lock()
	defer activeCacheMu.Unlock()
	return activeCacheRefs[path] > 0
}

func pruneCache(cfg *Config) {
	if cfg == nil {
		return
	}
	limit := int64(cfg.CacheKeepGB) << 30
	if limit <= 0 {
		limit = 15 << 30
	}
	pruneCacheWithLimit(cfg, limit)
}

// pruneCacheWithLimit is pruneCache with an explicit byte budget so tests can
// exercise eviction without multi-GB files.
func pruneCacheWithLimit(cfg *Config, limit int64) {
	if cfg == nil {
		return
	}
	entries, err := os.ReadDir(cfg.cacheDir())
	if err != nil {
		return
	}
	type cf struct {
		path string
		size int64
		mod  time.Time
	}
	var removable []cf
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, ierr := e.Info()
		if ierr != nil {
			continue
		}
		full := filepath.Join(cfg.cacheDir(), e.Name())
		if strings.HasSuffix(e.Name(), ".part") {
			if !isActiveCachePath(strings.TrimSuffix(full, ".part")) && time.Since(info.ModTime()) > 14*24*time.Hour {
				os.Remove(full)
			}
			continue
		}
		total += info.Size()
		if isActiveCachePath(full) {
			continue
		}
		removable = append(removable, cf{path: full, size: info.Size(), mod: info.ModTime()})
	}
	if limit <= 0 {
		limit = 15 << 30
	}
	if total <= limit {
		return
	}
	sort.Slice(removable, func(i, j int) bool { return removable[i].mod.Before(removable[j].mod) })
	for _, f := range removable {
		if total <= limit {
			break
		}
		if os.Remove(f.path) == nil {
			total -= f.size
		}
	}
}

// ── maintenance: auto-recovery, queue stats, alerts ────────────────────────

func maintenanceLoop(ctx context.Context, client *database.Client, cfg *Config) {
	// Small initial delay so boot logs settle.
	if !sleepCtx(ctx, 2*time.Minute) {
		return
	}
	var lastBacklogAlert time.Time
	ticker := time.NewTicker(15 * time.Minute)
	defer ticker.Stop()
	run := func() {
		if n, err := client.RequeueExhaustedProcessingJobs(cfg.MaxAttempts, cfg.RecoverAfter); err != nil {
			cfg.Logger.Warn("[%s] maintenance requeue: %v", cfg.NodeID, err)
		} else if n > 0 {
			msg := fmt.Sprintf("%s auto-reopened %d failed job(s) (exhausted retries, transient errors)", cfg.NodeID, n)
			cfg.Logger.Info("[%s] maintenance: %s", cfg.NodeID, msg)
			sendAlert(cfg, msg)
		}
		p, pr, f, d, err := client.GetProcessingQueueStats()
		if err != nil {
			cfg.Logger.Warn("[%s] maintenance queue stats: %v", cfg.NodeID, err)
			return
		}
		cfg.Logger.Info("[%s] queue: pending=%d processing=%d failed=%d done=%d", cfg.NodeID, p, pr, f, d)
		if cfg.BacklogAlert > 0 && p >= cfg.BacklogAlert && time.Since(lastBacklogAlert) > time.Hour {
			lastBacklogAlert = time.Now()
			sendAlert(cfg, fmt.Sprintf("%s processing backlog: %d pending, %d processing, %d failed", cfg.NodeID, p, pr, f))
		}
	}
	run()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			run()
		}
	}
}

func sendAlert(cfg *Config, msg string) {
	if cfg == nil || strings.TrimSpace(cfg.AlertWebhook) == "" {
		return
	}
	body, _ := json.Marshal(map[string]string{"content": msg})
	req, err := http.NewRequest(http.MethodPost, cfg.AlertWebhook, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		cfg.Logger.Warn("[%s] alert webhook: %v", cfg.NodeID, err)
		return
	}
	resp.Body.Close()
}

// uploadToPlaybackHosts uploads the processed file to every available
// playback host (skipping hosts that already succeeded per the journal) and
// journals each result. Returns host → link and the embed URL.
func uploadToPlaybackHosts(filename, filePath, fileHash string, fileSize int64, cfg *Config) (map[string]string, string, error) {
	sc := server.Config
	if sc == nil {
		return nil, "", fmt.Errorf("server config not loaded")
	}
	upl := uploader.NewMultiHostUploader(
		sc.VoeSXAPIKey,
		sc.StreamtapeLogin,
		sc.StreamtapeKey,
		sc.MixdropEmail,
		sc.MixdropToken,
		sc.LuluStreamKey,
		sc.DoodStreamKey,
		sc.Upload18Key,
		sc.DroploadKey,
		sc.FileHostKey,
		sc.SaveFilesKey,
		&uploadLogAdapter{cfg.Logger},
	)

	allHosts := upl.AvailableHosts()
	if len(allHosts) == 0 {
		return nil, "", fmt.Errorf("no playback upload hosts configured")
	}

	completed := map[string]bool{}
	if fileHash != "" {
		if hosts, herr := server.LoadCompletedHosts(fileHash); herr == nil {
			for _, h := range hosts {
				if !uploader.IsMasterHost(h) {
					completed[h] = true
				}
			}
		}
	}
	var hostsToTry []string
	for _, h := range allHosts {
		if !completed[h] {
			hostsToTry = append(hostsToTry, h)
		}
	}

	links := map[string]string{}
	// Recover links already earned by previous attempts (possibly in an earlier
	// processor session on a different runner) — LoadJournalByHash merges the
	// local journal with Supabase, so DB-only journal entries are covered.
	if fileHash != "" {
		if entries, jerr := server.LoadJournalByHash(fileHash); jerr == nil {
			for _, e := range entries {
				if e.Status != "success" || e.Link == "" || uploader.IsMasterHost(e.Host) {
					continue
				}
				if _, exists := links[e.Host]; !exists {
					links[e.Host] = e.Link
				}
			}
		}
	}

	if len(hostsToTry) > 0 {
		cfg.Logger.Info("processing: %s uploading to %d playback hosts (%d already done)", filename, len(hostsToTry), len(completed))
		results := upl.UploadSelected(filePath, hostsToTry)
		for _, r := range results {
			status := "success"
			errMsg := ""
			if r.Error != nil {
				status = "failed"
				errMsg = r.Error.Error()
			}
			if fileHash != "" {
				if jerr := server.SaveJournalEntry(fileHash, filename, r.Host, status, r.DownloadLink, fileSize, errMsg); jerr != nil {
					cfg.Logger.Warn("processing: journal write failed for %s/%s: %v", filename, r.Host, jerr)
				}
			}
			if r.Error != nil {
				cfg.Logger.Warn("processing: [%s] failed for %s: %v", r.Host, filename, r.Error)
				continue
			}
			if r.DownloadLink != "" {
				links[r.Host] = r.DownloadLink
				cfg.Logger.Info("processing: [%s] uploaded — %s", r.Host, r.DownloadLink)
			}
		}
	}

	if len(links) == 0 {
		return nil, "", fmt.Errorf("all playback hosts failed for %s", filename)
	}
	embedURL := ""
	for _, h := range allHosts {
		if l := links[h]; l != "" {
			if e := channel.EmbedURLForLink(h, l); e != "" {
				embedURL = e
				break
			}
		}
	}
	return links, embedURL, nil
}

// fanoutPublishMinHosts is how many playback-host links the journal must hold
// before a retry publishes the recording straight from it instead of pulling the
// master back down. A full fan-out is 8-10 hosts; 6 tolerates a couple of hosts
// that were skipped (daily limit, retired host) without publishing a stub whose
// player has almost no sources.
const fanoutPublishMinHosts = 6

// journalFanout returns the playback links an earlier attempt already earned for
// this file hash (journal success rows, master-archive hosts excluded), plus a
// ready embed URL. ok is false when the journal does not cover the fan-out yet,
// in which case the caller must do the full download → process → upload path.
func journalFanout(fileHash string) (links map[string]string, embedURL string, ok bool) {
	if fileHash == "" {
		return nil, "", false
	}
	entries, err := server.LoadJournalByHash(fileHash)
	if err != nil || len(entries) == 0 {
		return nil, "", false
	}
	links = playbackLinksFromJournal(entries)
	if len(links) < fanoutPublishMinHosts {
		return nil, "", false
	}
	// Deterministic pick so two attempts of the same recording agree on the embed.
	hosts := make([]string, 0, len(links))
	for h := range links {
		hosts = append(hosts, h)
	}
	sort.Strings(hosts)
	for _, h := range hosts {
		if e := channel.EmbedURLForLink(h, links[h]); e != "" {
			embedURL = e
			break
		}
	}
	return links, embedURL, true
}

// playbackLinksFromJournal keeps the successful, non-master (i.e. site-facing
// playback) journal links per host. Master-archive hosts are excluded for the
// same reason the reconcile sweep excludes them: their URLs are download pages,
// not players, and must never reach the site's server switcher.
func playbackLinksFromJournal(entries []database.UploadJournal) map[string]string {
	links := map[string]string{}
	for _, e := range entries {
		if e.Status != "success" || e.Link == "" || uploader.IsMasterHost(e.Host) {
			continue
		}
		if _, exists := links[e.Host]; !exists {
			links[e.Host] = e.Link
		}
	}
	return links
}

// persistRecording writes the recording row + its links (+ thumbnails when the
// job produced any). Empty strings/maps are omitted by the database layer, so a
// job that ran without thumbnails never wipes assets an earlier attempt saved.
func persistRecording(username, filename string, rec *database.Recording, fileSize int64, dur float64, embedURL string, links map[string]string, th channel.ThumbnailResult) error {
	timestamp := rec.Timestamp
	if timestamp == "" {
		timestamp = time.Now().UTC().Format("2006-01-02T15:04:05Z")
	}
	if fileSize <= 0 {
		fileSize = rec.Filesize
	}
	if err := server.SaveRecordingWithLinksWithMirrors(
		username, filename, timestamp,
		rec.RoomTitle, rec.Tags, rec.Viewers,
		rec.Resolution, rec.Framerate, fileSize, dur,
		rec.Gender, rec.EndReason,
		embedURL, th.ThumbURL, th.SpriteURL, th.PreviewURL,
		th.ThumbMirrors, th.SpriteMirrors, th.PreviewMirrors,
		links,
	); err != nil {
		return fmt.Errorf("save recording metadata: %w", err)
	}
	return nil
}

func ensureMP4Name(name string) string {
	ext := strings.ToLower(filepath.Ext(name))
	if ext == ".mp4" {
		return name
	}
	base := strings.TrimSuffix(name, filepath.Ext(name))
	return base + ".mp4"
}

// ffmpegProcess turns the downloaded recording into a streamable MP4
// (faststart: moov atom before mdat). Used as fallback when ffprobe fails on
// the raw master; honors both CompressMode ("always") and legacy cfg.Compress
// and aligns repair/encoding flags with media.go.
func ffmpegProcess(ctx context.Context, in, out string, cfg *Config, warnf func(string, ...any)) error {
	args := []string{
		"-y", "-hide_banner", "-loglevel", "error", "-nostats",
		"-fflags", "+genpts",
		"-i", in,
		"-map", "0:v:0",
		"-map", "0:a:0?",
	}
	alwaysCompress := false
	if cfg != nil {
		mode := strings.ToLower(strings.TrimSpace(cfg.CompressMode))
		alwaysCompress = cfg.Compress || mode == "always" || mode == "true" || mode == "1" || mode == "yes" || mode == "on"
	}
	if alwaysCompress {
		crf := 18
		preset := "faster"
		audioBitrate := "192k"
		if cfg.CRF > 0 {
			crf = cfg.CRF
		}
		if cfg.Preset != "" {
			preset = cfg.Preset
		}
		if cfg.AudioBitrate != "" {
			audioBitrate = cfg.AudioBitrate
		}
		args = append(args,
			"-c:v", "libx264", "-preset", preset, "-crf", strconv.Itoa(crf),
			"-profile:v", "high", "-pix_fmt", "yuv420p",
			"-color_range", "tv", "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709",
			"-c:a", "aac", "-b:a", audioBitrate,
			"-movflags", "+faststart+write_colr",
			"-avoid_negative_ts", "make_zero",
			"-max_muxing_queue_size", "4096",
			"-f", "mp4", out)
	} else {
		args = append(args,
			"-c", "copy",
			"-movflags", "+faststart",
			"-avoid_negative_ts", "make_zero",
			"-max_muxing_queue_size", "4096",
			"-f", "mp4", out)
	}
	cmd := config.FFmpegCommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ffmpeg: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	st, err := os.Stat(out)
	if err != nil || st.Size() == 0 {
		return fmt.Errorf("ffmpeg produced no output")
	}
	return nil
}

type uploadLogAdapter struct{ l Logger }

func (u *uploadLogAdapter) Info(format string, a ...any)  { u.l.Info(format, a...) }
func (u *uploadLogAdapter) Error(format string, a ...any) { u.l.Error(format, a...) }

// ─── MewPocket master cleanup ───────────────────────────────────────────────
//
// MewPocket is the transfer buffer of the master tier, not the permanent
// archive: a recording is copied there when Uploadg cannot serve it (daily API
// download limit) or refuses it. Once the playback fan-out has landed, that copy
// has done its job and is deleted — the operator's storage is not a second
// archive.
//
// Default: the copy is deleted after EVERY completed fan-out, including when
// MewPocket holds the only master (operator decision 2026-12-18: MewPocket is
// storage to be reclaimed, the playback hosts are the deliverable).
// MEWPOCKET_KEEP_SOLE_MASTER=1 keeps the copy when it is the only master — the
// safer choice if you ever want to re-distribute a recording whose playback
// copies died. MEWPOCKET_DELETE_AFTER_FANOUT=0 disables the cleanup entirely.

// mewPocketCleanupPlan reports the MewPocket file name to reclaim and whether
// that copy is the recording's ONLY master (no Uploadg/Origrid success row).
// An empty name means there is nothing to reclaim.
func mewPocketCleanupPlan(entries []database.UploadJournal) (name string, soleMaster bool) {
	var mpLink string
	otherMaster := false
	for _, e := range entries {
		if e.Status != "success" || e.Link == "" {
			continue
		}
		switch e.Host {
		case "MewPocket":
			if mpLink == "" {
				mpLink = e.Link
			}
		case "Uploadg", "Origrid", "GoFileMaster":
			otherMaster = true
		}
	}
	if mpLink == "" {
		return "", false
	}
	name = uploader.MewPocketNameFromURL(mpLink)
	// Hard guard: never reclaim thumbnails, sprites, or previews from MewPocket.
	if !uploader.IsMewPocketVideoFile(name) {
		return "", false
	}
	return name, !otherMaster
}

// cleanupMewPocketMaster frees the finished recording's MewPocket copy.
//
// The copy is transfer storage, not the archive, so it goes as soon as the
// recording has a master elsewhere. When MewPocket is holding the ONLY master
// (the recorder archived there because Uploadg refused the file), the master is
// first MOVED to Uploadg — the file is still in the local cache, and Uploadg
// accepts uploads even while its API reads are quota-blocked — and only then is
// the transfer copy dropped. That keeps exactly one stored copy at every moment
// and keeps Uploadg as the permanent archive.
//
// If the promotion cannot run (no local copy, no UPLOADG_TOKEN, upload failure)
// the MewPocket copy is KEPT and the reason logged: a dead link with eight
// playback copies and no master is worse than a temp file.
// MEWPOCKET_DELETE_AFTER_FANOUT=0 disables the cleanup entirely.
func cleanupMewPocketMaster(job *database.ProcessingJob, localPath string, logf, warnf func(string, ...any)) {
	if strings.TrimSpace(os.Getenv("MEWPOCKET_DELETE_AFTER_FANOUT")) == "0" {
		return
	}
	if job == nil || job.FileHash == "" {
		return
	}
	entries, err := server.LoadJournalByHash(job.FileHash)
	if err != nil || len(entries) == 0 {
		return
	}
	keepSole := strings.TrimSpace(os.Getenv("MEWPOCKET_KEEP_SOLE_MASTER")) == "1"
	name, soleMaster := mewPocketCleanupPlan(entries)
	if name == "" {
		return
	}
	// The transfer copy is the ONLY master: it may not be deleted until the
	// recording has a master somewhere else. Promote it to Uploadg first (the
	// file is local), and keep it when that cannot be done — a recording with
	// eight playback links and no master cannot be re-distributed when a host
	// dies. Deleting without promoting is what lost five masters on 2026-12-19.
	if soleMaster {
		if keepSole {
			logf("processing: %s kept on MewPocket (MEWPOCKET_KEEP_SOLE_MASTER=1 — it is the only master copy)", job.Filename)
			return
		}
		if !promoteSoleMasterToUploadg(job, localPath, logf, warnf) {
			return
		}
	}
	if err := uploader.DeleteMasterFile(name); err != nil {
		warnf("processing: could not delete %s from MewPocket: %v", name, err)
		return
	}
	// Mark the journal row so the download leg never chases a deleted file.
	if jerr := server.SaveJournalEntry(job.FileHash, job.Filename, "MewPocket", "deleted", "", 0, "removed after fan-out"); jerr != nil {
		warnf("processing: could not mark the MewPocket copy of %s as deleted: %v", job.Filename, jerr)
	}
	logf("processing: %s deleted from MewPocket (fan-out complete, master freed)", job.Filename)
}

// promoteSoleMasterToUploadg moves a MewPocket-only master into the permanent
// archive. It reports whether the recording now has a master elsewhere, i.e.
// whether the transfer copy may be deleted.
func promoteSoleMasterToUploadg(job *database.ProcessingJob, localPath string, logf, warnf func(string, ...any)) bool {
	if !uploader.UploadgTokenConfigured() {
		logf("processing: %s kept on MewPocket (no UPLOADG_TOKEN here, so it cannot be moved to the permanent archive)", job.Filename)
		return false
	}
	path := localPath
	if st, err := os.Stat(path); path == "" || err != nil || st.Size() == 0 {
		logf("processing: %s kept on MewPocket (no local master to promote)", job.Filename)
		return false
	}
	up := uploader.NewUploadgUploader(strings.Join(uploader.UploadgTokens(), ","))
	// This upload is the only path to a permanent master for the recording, so
	// it waits for a free Uploadg slot (up to 15 min) instead of reporting the
	// host busy after the default 2 minutes — that is what stranded the copy on
	// MewPocket and filled its 5 GiB quota on 2026-12-19.
	link, err := up.UploadForArchive(path, nil)
	if err != nil || strings.TrimSpace(link) == "" {
		warnf("processing: %s kept on MewPocket (could not move it to Uploadg: %v)", job.Filename, err)
		return false
	}
	if jerr := server.SaveJournalEntry(job.FileHash, job.Filename, "Uploadg", "success", link, 0, "promoted from MewPocket after fan-out"); jerr != nil {
		warnf("processing: %s is on Uploadg but the journal did not record it: %v", job.Filename, jerr)
	}
	logf("processing: %s moved from MewPocket to Uploadg (permanent archive) — transfer copy will be dropped", job.Filename)
	return true
}

// goFileContentID pulls the GoFile content id out of a resolved direct link:
// https://store-eu-par-25.gofile.io/download/web/<id>/<name> -> <id>.
func goFileContentID(link string) string {
	const marker = "/download/web/"
	i := strings.Index(link, marker)
	if i < 0 {
		return ""
	}
	rest := link[i+len(marker):]
	if j := strings.IndexAny(rest, "/?#"); j >= 0 {
		rest = rest[:j]
	}
	return rest
}

// cleanupGoFileMaster drops the GoFile transfer copy once the recording is
// safe on the permanent archive. Same rule as the MewPocket copy: if GoFile
// holds the ONLY master, it is moved to Uploadg first and kept when that move
// fails. Deletion is best effort — GoFile also expires untouched files on its
// own, and the copy is worthless once Uploadg has the recording.
func cleanupGoFileMaster(job *database.ProcessingJob, localPath string, logf, warnf func(string, ...any)) {
	if strings.TrimSpace(os.Getenv("GOFILE_DELETE_AFTER_FANOUT")) == "0" {
		return
	}
	if job == nil || job.FileHash == "" {
		return
	}
	entries, err := server.LoadJournalByHash(job.FileHash)
	if err != nil || len(entries) == 0 {
		return
	}
	var gfLink string
	otherMaster := false
	for _, e := range entries {
		if e.Status != "success" || e.Link == "" {
			continue
		}
		switch e.Host {
		case uploader.GoFileMasterHost:
			if gfLink == "" {
				gfLink = e.Link
			}
		case "Uploadg", "Origrid":
			otherMaster = true
		}
	}
	if gfLink == "" {
		return
	}
	if !otherMaster {
		keepSole := strings.TrimSpace(os.Getenv("MEWPOCKET_KEEP_SOLE_MASTER")) == "1"
		if keepSole {
			logf("processing: %s kept on GoFile (MEWPOCKET_KEEP_SOLE_MASTER=1 — it is the only master copy)", job.Filename)
			return
		}
		if !promoteSoleMasterToUploadg(job, localPath, logf, warnf) {
			return
		}
	}
	id := goFileContentID(gfLink)
	acct := server.LoadGoFileAccount()
	if id == "" || acct == "" {
		warnf("processing: %s — GoFile copy not deleted (id=%q, account=%v)", job.Filename, id, acct != "")
		return
	}
	if derr := uploader.NewGoFileMasterUploader().DeleteContent(id, acct); derr != nil {
		warnf("processing: could not delete %s from GoFile: %v", job.Filename, derr)
		return
	}
	if jerr := server.SaveJournalEntry(job.FileHash, job.Filename, uploader.GoFileMasterHost, "deleted", "", 0, "removed after fan-out"); jerr != nil {
		warnf("processing: could not mark the GoFile copy of %s as deleted: %v", job.Filename, jerr)
	}
	logf("processing: %s deleted from GoFile (fan-out complete, transfer copy freed)", job.Filename)
}
