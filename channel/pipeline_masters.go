package channel

import (
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/server"
	"github.com/teacat/chaturbate-dvr/uploader"
)

// Recording-node pipeline (dedicated processing node architecture).
//
// Recording nodes no longer generate thumbnails or fan the recording out to
// the playback hosts. They:
//
//   1. upload the finished recording ONLY to the master-archive host
//      (Uploadg) — stageUploadMasters
//   2. persist the recording metadata and enqueue it on the processing queue —
//      stageQueueForProcessing
//   3. remove the local copy — stageRecordCleanup (the archive hosts now hold
//      the master copy; the journal keeps the master links for the processor)
//
// The dedicated processing node (role='processor', node-6) claims the queue
// row, downloads the master copy from an archive host, ffmpeg-processes it
// (faststart remux + thumbnails/sprite/preview) and uploads it to every
// playback video host.

// stageUploadMasters uploads the recording to the master-archive hosts only.
// Every result is journaled (journal-only: master links never flow into the
// playback links/embed). Succeeds when at least one archive host has the file
// (hosts that already succeeded per the journal are skipped).
func (p *Pipeline) stageUploadMasters(ch *Channel) error {
	filename := p.Filename
	filePath := p.FilePath

	if _, err := os.Stat(filePath); err != nil {
		ch.Error("master: file not found %s: %v", filename, err)
		return err
	}

	mu := uploader.NewMastersUploader()
	fileSizeHint := p.FileSize
	if fileSizeHint <= 0 {
		if st, statErr := os.Stat(filePath); statErr == nil {
			fileSizeHint = st.Size()
		}
	}
	// Size-filtered host list: a host whose per-file ceiling this recording
	// exceeds (MewPocket tier cap, FreeDL's free cap) is skipped up front
	// instead of being attempted and journaled as a failure.
	avail := mu.HostsForSize(fileSizeHint)
	if len(avail) == 0 {
		return fmt.Errorf("no master archive hosts configured for %s", filename)
	}

	// Hosts that already archived this content (journal dedup on retries).
	done := map[string]bool{}
	if p.FileHash != "" {
		if completed, err := server.LoadCompletedHosts(p.FileHash); err == nil {
			for _, h := range completed {
				if uploader.IsMasterHost(h) {
					done[h] = true
				}
			}
		}
	}

	// Only upload to hosts that do not already have this content — retries
	// after a partial success would otherwise create duplicate archive copies.
	var hostsToUpload []string
	for _, h := range avail {
		if !done[h] {
			hostsToUpload = append(hostsToUpload, h)
		}
	}
	if len(hostsToUpload) == 0 {
		ch.Info("master: %s already archived on %d host(s) per journal — skipping upload", filename, len(done))
		ch.SetUploadProgress("", "", 0, 0, 0, 0, 0, "", nil)
		return nil
	}

	fileSize := p.FileSize
	if fileSize <= 0 {
		if st, err := os.Stat(filePath); err == nil {
			fileSize = st.Size()
		}
	}

	var results []uploader.UploadResult
	var mu2 sync.Mutex

	// One copy only: waves are tried in fixed priority and the first wave that
	// archives the file ends the stage: Uploadg (multi-account token rotation)
	// -> GoFileMaster -> MewPocket (third/last fallback). The Uploadg download
	// quota state does NOT swap the order anymore.
	uploadgBlocked := server.UploadgDownloadQuotaArmed()
	if uploadgBlocked {
		ch.Info("master: %s — Uploadg download quota outage is live; archive priority stays Uploadg -> GoFileMaster -> MewPocket", filename)
	}
	waves := mu.ArchiveWaves(fileSize, uploadgBlocked)
	if len(waves) == 0 {
		return fmt.Errorf("no master archive host can take %s (%d bytes)", filename, fileSize)
	}

	err := DoWithRetry("master-upload-"+p.FileHash, func() error {
		for _, wave := range waves {
			mu2.Lock()
			pending := make([]string, 0, len(wave))
			for _, h := range wave {
				if !done[h] {
					pending = append(pending, h)
				}
			}
			mu2.Unlock()
			if len(pending) == 0 {
				return nil // this wave already holds the copy
			}

			attempt := mu.UploadTo(filePath, pending)
			archived := false

			// Journal every result immediately (success and failure) — the
			// processing node reads the successful master links from the journal.
			for _, r := range attempt {
				status := "success"
				errMsg := ""
				if r.Error != nil {
					status = "failed"
					errMsg = r.Error.Error()
				}
				if p.FileHash != "" {
					if jErr := server.SaveJournalEntry(p.FileHash, filename, r.Host, status, r.DownloadLink, fileSize, errMsg); jErr != nil {
						ch.Warn("master: journal write failed for [%s]: %v", r.Host, jErr)
					}
				}
				if r.Error != nil {
					ch.Warn("master: [%s] %s: %v", r.Host, filename, r.Error)
					continue
				}
				ch.Info("master: [%s] archived — %s", r.Host, r.DownloadLink)
				mu2.Lock()
				done[r.Host] = true
				mu2.Unlock()
				archived = true
			}

			mu2.Lock()
			results = append(results, attempt...)
			mu2.Unlock()

			if archived {
				// Exactly one archive copy per recording — stop here.
				return nil
			}
			ch.Warn("master: %s — %v produced no copy, falling back to the next archive host", filename, pending)
		}

		mu2.Lock()
		ok := len(done) > 0
		mu2.Unlock()
		if !ok {
			return fmt.Errorf("all master archive hosts failed for %s", filename)
		}
		return nil
	}, WithUploadSem(), WithMaxAttempts(3), WithBaseBackoff(channelUploadRetryDelay))

	_ = results
	ch.SetUploadProgress("", "", 0, 0, 0, 0, 0, "", nil)
	return err
}

// stageQueueForProcessing persists the recording metadata (idempotent upsert)
// and enqueues the recording on the processing queue for the dedicated
// processing node.
func (p *Pipeline) stageQueueForProcessing(ch *Channel) error {
	filename := p.Filename

	timestamp := extractTimestampFromFilename(filename)
	if timestamp == "" {
		if st, err := os.Stat(p.FilePath); err == nil {
			timestamp = st.ModTime().UTC().Format("2006-01-02T15:04:05Z")
		} else {
			timestamp = time.Now().UTC().Format("2006-01-02T15:04:05Z")
		}
	}
	dur := p.Duration
	if dur <= 0 {
		dur, _ = VideoDurationSeconds(p.FilePath)
		if wall, ok := fileWallClockSeconds(p.FilePath); ok {
			if clamped, wasClamped := clampTimestampInflation(dur, wall, ok); wasClamped {
				ch.Warn("pipeline: %s container duration %.0fs exceeds wall-clock window %.0fs — source timestamps inflated; persisting wall-clock duration", filename, dur, wall)
				dur = clamped
			}
		}
	}

	// Metadata row (SaveRecordingBasics is an upsert keyed on filename; the
	// enqueue-time save already wrote it — re-saving keeps it accurate even
	// if that early save was skipped).
	if err := server.SaveRecordingBasics(
		p.Username, filename, timestamp,
		p.RoomTitle, p.Tags, p.Viewers,
		p.Gender, p.EndReason, p.Resolution, p.Framerate,
		p.FileSize, dur,
	); err != nil {
		return fmt.Errorf("save recording metadata: %w", err)
	}

	client := server.GetDBClient()
	if client == nil {
		return fmt.Errorf("Supabase not configured")
	}
	if err := client.EnqueueProcessingJob(&database.ProcessingJob{
		Filename: filename,
		Username: p.Username,
		FileHash: p.FileHash,
		Filesize: p.FileSize,
		Duration: dur,
	}); err != nil {
		return fmt.Errorf("enqueue processing job: %w", err)
	}
	ch.Info("pipeline: %s archived to master hosts and queued for the processing node", filename)
	return nil
}

// stageRecordCleanup removes the local recording after the master upload and
// queue hand-off succeeded. The upload journal is KEPT — it holds the master
// links the processing node downloads from.
func (p *Pipeline) stageRecordCleanup(ch *Channel) error {
	cfg := server.Config
	if cfg == nil || !cfg.DeleteLocalAfterUpload {
		ch.Info("cleanup: delete after upload disabled — keeping %s", p.Filename)
		return nil
	}
	ch.Info("cleanup: removing local file for %s (master archive holds the copy)", p.Filename)
	DeleteSidecarFiles(p.FilePath)
	if err := removeFileWithRetry(p.FilePath); err != nil {
		ch.Warn("cleanup: could not remove %s (will retry on next run): %v", p.Filename, err)
		return nil
	}
	ch.Info("cleanup: removed %s", p.Filename)
	return nil
}

// EmbedURLForLink exposes the embed-URL mapping for the processing node
// (which lives outside this package and uploads through the same hosts).
func EmbedURLForLink(host, link string) string {
	return embedURLFromLink(host, link)
}
