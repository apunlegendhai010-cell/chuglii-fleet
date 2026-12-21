package watcher

import (
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/teacat/chaturbate-dvr/channel"
	"github.com/teacat/chaturbate-dvr/server"
)

// Zero-byte artifact sweep.
//
// A recorder attempt that dies before its first segment leaves a 0-byte
// output file behind. The stuck-recording watchdog only reaps a channel's
// CURRENT open file, cleanupLocked only deletes the empty file on a graceful
// close, and the orphan scan's zero-byte deletion runs on the hourly
// CleanupOrphanedFiles cadence — so on nodes where attempts die every few
// minutes the videos/ dir accumulates 10-15 zero-byte files that pollute
// /api/orphans for up to an hour (measured live 2026-12-21: ages 18-74 min
// across all five recorder nodes).
//
// The fsnotify watcher cannot fix this by itself: a silent zero-byte file
// produces exactly one Create event, its single debounced processFile fails
// to upload ("empty file"), and no further event ever fires for it. This
// sweep therefore runs on a fixed ticker and applies the same guards as the
// orphan scan, minus the heavy upload work.

const (
	// zeroByteSweepInterval is how often the sweep walks the watched dirs.
	zeroByteSweepInterval = 5 * time.Minute

	// zeroByteGrace is how old a zero-byte file must be before deletion.
	// Well past the stuck-recording watchdog's 10-min grace (a wedged
	// channel's CURRENT file is the watchdog's job until it reaps it) and
	// past the orphan scan's 5-min settle window, so this sweep never races
	// a live flow for a file something else is about to handle.
	zeroByteGrace = 15 * time.Minute
)

// StartZeroByteSweep launches the periodic zero-byte artifact sweep over the
// watcher's directories. It returns when done is closed.
func (fw *FileWatcher) StartZeroByteSweep(done <-chan struct{}) {
	go func() {
		ticker := time.NewTicker(zeroByteSweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				fw.sweepZeroByteFiles()
			}
		}
	}()
}

// sweepZeroByteFiles deletes zero-byte video files older than zeroByteGrace
// that no live flow owns. Guards mirror the orphan scan's main-video loop:
// active recordings, in-flight uploads and finalize scratch are skipped.
func (fw *FileWatcher) sweepZeroByteFiles() {
	if server.Config == nil {
		return
	}
	active := map[string]bool{}
	if m := server.Manager; m != nil {
		for _, p := range m.ActiveRecordingFiles() {
			if abs, err := filepath.Abs(p); err == nil {
				active[filepath.Clean(abs)] = true
			} else {
				active[filepath.Clean(p)] = true
			}
		}
	}
	now := time.Now()
	for _, dir := range fw.dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() || !videoExt(e.Name()) || isSidecar(e.Name()) {
				continue
			}
			path := filepath.Join(dir, e.Name())
			st, err := os.Stat(path)
			if err != nil || st.Size() != 0 {
				continue // gone, or data is flowing
			}
			if now.Sub(st.ModTime()) < zeroByteGrace {
				continue // inside the grace window
			}
			if abs, aerr := filepath.Abs(path); aerr == nil && active[filepath.Clean(abs)] {
				continue // a channel is recording into it right now
			}
			if channel.IsUploadInFlight(path) {
				continue // another flow owns it
			}
			if channel.IsFinalizingTemp(e.Name()) {
				continue // finalize scratch, the orphan scan classifies it
			}
			log.Printf("[watcher] deleting zero-byte artifact %s (empty for %s — recording attempt died before writing any data)",
				e.Name(), now.Sub(st.ModTime()).Round(time.Second))
			if rmErr := os.Remove(path); rmErr == nil {
				channel.DeleteSidecarFiles(path)
			}
		}
	}
}
