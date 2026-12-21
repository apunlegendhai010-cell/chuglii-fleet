//go:build windows

package channel

import (
	"os"
	"syscall"
	"time"
)

// fileWallClockSeconds returns the file's creation→last-write window in
// seconds. Windows runners expose real creation times, which is exactly the
// wall-clock window an incrementally-recorded fragment was written over.
//
// This is the only independent reference for detecting container-timestamp
// inflation: some source streams carry PTS that advances ~2x real time, so
// ffprobe format/track durations (derived from those PTS) overstate the true
// media span while the frame count stays honest. A live capture's PTS span
// cannot legitimately exceed its wall-clock window by a wide margin, so
// probed >> wall is the inflation signature.
func fileWallClockSeconds(path string) (float64, bool) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, false
	}
	data, ok := info.Sys().(*syscall.Win32FileAttributeData)
	if !ok || data == nil {
		return 0, false
	}
	created := time.Unix(0, data.CreationTime.Nanoseconds())
	written := time.Unix(0, data.LastWriteTime.Nanoseconds())
	wall := written.Sub(created).Seconds()
	if wall <= 0 {
		return 0, false
	}
	return wall, true
}
