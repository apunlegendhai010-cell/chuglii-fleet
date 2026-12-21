//go:build !windows

package channel

// fileWallClockSeconds is unavailable off Windows: Unix ctime is a status-
// change time, not a creation time, so it cannot bound the recording window.
// Callers must treat ok=false as "no wall-clock reference" and keep the
// probed duration unchanged.
func fileWallClockSeconds(path string) (float64, bool) {
	return 0, false
}
