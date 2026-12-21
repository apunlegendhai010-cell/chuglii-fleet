package channel

// Timestamp-inflation guard for live-capture recordings.
//
// Some source streams carry container timestamps (PTS) that advance ~2x real
// time. ffprobe format/track durations are derived from those timestamps, so
// the probed duration overstates the true media span while the recorder's
// wall-clock rotation window stays honest. Measured in the fleet:
// rotation fragments claimed 7203-7209s of PTS over ~3600s wall windows with
// exactly one hour's worth of bytes at the stream's normal bitrate, and a
// full-decode transcode of the same file produced the honest ~3608s.
//
// The probed duration is trusted unless it exceeds the wall-clock window by a
// wide margin — a live capture cannot contain more media time than it spent
// recording (only less: pauses and capture gaps make probed < wall, which is
// left untouched).

// inflationSlack allows modest probed-vs-wall overshoot (segment stagger, the
// last fragment's tail, probe rounding) before clamping.
const inflationSlack = 1.3

// clampTimestampInflation returns the duration to persist for a recorded
// fragment: the probed container duration, unless it wildly exceeds the
// fragment's wall-clock recording window (ok=true from the caller means a
// wall reference was available), in which case the wall window wins.
// secondGuess reports whether a clamp was applied.
func clampTimestampInflation(probed, wall float64, hasWall bool) (float64, bool) {
	if !hasWall || wall <= 0 || probed <= 0 {
		return probed, false
	}
	if probed <= wall*inflationSlack {
		return probed, false
	}
	return wall, true
}
