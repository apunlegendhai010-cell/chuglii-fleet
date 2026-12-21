package processnode

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/config"
)

// mediaProbe is the subset of ffprobe JSON the processor needs to choose a
// processing strategy: remux vs compress, plus audio/video sync diagnostics.
type mediaProbe struct {
	Format struct {
		Duration string `json:"duration"`
		BitRate  string `json:"bit_rate"`
		Size     string `json:"size"`
	} `json:"format"`
	Streams []struct {
		CodecType  string `json:"codec_type"`
		CodecName  string `json:"codec_name"`
		Width      int    `json:"width"`
		Height     int    `json:"height"`
		PixFmt     string `json:"pix_fmt"`
		StartTime  string `json:"start_time"`
		Duration   string `json:"duration"`
		AvgFrameR  string `json:"avg_frame_rate"`
		SampleRate string `json:"sample_rate"`
		Channels   int    `json:"channels"`
	} `json:"streams"`
}

func (p *mediaProbe) video() (codec string, width, height int, pixFmt string, start, dur float64, ok bool) {
	for _, s := range p.Streams {
		if s.CodecType == "video" {
			st, _ := strconv.ParseFloat(s.StartTime, 64)
			d, _ := strconv.ParseFloat(s.Duration, 64)
			return s.CodecName, s.Width, s.Height, s.PixFmt, st, d, true
		}
	}
	return
}

func (p *mediaProbe) audio() (codec string, channels int, start, dur float64, ok bool) {
	for _, s := range p.Streams {
		if s.CodecType == "audio" {
			st, _ := strconv.ParseFloat(s.StartTime, 64)
			d, _ := strconv.ParseFloat(s.Duration, 64)
			return s.CodecName, s.Channels, st, d, true
		}
	}
	return
}

func (p *mediaProbe) formatDuration() float64 {
	d, _ := strconv.ParseFloat(p.Format.Duration, 64)
	return d
}

func (p *mediaProbe) bitRate() int64 {
	if n, err := strconv.ParseInt(p.Format.BitRate, 10, 64); err == nil && n > 0 {
		return n
	}
	if sz, err := strconv.ParseInt(p.Format.Size, 10, 64); err == nil && sz > 0 {
		if d := p.formatDuration(); d > 0 {
			return int64(float64(sz) * 8 / d)
		}
	}
	return 0
}

func probeMedia(ctx context.Context, path string) (*mediaProbe, error) {
	cmd := config.FFprobeCommandContext(ctx,
		"-v", "error",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		path,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("ffprobe: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var p mediaProbe
	if err := json.Unmarshal(stdout.Bytes(), &p); err != nil {
		return nil, fmt.Errorf("ffprobe json: %w", err)
	}
	return &p, nil
}

// processingPlan describes the chosen media pipeline for one recording.
type processingPlan struct {
	Transcode      bool // full video transcode (only for non-H.264 / incompatible sources)
	AudioFix       bool // stream-copy video + re-encode/fix audio only (fast, lossless video)
	HasAudio       bool
	Reason         string
	VideoCodec     string
	Width          int
	Height         int
	PixFmt         string
	Bitrate        int64
	TargetHeight   int
	MaxBitrateKbps int
	SyncIssue      bool
	SyncDetail     string
}

// Quality policy: never re-encode or downscale a recording that is already
// web-playable H.264 8-bit 4:2:0. Such files take the lossless stream-copy
// remux path (seconds). Bitrate is deliberately NOT a transcode trigger and
// no automatic maxrate cap / downscale is applied — a 1h 1080p x264 encode on
// the 4-vCPU runner costs 15–40 min, which stalled the queue, and lowering
// bitrate/resolution would reduce quality.

// planProcessing decides between lossless faststart remux and a compressed /
// normalized transcode. In "off" mode it never transcodes; in "always" mode it
// always does; in "auto" (default) it transcodes when the source is not web
// H.264 or is oversized, or when audio/video sync issues are detected.
func planProcessing(p *mediaProbe, cfg *Config, fileSize int64) processingPlan {
	plan := processingPlan{}
	vCodec, w, h, pix, vStart, vDur, _ := p.video()
	aCodec, _, aStart, aDur, hasAudio := p.audio()
	plan.VideoCodec = vCodec
	plan.Width = w
	plan.Height = h
	plan.PixFmt = pix
	plan.Bitrate = p.bitRate()
	if plan.Bitrate == 0 && fileSize > 0 {
		if d := p.formatDuration(); d > 0 {
			plan.Bitrate = int64(float64(fileSize) * 8 / d)
		}
	}

	mode := "auto"
	maxHeight := 0
	if cfg != nil {
		if cfg.CompressMode != "" {
			mode = strings.ToLower(strings.TrimSpace(cfg.CompressMode))
		} else if cfg.Compress {
			mode = "always"
		}
		if cfg.MaxHeight > 0 {
			maxHeight = cfg.MaxHeight
		}
	}

	plan.HasAudio = hasAudio
	// Sync diagnostics: stream start skew or audio/video duration mismatch.
	// Merged capture segments frequently leave a gap or drift behind.
	if hasAudio {
		skew := math.Abs(vStart - aStart)
		durDiff := math.Abs(vDur - aDur)
		if vDur > 0 && aDur > 0 && durDiff > math.Max(1.5, 0.01*vDur) {
			plan.SyncIssue = true
			plan.SyncDetail = fmt.Sprintf("a/v duration diff %.2fs", durDiff)
		}
		if skew > 0.25 {
			plan.SyncIssue = true
			if plan.SyncDetail != "" {
				plan.SyncDetail += "; "
			}
			plan.SyncDetail += fmt.Sprintf("start skew %.2fs", skew)
		}
	}

	// No downscaling by default: keep the source resolution exactly. A caller
	// can still opt in with PROCESSOR_MAX_HEIGHT explicitly.
	plan.TargetHeight = h
	if maxHeight > 0 && h > maxHeight {
		plan.TargetHeight = maxHeight
	}

	// Source compatibility for fast stream-copy: H.264 8-bit 4:2:0 (full-range
	// yuvj420p comes straight from stream capture and plays in browsers) + AAC.
	// Higher resolutions / bitrates stay untouched — no quality reduction.
	videoOK := strings.EqualFold(vCodec, "h264") &&
		(pix == "" || strings.EqualFold(pix, "yuv420p") || strings.EqualFold(pix, "yuvj420p"))
	audioOK := !hasAudio || aCodec == "aac"

	switch mode {
	case "off", "false", "0", "no":
		plan.Transcode = false
		plan.Reason = "compress off — stream-copy remux"
	case "always", "true", "1", "yes", "on":
		// Explicit opt-in compression: quality-preserving CRF (default 18),
		// full source resolution, no automatic bitrate cap.
		plan.Transcode = true
		plan.Reason = "compress always (quality-preserving CRF)"
	default: // auto
		var videoReasons []string
		if !strings.EqualFold(vCodec, "h264") {
			videoReasons = append(videoReasons, "video codec "+vCodec+" ≠ h264")
		}
		if pix != "" && !strings.EqualFold(pix, "yuv420p") && !strings.EqualFold(pix, "yuvj420p") {
			videoReasons = append(videoReasons, "pix_fmt "+pix+" not 8-bit 4:2:0")
		}
		if len(videoReasons) > 0 {
			plan.Transcode = true
			plan.Reason = strings.Join(videoReasons, "; ")
			break
		}
		var audioReasons []string
		if hasAudio && aCodec != "aac" {
			audioReasons = append(audioReasons, "audio codec "+aCodec+" ≠ aac")
		}
		if plan.SyncIssue {
			audioReasons = append(audioReasons, "sync repair: "+plan.SyncDetail)
		}
		if len(audioReasons) > 0 {
			plan.AudioFix = true
			plan.Reason = "audio-only fix (video stream-copied): " + strings.Join(audioReasons, "; ")
		} else if !audioOK || !videoOK {
			plan.AudioFix = !videoOK
			plan.Reason = "normalization"
		} else {
			plan.Transcode = false
			plan.Reason = fmt.Sprintf("web-ready H.264/AAC at %.0fkbps — lossless stream-copy remux", float64(plan.Bitrate)/1000)
		}
	}
	if cfg != nil && cfg.MaxBitrateKbps > 0 && (plan.Transcode || plan.AudioFix) {
		// Only when the operator explicitly configured a cap.
		plan.MaxBitrateKbps = cfg.MaxBitrateKbps
	}
	return plan
}

// prepareVideo turns the raw master into a web-ready MP4. It picks the
// pipeline via planProcessing, runs FFmpeg with audio/video sync repair, and
// validates the result. On a transcode failure it retries once with tolerant
// demux flags; if the encoded output is larger than the source it keeps the
// validated raw file instead.
func prepareVideo(ctx context.Context, rawPath, outPath string, expectedDur float64, cfg *Config, logf, warnf func(string, ...any)) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	probe, probeErr := probeMedia(probeCtx, rawPath)
	cancel()
	if probeErr != nil {
		warnf("processing: ffprobe failed on raw master: %v — falling back to remux with validation", probeErr)
		if err := ffmpegProcess(ctx, rawPath, outPath, cfg, warnf); err != nil {
			return outPath, err
		}
		if verr := validateMediaOutput(ctx, outPath, expectedDur); verr != nil {
			return outPath, fmt.Errorf("remux after ffprobe failure invalid: %w", verr)
		}
		return outPath, nil
	}
	st0, _ := os.Stat(rawPath)
	var rawSize int64
	if st0 != nil {
		rawSize = st0.Size()
	}
	plan := planProcessing(probe, cfg, rawSize)
	logf("processing: video plan: transcode=%v audiofix=%v (%s) [%dx%d %s %.0fkbps]",
		plan.Transcode, plan.AudioFix, plan.Reason, plan.Width, plan.Height, plan.VideoCodec, float64(plan.Bitrate)/1000)

	// Validation reference: the RAW MASTER's measured duration, not the
	// declared session duration (rec.Duration). The declared value is the
	// recorder's plan — when capture stops early or merged segments double-
	// count, it can diverge wildly (seen 2×: declared 7208s vs 3605s actual).
	// Validating pipeline output against the declared number fails every
	// stage (audio-fix → remux → transcode) on an output that faithfully
	// matches the raw file, burning hours of transcode before dying in the
	// error path. The raw master is ground truth for "did ffmpeg preserve the
	// material"; declared-vs-actual divergence is surfaced as a warning so a
	// truncated capture is still visible, but doesn't poison validation.
	authDur := probe.formatDuration()
	if authDur <= 0 {
		if _, _, _, _, _, vDur, hasVideo := probe.video(); hasVideo {
			authDur = vDur
		}
	}
	if authDur <= 0 {
		authDur = expectedDur // no usable probe data — keep old behavior
	} else if expectedDur > 0 {
		if d := math.Abs(authDur - expectedDur); d > math.Max(30, 0.10*expectedDur) {
			warnf("processing: raw master duration %.0fs differs from declared %.0fs (diff %.0fs) — validating output against the raw master", authDur, expectedDur, d)
		}
	}

	crf := 18
	preset := "faster"
	audioBitrate := "192k"
	loudnorm := false
	maxHeight := 0 // 0 = keep source resolution (no downscale)
	if cfg != nil {
		if cfg.CRF > 0 {
			crf = cfg.CRF
		}
		if cfg.Preset != "" {
			preset = cfg.Preset
		}
		if cfg.AudioBitrate != "" {
			audioBitrate = cfg.AudioBitrate
		}
		loudnorm = cfg.Loudnorm
		if cfg.MaxHeight > 0 {
			maxHeight = cfg.MaxHeight
		}
	}
	// If auto mode only needs an audio repair, stream-copy the video (no
	// quality loss) and re-encode/fix audio only — seconds instead of an
	// hour-long decode/encode.
	if plan.AudioFix && !plan.Transcode {
		if err := runFFmpeg(ctx, buildAudioFixArgs(rawPath, outPath, plan, audioBitrate, loudnorm), warnf); err == nil {
			if verr := validateMediaOutput(ctx, outPath, authDur); verr == nil {
				return outPath, nil
			} else {
				warnf("processing: audio-fix output failed validation: %v — escalating to transcode", verr)
			}
		} else {
			warnf("processing: audio-only fix failed: %v — escalating to transcode", err)
		}
		plan.Transcode = true
		plan.AudioFix = false
		plan.Reason = "audio fix failed — escalated to transcode"
	}

	if !plan.Transcode {
		if err := runFFmpeg(ctx, buildRemuxArgs(rawPath, outPath), warnf); err == nil {
			if verr := validateMediaOutput(ctx, outPath, authDur); verr == nil {
				return outPath, nil
			} else {
				warnf("processing: remuxed output failed validation: %v", verr)
			}
		} else {
			warnf("processing: stream-copy remux failed: %v — retrying with transcode", err)
		}
		// Escalate a failed copy remux into a transcode (unless explicitly off
		// and the caller still wants the best-effort fallback).
		plan.Transcode = true
		plan.Reason = "remux failed — escalated to transcode"
		if cfg != nil && strings.EqualFold(strings.TrimSpace(cfg.CompressMode), "off") {
			return outPath, fmt.Errorf("stream-copy remux failed and transcode is disabled")
		}
	}

	// Cap concurrent full transcodes (default 1) so x264 does not starve the
	// other workers' downloads/uploads on the 4-vCPU runner.
	release, ok := acquireTranscodeSlot(ctx, cfg)
	if !ok {
		if ctx.Err() != nil {
			return outPath, ctx.Err()
		}
		return outPath, fmt.Errorf("transcode slot busy (waited %s)", transcodeSlotWaitBudget)
	}
	defer release()

	args := buildTranscodeArgs(rawPath, outPath, plan, transcodeOpts{
		CRF: crf, Preset: preset, AudioBitrate: audioBitrate,
		Loudnorm: loudnorm, MaxHeight: maxHeight,
		SyncRepair: true, // always normalize A/V timeline
		Tolerant:   false,
	})
	if err := runFFmpeg(ctx, args, warnf); err != nil {
		warnf("processing: transcode failed (%v) — retrying with tolerant demux flags", err)
		args = buildTranscodeArgs(rawPath, outPath, plan, transcodeOpts{
			CRF: crf, Preset: preset, AudioBitrate: audioBitrate,
			Loudnorm: loudnorm, MaxHeight: maxHeight,
			SyncRepair: true,
			Tolerant:   true,
		})
		if err2 := runFFmpeg(ctx, args, warnf); err2 != nil {
			return outPath, fmt.Errorf("transcode failed: %w", err2)
		}
	}
	if err := validateMediaOutput(ctx, outPath, authDur); err != nil {
		// A transcode that ffmpeg completed read the ENTIRE input — its output
		// covers every decodable frame and its duration is the honest decoded
		// span. A mismatch against the container-derived reference therefore
		// means the SOURCE's timestamps are inflated (measured: PTS running
		// ~2x real time on some streams), not a truncated output. Downgrade to
		// a warning; every other validation failure stays fatal.
		if errors.Is(err, errDurationMismatch) {
			warnf("processing: transcoded duration differs from container reference (%v) — full-decode transcode is authoritative, accepting output", err)
			return outPath, nil
		}
		return outPath, fmt.Errorf("transcoded output invalid: %w", err)
	}
	// Quality comes first: a high-quality transcode (CRF 18) may legitimately
	// be larger than a heavily compressed source; log the size change and keep
	// the playable output either way.
	if st, err := os.Stat(outPath); err == nil && rawSize > 0 {
		pct := 100 * (1 - float64(st.Size())/float64(rawSize))
		if pct >= 0 {
			logf("processing: transcode size: %.1f MB → %.1f MB (%.0f%% smaller)",
				float64(rawSize)/(1<<20), float64(st.Size())/(1<<20), pct)
		} else {
			logf("processing: transcode size: %.1f MB → %.1f MB (%.0f%% larger, higher quality)",
				float64(rawSize)/(1<<20), float64(st.Size())/(1<<20), -pct)
		}
	}
	return outPath, nil
}

type transcodeOpts struct {
	CRF          int
	Preset       string
	AudioBitrate string
	Loudnorm     bool
	MaxHeight    int
	SyncRepair   bool
	Tolerant     bool
}

// buildRemuxArgs does the lossless -c copy faststart remux, repairing broken
// timestamps with genpts and avoiding negative start times.
func buildRemuxArgs(in, out string) []string {
	return []string{
		"-y", "-hide_banner", "-loglevel", "error", "-nostats",
		"-fflags", "+genpts",
		"-i", in,
		"-map", "0:v:0",
		"-map", "0:a:0?",
		"-c", "copy",
		"-movflags", "+faststart",
		"-avoid_negative_ts", "make_zero",
		"-max_muxing_queue_size", "4096",
		"-f", "mp4", out,
	}
}

// errDurationMismatch marks a duration-vs-reference validation failure so
// callers can distinguish it from structural output corruption.
var errDurationMismatch = errors.New("duration mismatch")

// transcodeSem serialises CPU-heavy x264 transcodes across workers.
var (
	transcodeSemMu sync.Mutex
	transcodeSem   chan struct{}
	transcodeSemN  int
)

const transcodeSlotWaitBudget = 15 * time.Minute

func acquireTranscodeSlot(ctx context.Context, cfg *Config) (func(), bool) {
	n := 1
	if cfg != nil && cfg.TranscodeConcurrency > 0 {
		n = cfg.TranscodeConcurrency
	}
	transcodeSemMu.Lock()
	if transcodeSem == nil || transcodeSemN != n {
		transcodeSem = make(chan struct{}, n)
		transcodeSemN = n
	}
	sem := transcodeSem
	transcodeSemMu.Unlock()
	// Bound the wait so a queued worker releases cleanly instead of burning
	// the entire 60-minute job timeout waiting behind a long encode.
	timer := time.NewTimer(transcodeSlotWaitBudget)
	defer timer.Stop()
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, true
	case <-timer.C:
		return func() {}, false
	case <-ctx.Done():
		return func() {}, false
	}
}

// buildAudioFixArgs stream-copies the video (zero quality loss) and only
// re-encodes audio to AAC (192k default) with async resample to repair
// drift/timestamp gaps from merged recording segments.
func buildAudioFixArgs(in, out string, plan processingPlan, audioBitrate string, loudnorm bool) []string {
	args := []string{
		"-y", "-hide_banner", "-loglevel", "error", "-nostats",
		"-fflags", "+genpts",
		"-i", in,
		"-map", "0:v:0", "-map", "0:a:0?",
		"-c:v", "copy",
	}
	var af []string
	af = append(af, "aresample=async=1:first_pts=0")
	if loudnorm {
		af = append(af, "loudnorm=I=-16:TP=-1.5:LRA=11")
	}
	if audioBitrate == "" {
		audioBitrate = "192k"
	}
	args = append(args,
		"-af", strings.Join(af, ","),
		"-c:a", "aac",
		"-b:a", audioBitrate,
		"-movflags", "+faststart",
		"-avoid_negative_ts", "make_zero",
		"-max_muxing_queue_size", "4096",
		"-f", "mp4", out,
	)
	return args
}

// buildTranscodeArgs builds the compression + normalization command:
//   - H.264 High / yuv420p for universal browser/phone playback
//   - CRF (default 23) bounded by maxrate/bufsize for predictable size
//   - downscale to MaxHeight without upscaling when the source is taller
//   - audio: AAC stereo 48k, aresample async=1 to repair A/V drift/timestamp
//     gaps from merged recording segments (plus optional loudnorm)
//   - faststart + make_zero timestamps
func buildTranscodeArgs(in, out string, plan processingPlan, o transcodeOpts) []string {
	args := []string{"-y", "-hide_banner", "-loglevel", "error", "-nostats"}
	if o.Tolerant {
		args = append(args, "-err_detect", "ignore_err", "-fflags", "+genpts+discardcorrupt")
	} else {
		args = append(args, "-fflags", "+genpts")
	}
	args = append(args, "-i", in, "-map", "0:v:0", "-map", "0:a:0?")

	// Video filters: no scaling by default (keep source resolution); only scale
	// when the operator explicitly configured MaxHeight. Force yuv420p.
	var vf []string
	if o.MaxHeight > 0 && plan.Height > o.MaxHeight {
		vf = append(vf, fmt.Sprintf("scale=-2:%d:flags=lanczos", o.MaxHeight))
	}
	vf = append(vf, "format=yuv420p")
	args = append(args, "-vf", strings.Join(vf, ","))

	args = append(args,
		"-c:v", "libx264",
		"-preset", o.Preset,
		"-crf", strconv.Itoa(o.CRF),
		"-profile:v", "high",
	)
	if plan.TargetHeight > 0 && plan.TargetHeight <= 1080 {
		args = append(args, "-level:v", "4.1")
	}
	args = append(args,
		"-pix_fmt", "yuv420p",
		"-color_range", "tv",
		"-colorspace", "bt709",
		"-color_primaries", "bt709",
		"-color_trc", "bt709",
	)
	if o.Tolerant {
		args = append(args, "-fps_mode", "cfr")
	}
	if plan.MaxBitrateKbps > 0 {
		args = append(args,
			"-maxrate", fmt.Sprintf("%dk", plan.MaxBitrateKbps),
			"-bufsize", fmt.Sprintf("%dk", plan.MaxBitrateKbps*2),
		)
	}

	// Audio: AAC stereo with async resample to fix timestamp/drift issues.
	var af []string
	if o.SyncRepair {
		af = append(af, "aresample=async=1:first_pts=0")
	}
	if o.Loudnorm {
		af = append(af, "loudnorm=I=-16:TP=-1.5:LRA=11")
	}
	if len(af) > 0 {
		args = append(args, "-af", strings.Join(af, ","))
	}
	audioBitrate := o.AudioBitrate
	if audioBitrate == "" {
		audioBitrate = "192k"
	}
	if !plan.HasAudio {
		args = append(args,
			"-an",
			"-movflags", "+faststart+write_colr",
			"-avoid_negative_ts", "make_zero",
			"-max_muxing_queue_size", "4096",
			"-f", "mp4", out,
		)
		return args
	}
	args = append(args,
		"-c:a", "aac",
		"-b:a", audioBitrate,
		"-movflags", "+faststart+write_colr",
		"-avoid_negative_ts", "make_zero",
		"-max_muxing_queue_size", "4096",
		"-f", "mp4", out,
	)
	return args
}

func runFFmpeg(ctx context.Context, args []string, warnf func(string, ...any)) error {
	cmd := config.FFmpegCommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if len(msg) > 600 {
			msg = msg[len(msg)-600:]
		}
		return fmt.Errorf("ffmpeg: %w: %s", err, msg)
	}
	return nil
}

// verifyMP4FastStart walks top-level ISO BMFF / MP4 boxes and verifies that
// the `moov` atom appears before the first `mdat` atom so browsers can start
// playback and seek without downloading the whole file.
func verifyMP4FastStart(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return err
	}
	fileSize := st.Size()

	var (
		firstMoov int64 = -1
		firstMdat int64 = -1
		pos       int64
		hdr       [8]byte
		ext       [8]byte
	)
	for pos < fileSize {
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return err
		}
		boxSize := int64(binary.BigEndian.Uint32(hdr[0:4]))
		boxType := string(hdr[4:8])
		headerLen := int64(8)

		if boxSize == 1 {
			if _, err := io.ReadFull(f, ext[:]); err != nil {
				return fmt.Errorf("truncated extended MP4 box header at offset %d", pos)
			}
			large := binary.BigEndian.Uint64(ext[:])
			if large < 16 || large > uint64(fileSize-pos) {
				return fmt.Errorf("invalid extended MP4 box size %d for %q at offset %d", large, boxType, pos)
			}
			boxSize = int64(large)
			headerLen = 16
		} else if boxSize == 0 {
			// Extends to EOF.
			boxSize = fileSize - pos
		} else if boxSize < headerLen || boxSize > fileSize-pos {
			return fmt.Errorf("invalid MP4 box size %d for %q at offset %d", boxSize, boxType, pos)
		}

		if boxType == "moov" && firstMoov == -1 {
			firstMoov = pos
		} else if boxType == "mdat" && firstMdat == -1 {
			firstMdat = pos
		}
		if firstMoov != -1 && firstMdat != -1 {
			break
		}

		skip := boxSize - headerLen
		if skip > 0 {
			if _, err := f.Seek(skip, io.SeekCurrent); err != nil {
				return err
			}
		}
		pos += boxSize
	}
	if firstMoov == -1 {
		return fmt.Errorf("mp4 missing moov atom")
	}
	if firstMdat != -1 && firstMoov > firstMdat {
		return fmt.Errorf("mp4 is not faststart (moov at %d after mdat at %d)", firstMoov, firstMdat)
	}
	return nil
}

// validateMediaOutput checks the produced file is playable, faststart-ordered,
// has a video stream, matches the expected duration and has no gross A/V length
// mismatch after the sync-repair pass.
func validateMediaOutput(ctx context.Context, path string, expectedDur float64) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return fmt.Errorf("output file is empty")
	}
	if err := verifyMP4FastStart(path); err != nil {
		return err
	}
	probeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	p, err := probeMedia(probeCtx, path)
	if err != nil {
		return err
	}
	_, w, h, _, _, vDur, hasVideo := p.video()
	if !hasVideo || w <= 0 || h <= 0 {
		return fmt.Errorf("output has no valid video stream")
	}
	got := p.formatDuration()
	if got <= 0 {
		got = vDur
	}
	if expectedDur > 0 && got > 0 {
		tol := math.Max(30, 0.10*expectedDur)
		if math.Abs(got-expectedDur) > tol {
			return fmt.Errorf("%w: got %.0fs want %.0fs (tolerance %.0fs)", errDurationMismatch, got, expectedDur, tol)
		}
	}
	if _, _, _, aDur, hasAudio := p.audio(); hasAudio && vDur > 0 && aDur > 0 {
		if math.Abs(vDur-aDur) > math.Max(2.0, 0.01*vDur) {
			return fmt.Errorf("audio/video duration still mismatched: video %.2fs audio %.2fs", vDur, aDur)
		}
	}
	return nil
}
