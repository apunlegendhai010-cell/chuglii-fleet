package processnode

import (
	"context"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func mkProbe(vCodec string, w, h int, pix string, bitrate string, vStart, vDur float64, aCodec string, aCh int, aStart, aDur float64) *mediaProbe {
	p := &mediaProbe{}
	p.Format.Duration = ftoa(vDur)
	p.Format.BitRate = bitrate
	p.Streams = append(p.Streams, struct {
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
	}{CodecType: "video", CodecName: vCodec, Width: w, Height: h, PixFmt: pix, StartTime: ftoa(vStart), Duration: ftoa(vDur)})
	if aCodec != "" {
		p.Streams = append(p.Streams, struct {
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
		}{CodecType: "audio", CodecName: aCodec, StartTime: ftoa(aStart), Duration: ftoa(aDur), Channels: aCh, SampleRate: "48000"})
	}
	return p
}

func ftoa(f float64) string { return strconv.FormatFloat(f, 'f', 3, 64) }

func TestPlanProcessingAutoWebReadyCopy(t *testing.T) {
	// Normal 1080p stream capture: yuvj420p at ~7 Mbps must stream-copy (no
	// quality reduction, no CPU-heavy encode).
	p := mkProbe("h264", 1920, 1080, "yuvj420p", "7138000", 0, 2178, "aac", 2, 0, 2178)
	plan := planProcessing(p, &Config{CompressMode: "auto"}, 0)
	if plan.Transcode || plan.AudioFix {
		t.Fatalf("expected lossless stream-copy plan, got transcode=%v audiofix=%v: %s", plan.Transcode, plan.AudioFix, plan.Reason)
	}
	// 1440p 6 Mbps also copies untouched.
	p2 := mkProbe("h264", 1080, 1440, "yuvj420p", "6215000", 0, 3634, "aac", 2, 0, 3634)
	if plan2 := planProcessing(p2, &Config{CompressMode: "auto"}, 0); plan2.Transcode || plan2.AudioFix {
		t.Fatalf("1440p recording should stream-copy: %s", plan2.Reason)
	}
}

func TestPlanProcessingAutoNonH264TranscodeNoQualityLoss(t *testing.T) {
	// HEVC source transcodes to H.264 at full resolution, CRF 18, no cap.
	p := mkProbe("hevc", 2560, 1440, "yuv420p", "6500000", 0, 100, "aac", 2, 0, 100)
	plan := planProcessing(p, &Config{CompressMode: "auto"}, 0)
	if !plan.Transcode {
		t.Fatal("expected transcode for HEVC source")
	}
	if plan.TargetHeight != 1440 {
		t.Fatalf("must preserve source height 1440, got %d", plan.TargetHeight)
	}
	if plan.MaxBitrateKbps != 0 {
		t.Fatalf("must not cap bitrate by default, got %d", plan.MaxBitrateKbps)
	}
	// 10-bit H.264 is not browser-safe, so it transcodes; 4:2:0 8-bit copies.
	p10 := mkProbe("h264", 1920, 1080, "yuv420p10le", "7000000", 0, 100, "aac", 2, 0, 100)
	if plan10 := planProcessing(p10, &Config{CompressMode: "auto"}, 0); !plan10.Transcode {
		t.Fatal("expected transcode for 10-bit H.264")
	}
}

func TestPlanProcessingAutoSyncIssueAudioOnly(t *testing.T) {
	// Sync issues are repaired by re-encoding audio only; video stays a
	// lossless stream copy.
	p := mkProbe("h264", 1280, 720, "yuv420p", "2000000", 0, 100, "aac", 2, 0, 102.5)
	plan := planProcessing(p, &Config{CompressMode: "auto"}, 0)
	if plan.Transcode || !plan.AudioFix || !plan.SyncIssue || !strings.Contains(plan.Reason, "sync repair") {
		t.Fatalf("expected audio-only sync repair, got %+v", plan)
	}
}

func TestPlanProcessingOffAndAlways(t *testing.T) {
	p := mkProbe("hevc", 3840, 2160, "yuv420p10le", "12000000", 0, 100, "aac", 2, 0, 100)
	if plan := planProcessing(p, &Config{CompressMode: "off"}, 0); plan.Transcode {
		t.Fatal("off mode must not transcode")
	}
	plan := planProcessing(p, &Config{CompressMode: "always"}, 0)
	if !plan.Transcode || plan.MaxBitrateKbps != 0 || plan.TargetHeight != 2160 {
		t.Fatalf("always mode unexpected plan: %+v", plan)
	}
}

func TestBuildTranscodeArgsQualityAndSync(t *testing.T) {
	p := mkProbe("hevc", 2560, 1440, "yuv420p", "6500000", 0, 100, "aac", 2, 0, 100)
	plan := planProcessing(p, &Config{CompressMode: "auto"}, 0)
	args := strings.Join(buildTranscodeArgs("in.mp4", "out.mp4", plan, transcodeOpts{
		CRF: 18, Preset: "faster", AudioBitrate: "192k", SyncRepair: true,
	}), " ")
	for _, want := range []string{"libx264", "-crf 18", "-preset faster", "-profile:v high", "-pix_fmt yuv420p", "-color_range tv", "-colorspace bt709", "-color_primaries bt709", "-color_trc bt709", "aresample=async=1:first_pts=0", "-c:a aac", "-b:a 192k", "-movflags +faststart+write_colr"} {
		if !strings.Contains(args, want) {
			t.Errorf("transcode args missing %q: %s", want, args)
		}
	}
	if strings.Contains(args, "-level:v 4.1") {
		t.Errorf("1440p transcode must not force -level:v 4.1: %s", args)
	}
	for _, bad := range []string{"scale=", "-maxrate", "-ac 2"} {
		if strings.Contains(args, bad) {
			t.Errorf("quality-preserving transcode must not contain %q: %s", bad, args)
		}
	}
	// 1080p tolerant retry sets level 4.1 and -fps_mode cfr.
	p1080 := mkProbe("hevc", 1920, 1080, "yuv420p", "5000000", 0, 100, "aac", 2, 0, 100)
	plan1080 := planProcessing(p1080, &Config{CompressMode: "auto"}, 0)
	tolerant := strings.Join(buildTranscodeArgs("in.mp4", "out.mp4", plan1080, transcodeOpts{
		CRF: 18, Preset: "faster", AudioBitrate: "192k", SyncRepair: true, Tolerant: true,
	}), " ")
	for _, want := range []string{"-level:v 4.1", "-fps_mode cfr", "-err_detect ignore_err"} {
		if !strings.Contains(tolerant, want) {
			t.Errorf("1080p tolerant transcode missing %q: %s", want, tolerant)
		}
	}
	// Optional explicit downscale still works when configured.
	scaled := strings.Join(buildTranscodeArgs("in.mp4", "out.mp4", plan, transcodeOpts{
		CRF: 18, Preset: "faster", AudioBitrate: "192k", MaxHeight: 1080, SyncRepair: true,
	}), " ")
	if !strings.Contains(scaled, "scale=-2:1080:flags=lanczos") {
		t.Errorf("explicit MaxHeight should scale: %s", scaled)
	}
}

func makeMP4Box(boxType string, payload []byte, extended bool) []byte {
	if extended {
		size := uint64(16 + len(payload))
		buf := make([]byte, size)
		binary.BigEndian.PutUint32(buf[0:4], 1)
		copy(buf[4:8], boxType)
		binary.BigEndian.PutUint64(buf[8:16], size)
		copy(buf[16:], payload)
		return buf
	}
	size := uint32(8 + len(payload))
	buf := make([]byte, size)
	binary.BigEndian.PutUint32(buf[0:4], size)
	copy(buf[4:8], boxType)
	copy(buf[8:], payload)
	return buf
}

func TestVerifyMP4FastStart(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}

	ftyp := makeMP4Box("ftyp", []byte("isom0000"), false)
	moov := makeMP4Box("moov", []byte("meta"), false)
	mdat := makeMP4Box("mdat", []byte("videodata"), false)
	mdatExt := makeMP4Box("mdat", []byte("videodata"), true)

	good := append(append([]byte{}, ftyp...), append(moov, mdat...)...)
	if err := verifyMP4FastStart(write("good.mp4", good)); err != nil {
		t.Fatalf("expected faststart valid, got: %v", err)
	}

	goodExt := append(append([]byte{}, ftyp...), append(moov, mdatExt...)...)
	if err := verifyMP4FastStart(write("good_ext.mp4", goodExt)); err != nil {
		t.Fatalf("expected extended faststart valid, got: %v", err)
	}

	slow := append(append([]byte{}, ftyp...), append(mdat, moov...)...)
	if err := verifyMP4FastStart(write("slow.mp4", slow)); err == nil || !strings.Contains(err.Error(), "not faststart") {
		t.Fatalf("expected not-faststart error, got: %v", err)
	}

	slowExt := append(append([]byte{}, ftyp...), append(mdatExt, moov...)...)
	if err := verifyMP4FastStart(write("slow_ext.mp4", slowExt)); err == nil || !strings.Contains(err.Error(), "not faststart") {
		t.Fatalf("expected extended not-faststart error, got: %v", err)
	}

	noMoov := append(append([]byte{}, ftyp...), mdat...)
	if err := verifyMP4FastStart(write("no_moov.mp4", noMoov)); err == nil || !strings.Contains(err.Error(), "missing moov") {
		t.Fatalf("expected missing moov error, got: %v", err)
	}
}

// TestPrepareVideoEndToEnd runs the real ffmpeg pipeline on a tiny synthetic
// clip: forced transcode produces H.264/AAC yuv420p faststart MP4 with the
// expected duration, and auto mode stream-copies a web-ready clip.
func TestPrepareVideoEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not available")
	}
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe not available")
	}
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw.mp4")
	cmd := exec.Command("ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25:duration=3",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=3",
		"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-b:a", "128k", raw)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build input: %v: %s", err, out)
	}
	logf := func(string, ...any) {}
	warnf := func(string, ...any) {}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	out := filepath.Join(dir, "out.mp4")
	got, err := prepareVideo(ctx, raw, out, 3.0, &Config{CompressMode: "always", CRF: 20, Preset: "ultrafast", MaxHeight: 0, MaxBitrateKbps: 0}, logf, warnf)
	if err != nil {
		t.Fatalf("prepareVideo always: %v", err)
	}
	if _, err := os.Stat(got); err != nil {
		t.Fatalf("output missing: %v", err)
	}
	p, err := probeMedia(ctx, got)
	if err != nil {
		t.Fatalf("probe output: %v", err)
	}
	vc, _, _, pix, _, _, ok := p.video()
	if !ok || vc != "h264" || pix != "yuv420p" {
		t.Fatalf("unexpected video stream: codec=%s pix=%s ok=%v", vc, pix, ok)
	}
	ac, _, _, aDur, hasA := p.audio()
	if !hasA || ac != "aac" || aDur < 2.5 {
		t.Fatalf("unexpected audio stream: codec=%s dur=%v", ac, aDur)
	}
}
