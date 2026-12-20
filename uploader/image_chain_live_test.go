package uploader

import (
	"image"
	"image/color"
	"image/jpeg"
	"os"
	"path/filepath"
	"testing"
)

// TestLiveImageChainUpload runs the same image-host fan-out the processor uses
// for thumbnails and prints what each host answered — which is what decides
// whether a thumbnail lands while Catbox 412s and Pixhost's DNS blips.
//
// Guarded by GOFILE_LIVE=1 (the probe workflow sets it).
func TestLiveImageChainUpload(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "chain-probe.jpg")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	img := image.NewRGBA(image.Rect(0, 0, 64, 64))
	for y := 0; y < 64; y++ {
		for x := 0; x < 64; x++ {
			img.Set(x, y, color.RGBA{uint8(x * 4), uint8(y * 4), 128, 255})
		}
	}
	if err := jpeg.Encode(f, img, nil); err != nil {
		t.Fatal(err)
	}
	f.Close()

	m := NewMultiImageUploader()
	jobs := m.configuredImageHosts(path)
	t.Logf("configured image hosts: %d", len(jobs))
	for _, j := range jobs {
		url, err := j.fn(path)
		if err != nil {
			t.Logf("  %-14s FAIL: %v", j.name, err)
		} else {
			t.Logf("  %-14s OK: %s", j.name, url)
		}
	}

	sess := m.StartAll(path, nil)
	url, host, ok := sess.WaitForPrimary()
	t.Logf("WaitForPrimary -> ok=%v host=%q url=%q", ok, host, url)
	if !ok {
		t.Fatalf("no image host succeeded within the wait budget")
	}
}
