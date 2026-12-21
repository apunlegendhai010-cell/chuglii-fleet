package channel

import "testing"

// TestClampTimestampInflation covers the timestamp-inflation guard: honest
// captures keep their probed duration, gappy captures (probed < wall) are
// untouched, and inflated container timestamps (measured ~2x wall on some
// source streams) are clamped to the wall-clock window.
func TestClampTimestampInflation(t *testing.T) {
	cases := []struct {
		name      string
		probed    float64
		wall      float64
		hasWall   bool
		want      float64
		wantClamp bool
	}{
		{"no wall reference keeps probed", 7209, 0, false, 7209, false},
		{"honest capture probed≈wall", 3605, 3600, true, 3605, false},
		{"slight overshoot within slack", 4500, 3600, true, 4500, false},
		{"gappy capture probed < wall untouched", 1200, 3600, true, 1200, false},
		{"inflated 2x clamped to wall", 7209, 3600, true, 3600, true},
		{"inflated 3x clamped to wall", 10804, 3600, true, 3600, true},
		{"zero wall never clamps", 7209, 0, true, 7209, false},
		{"zero probed never clamps", 0, 3600, true, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, clamped := clampTimestampInflation(tc.probed, tc.wall, tc.hasWall)
			if got != tc.want || clamped != tc.wantClamp {
				t.Errorf("clampTimestampInflation(%v, %v, %v) = (%v, %v), want (%v, %v)",
					tc.probed, tc.wall, tc.hasWall, got, clamped, tc.want, tc.wantClamp)
			}
		})
	}
}
