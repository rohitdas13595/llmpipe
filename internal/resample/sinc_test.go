package resample

import (
	"encoding/binary"
	"math"
	"testing"
)

func TestSincIdentity(t *testing.T) {
	pcm := tone(16000, 440, 0.05)
	out := SincS16LE(pcm, 16000, 16000)
	if len(out) != len(pcm) {
		t.Fatalf("len %d != %d", len(out), len(pcm))
	}
	for i := range pcm {
		if out[i] != pcm[i] {
			t.Fatalf("byte %d changed", i)
		}
	}
}

func TestSincLength8kTo16k(t *testing.T) {
	pcm := tone(8000, 400, 0.1)
	out := SincS16LE(pcm, 8000, 16000)
	want := (len(pcm) / 2) * 2
	if len(out)/2 < want-2 || len(out)/2 > want+2 {
		t.Fatalf("samples = %d, want ~%d", len(out)/2, want)
	}
}

func TestSincAttenuatesAboveNyquist(t *testing.T) {
	// A 6 kHz tone at 16 kHz sits above the 4 kHz Nyquist of 8 kHz output.
	// After a proper low-pass, residual energy must be far below the input.
	pcm := tone(16000, 6000, 0.1)
	inE := energy(pcm)
	out := SincS16LE(pcm, 16000, 8000)
	outE := energy(out)
	if outE > inE*0.05 {
		t.Fatalf("alias energy too high: out=%f in=%f ratio=%f", outE, inE, outE/inE)
	}
	// Linear interpolation keeps much more of the aliased energy.
	lin := LinearS16LE(pcm, 16000, 8000)
	if energy(lin) <= outE*2 {
		t.Fatalf("expected linear to retain more alias energy than sinc")
	}
}

func TestSincFallbackUnsupportedRate(t *testing.T) {
	pcm := tone(16000, 440, 0.02)
	out := SincS16LE(pcm, 16000, 22050)
	lin := LinearS16LE(pcm, 16000, 22050)
	if len(out) != len(lin) {
		t.Fatalf("fallback length %d != linear %d", len(out), len(lin))
	}
}

func TestSincRatePairs(t *testing.T) {
	rates := []int{8000, 16000, 24000, 48000}
	for _, from := range rates {
		for _, to := range rates {
			if from == to {
				continue
			}
			pcm := tone(from, 440, 0.02)
			out := SincS16LE(pcm, from, to)
			want := int(math.Round(float64(len(pcm)/2) * float64(to) / float64(from)))
			got := len(out) / 2
			if abs(got-want) > 1 {
				t.Fatalf("%d→%d samples=%d want=%d", from, to, got, want)
			}
		}
	}
}

func tone(sr int, hz float64, secs float64) []byte {
	n := int(float64(sr) * secs)
	out := make([]byte, n*2)
	for i := 0; i < n; i++ {
		v := int16(16000 * math.Sin(2*math.Pi*hz*float64(i)/float64(sr)))
		binary.LittleEndian.PutUint16(out[2*i:], uint16(v))
	}
	return out
}

func energy(pcm []byte) float64 {
	var e float64
	for i := 0; i+1 < len(pcm); i += 2 {
		s := float64(int16(binary.LittleEndian.Uint16(pcm[i:])))
		e += s * s
	}
	return e
}

func abs(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
