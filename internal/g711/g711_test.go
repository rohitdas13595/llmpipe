package g711

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestUlawRoundTripSilence(t *testing.T) {
	pcm := make([]byte, 160*2) // 20 ms @ 8 kHz
	ulaw := PCMToUlaw(pcm)
	if len(ulaw) != 160 {
		t.Fatalf("ulaw len = %d", len(ulaw))
	}
	back := UlawToPCM(ulaw)
	if len(back) != len(pcm) {
		t.Fatalf("pcm len = %d", len(back))
	}
	// Silence encodes to a non-zero μ-law code; decoded magnitude stays small.
	for i := 0; i < len(back); i += 2 {
		s := int16(binary.LittleEndian.Uint16(back[i:]))
		if s > 8 || s < -8 {
			t.Fatalf("silence sample %d = %d", i/2, s)
		}
	}
}

func TestAlawRoundTripTone(t *testing.T) {
	samples := []int16{1000, -1000, 8000, -8000}
	pcm := make([]byte, 8)
	for i, s := range samples {
		binary.LittleEndian.PutUint16(pcm[2*i:], uint16(s))
	}
	alaw := PCMToAlaw(pcm)
	back := AlawToPCM(alaw)
	for i := 0; i < 4; i++ {
		orig := int16(binary.LittleEndian.Uint16(pcm[2*i:]))
		got := int16(binary.LittleEndian.Uint16(back[2*i:]))
		diff := int(orig) - int(got)
		if diff < 0 {
			diff = -diff
		}
		// G.711 is lossy; allow ~2% of full scale.
		if diff > 700 {
			t.Fatalf("sample %d: orig=%d got=%d diff=%d", i, orig, got, diff)
		}
	}
}

func TestUlawKnownVector(t *testing.T) {
	// Standard μ-law: 0xFF decodes near 0; 0x7F near 0 with opposite bias.
	pcm := UlawToPCM([]byte{0xFF, 0x7F})
	s0 := int16(binary.LittleEndian.Uint16(pcm[0:]))
	s1 := int16(binary.LittleEndian.Uint16(pcm[2:]))
	if s0 != 0 && s0 != -1 && s0 != 1 {
		// Table decode of 0xFF is 0 for our port.
		if abs16(s0) > 4 {
			t.Fatalf("0xFF → %d", s0)
		}
	}
	if abs16(s1) > 4 {
		t.Fatalf("0x7F → %d", s1)
	}
	_ = s0
}

func TestPCMToUlawDropsOddByte(t *testing.T) {
	pcm := []byte{0, 0, 0}
	if got := PCMToUlaw(pcm); len(got) != 1 {
		t.Fatalf("len = %d", len(got))
	}
}

func TestTablesMatchEncodeDecode(t *testing.T) {
	// Encode→decode→encode should be stable for mid-range samples.
	for _, s := range []int16{0, 100, -100, 1000, -1000, 5000, -5000, 20000, -20000} {
		pcm := make([]byte, 2)
		binary.LittleEndian.PutUint16(pcm, uint16(s))
		ulaw := PCMToUlaw(pcm)
		back := UlawToPCM(ulaw)
		got := int16(binary.LittleEndian.Uint16(back))
		diff := int(s) - int(got)
		if diff < 0 {
			diff = -diff
		}
		if diff > 300 {
			t.Fatalf("sample %d → %d (diff %d)", s, got, diff)
		}
		// Re-encode the decoded sample; code must stick.
		ulaw2 := PCMToUlaw(back)
		if ulaw2[0] != ulaw[0] {
			t.Fatalf("encode unstable for %d: %#x vs %#x", s, ulaw[0], ulaw2[0])
		}
	}
}

func TestDistinctCodecs(t *testing.T) {
	pcm := make([]byte, 4)
	binary.LittleEndian.PutUint16(pcm, 5000)
	if bytes.Equal(PCMToUlaw(pcm), PCMToAlaw(pcm)) {
		t.Fatal("μ-law and A-law encodings unexpectedly identical")
	}
}

func abs16(v int16) int {
	if v < 0 {
		return int(-v)
	}
	return int(v)
}
