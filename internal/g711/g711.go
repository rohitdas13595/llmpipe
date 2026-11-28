// Package g711 converts between 16-bit PCM and G.711 μ-law / A-law.
//
// Portions derived from Pipecat (https://github.com/pipecat-ai/pipecat),
// src/pipecat/audio/g711.py
// Copyright (c) 2024–2026, Daily. BSD 2-Clause (see THIRD_PARTY_NOTICES.md).
// Modifications Copyright (c) 2026 Rohit Kumar Das, AGPL-3.0.
package g711

import "encoding/binary"

var (
	ulawToPCM [256]int16
	alawToPCM [256]int16
	pcmToUlaw [65536]byte
	pcmToAlaw [65536]byte
)

func init() {
	for i := 0; i < 256; i++ {
		ulawToPCM[i] = decodeUlaw(byte(i))
		alawToPCM[i] = decodeAlaw(byte(i))
	}
	for i := 0; i < 65536; i++ {
		s := int16(i)
		pcmToUlaw[i] = encodeUlaw(s)
		pcmToAlaw[i] = encodeAlaw(s)
	}
}

func decodeUlaw(u byte) int16 {
	u = ^u
	sign := u & 0x80
	segment := int((u >> 4) & 0x07)
	mag := (int(u&0x0F)<<3 + 0x84) << segment
	mag -= 0x84
	if sign != 0 {
		return int16(-mag)
	}
	return int16(mag)
}

func encodeUlaw(sample int16) byte {
	s := int(sample) >> 2
	sign := 0
	if s < 0 {
		sign = 0x7F
		s = -s
	} else {
		sign = 0xFF
	}
	mag := s + 0x21
	if mag > 0x1FFF {
		mag = 0x1FFF
	}
	segment := 0
	for segment < 8 && mag > ulawSegmentEnds[segment] {
		segment++
	}
	var code int
	if segment > 7 {
		code = 0x7F
	} else {
		code = (segment << 4) | ((mag >> (segment + 1)) & 0x0F)
	}
	return byte(code ^ sign)
}

var ulawSegmentEnds = [...]int{0x3F, 0x7F, 0xFF, 0x1FF, 0x3FF, 0x7FF, 0xFFF, 0x1FFF}

func decodeAlaw(a byte) int16 {
	a ^= 0x55
	sign := a & 0x80
	segment := int((a >> 4) & 0x07)
	mag := int(a&0x0F)<<4 + 8
	if segment != 0 {
		mag += 0x100
	}
	if segment > 1 {
		mag <<= segment - 1
	}
	if sign != 0 {
		return int16(mag)
	}
	return int16(-mag)
}

func encodeAlaw(sample int16) byte {
	s := int(sample) >> 3
	xor := 0xD5
	mag := s
	if s < 0 {
		mag = -s - 1
		xor = 0x55
	}
	if mag > 0xFFF {
		mag = 0xFFF
	}
	segment := 0
	for segment < 8 && mag > alawSegmentEnds[segment] {
		segment++
	}
	shift := segment
	if shift < 1 {
		shift = 1
	}
	code := (segment << 4) | ((mag >> shift) & 0x0F)
	return byte(code ^ xor)
}

var alawSegmentEnds = [...]int{0x1F, 0x3F, 0x7F, 0xFF, 0x1FF, 0x3FF, 0x7FF, 0xFFF}

// UlawToPCM converts μ-law bytes to little-endian 16-bit PCM.
func UlawToPCM(ulaw []byte) []byte {
	out := make([]byte, len(ulaw)*2)
	for i, b := range ulaw {
		binary.LittleEndian.PutUint16(out[2*i:], uint16(ulawToPCM[b]))
	}
	return out
}

// PCMToUlaw converts little-endian 16-bit PCM to μ-law.
// Odd trailing bytes are dropped.
func PCMToUlaw(pcm []byte) []byte {
	n := len(pcm) / 2
	out := make([]byte, n)
	for i := 0; i < n; i++ {
		out[i] = pcmToUlaw[binary.LittleEndian.Uint16(pcm[2*i:])]
	}
	return out
}

// AlawToPCM converts A-law bytes to little-endian 16-bit PCM.
func AlawToPCM(alaw []byte) []byte {
	out := make([]byte, len(alaw)*2)
	for i, b := range alaw {
		binary.LittleEndian.PutUint16(out[2*i:], uint16(alawToPCM[b]))
	}
	return out
}

// PCMToAlaw converts little-endian 16-bit PCM to A-law.
// Odd trailing bytes are dropped.
func PCMToAlaw(pcm []byte) []byte {
	n := len(pcm) / 2
	out := make([]byte, n)
	for i := 0; i < n; i++ {
		out[i] = pcmToAlaw[binary.LittleEndian.Uint16(pcm[2*i:])]
	}
	return out
}
