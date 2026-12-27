package resample

import (
	"encoding/binary"
	"math"
)

// Supported telephony / voice rates for the windowed-sinc path.
var TelephonyRates = []int{8000, 16000, 24000, 48000}

// SincS16LE resamples mono 16-bit LE PCM with a windowed-sinc (Kaiser) filter.
// It is intended for 8 / 16 / 24 / 48 kHz conversions used by telephony
// serializers. Same-rate input is returned as a copy. Unsupported rates fall
// back to LinearS16LE.
//
// Portions of the filter design follow the polyphase windowed-sinc approach
// used by Pipecat's SincAudioResampler (pipecat-ai/pipecat,
// src/pipecat/audio/resamplers/sinc_resampler.py). Copyright (c) 2024–2026,
// Daily. BSD 2-Clause (see THIRD_PARTY_NOTICES.md). Modifications Copyright
// (c) 2026 Rohit Kumar Das, AGPL-3.0.
func SincS16LE(pcm []byte, fromRate, toRate int) []byte {
	if len(pcm) < 2 || fromRate <= 0 || toRate <= 0 {
		return append([]byte(nil), pcm...)
	}
	if fromRate == toRate {
		return append([]byte(nil), pcm...)
	}
	if !supportedRate(fromRate) || !supportedRate(toRate) {
		return LinearS16LE(pcm, fromRate, toRate)
	}
	nIn := len(pcm) / 2
	nOut := int(math.Round(float64(nIn) * float64(toRate) / float64(fromRate)))
	if nOut < 1 {
		nOut = 1
	}
	in := make([]float64, nIn)
	for i := 0; i < nIn; i++ {
		in[i] = float64(int16(binary.LittleEndian.Uint16(pcm[2*i:])))
	}

	// Cutoff at 90% of the lower Nyquist, measured in input-sample units.
	fc := 0.45 * float64(minInt(fromRate, toRate)) / float64(fromRate)
	half := 64
	h := make([]float64, 2*half+1)
	var sum float64
	for i := 0; i <= 2*half; i++ {
		x := float64(i - half)
		xn := float64(i-half) / float64(half)
		w := kaiser(xn, 9)
		c := sinc(2*fc*x) * 2 * fc * w
		h[i] = c
		sum += c
	}
	if sum != 0 {
		for i := range h {
			h[i] /= sum
		}
	}

	ratio := float64(fromRate) / float64(toRate)
	out := make([]float64, nOut)
	for i := 0; i < nOut; i++ {
		src := float64(i) * ratio
		left := int(math.Floor(src))
		frac := src - float64(left)
		var acc float64
		for k := -half; k <= half; k++ {
			idx := left + k
			if idx < 0 || idx >= nIn {
				continue
			}
			// Linearly interpolate the filter at (k - frac).
			pos := float64(k) - frac
			base := pos + float64(half)
			i0 := int(math.Floor(base))
			f := base - float64(i0)
			var c float64
			switch {
			case i0 < 0 || i0 >= len(h):
				c = 0
			case i0 == len(h)-1:
				c = h[i0]
			default:
				c = h[i0]*(1-f) + h[i0+1]*f
			}
			acc += in[idx] * c
		}
		out[i] = acc
	}

	raw := make([]byte, nOut*2)
	for i, v := range out {
		if v > 32767 {
			v = 32767
		} else if v < -32768 {
			v = -32768
		}
		s := int16(math.Round(v))
		raw[2*i] = byte(s)
		raw[2*i+1] = byte(s >> 8)
	}
	return raw
}

func supportedRate(r int) bool {
	for _, v := range TelephonyRates {
		if v == r {
			return true
		}
	}
	return false
}

func sinc(x float64) float64 {
	if math.Abs(x) < 1e-12 {
		return 1
	}
	return math.Sin(math.Pi*x) / (math.Pi * x)
}

func kaiser(x, beta float64) float64 {
	if x < 0 {
		x = -x
	}
	if x > 1 {
		return 0
	}
	a := beta * math.Sqrt(1-x*x)
	return besselI0(a) / besselI0(beta)
}

func besselI0(x float64) float64 {
	var sum, term float64 = 1, 1
	half := x / 2
	for k := 1; k < 40; k++ {
		term *= (half / float64(k)) * (half / float64(k))
		sum += term
		if term < 1e-14*sum {
			break
		}
	}
	return sum
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
