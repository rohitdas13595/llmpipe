// Command latency-bench drives WAV files through a voice pipeline over the
// websocket transport and reports client-side mic-stop → first-playback latency.
//
// Usage:
//
//	go run ./cmd/latency-bench -dir ./testdata/wavs -url ws://127.0.0.1:8080/ws
//
// When -dir is empty, a short synthetic tone is sent instead. Pair with a running
// voicebot that has LATENCY_JSON=1 for server-side stage histograms.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func main() {
	dir := flag.String("dir", "", "directory of WAV files (16-bit PCM mono preferred)")
	url := flag.String("url", "ws://127.0.0.1:8080/ws", "voicebot websocket URL")
	out := flag.String("out", "", "optional CSV path for nightly artifacts")
	chunkMS := flag.Int("chunk-ms", 20, "PCM chunk size in milliseconds")
	sampleRate := flag.Int("rate", 16000, "sample rate when synthesizing tone")
	flag.Parse()

	files, err := listWAVs(*dir)
	if err != nil {
		log.Fatal(err)
	}
	if len(files) == 0 {
		pcm := tonePCM(*sampleRate, 800*time.Millisecond)
		files = []wavFile{{Name: "tone.wav", PCM: pcm, Rate: *sampleRate}}
		log.Printf("no -dir; using synthetic %d Hz tone (%d bytes)", *sampleRate, len(pcm))
	}

	var rows []stageRow
	for i, f := range files {
		log.Printf("[%d/%d] %s (%d bytes @ %d Hz)", i+1, len(files), f.Name, len(f.PCM), f.Rate)
		lat, err := driveOne(*url, f, *chunkMS)
		if err != nil {
			log.Printf("  error: %v", err)
			continue
		}
		rows = append(rows, lat...)
	}
	if len(rows) == 0 {
		log.Fatal("no successful runs")
	}
	printStats(rows)
	if *out != "" {
		if err := writeCSV(*out, rows); err != nil {
			log.Fatal(err)
		}
		log.Printf("wrote %s", *out)
	}
}

type wavFile struct {
	Name string
	PCM  []byte
	Rate int
}

func listWAVs(dir string) ([]wavFile, error) {
	if dir == "" {
		return nil, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []wavFile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(strings.ToLower(e.Name()), ".wav") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		pcm, rate, err := readWAV(path)
		if err != nil {
			log.Printf("skip %s: %v", path, err)
			continue
		}
		out = append(out, wavFile{Name: e.Name(), PCM: pcm, Rate: rate})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

type stageRow struct {
	File  string
	Stage string
	MS    float64
}

func driveOne(url string, f wavFile, chunkMS int) ([]stageRow, error) {
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	c, resp, err := dialer.Dial(url, http.Header{})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Close() }()

	done := make(chan struct{})
	var botStarted time.Time
	go func() {
		defer close(done)
		for {
			mt, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			if mt == websocket.BinaryMessage && botStarted.IsZero() && len(data) > 0 {
				botStarted = time.Now()
			}
		}
	}()

	start := time.Now()
	frame := f.Rate * 2 * chunkMS / 1000
	if frame < 2 {
		frame = 2
	}
	for i := 0; i < len(f.PCM); i += frame {
		end := i + frame
		if end > len(f.PCM) {
			end = len(f.PCM)
		}
		if err := c.WriteMessage(websocket.BinaryMessage, f.PCM[i:end]); err != nil {
			return nil, err
		}
		time.Sleep(time.Duration(chunkMS) * time.Millisecond)
	}
	_ = c.WriteMessage(websocket.TextMessage, []byte(`{"endUtterance":true}`))

	deadline := time.After(15 * time.Second)
	for botStarted.IsZero() {
		select {
		case <-done:
			if botStarted.IsZero() {
				return nil, fmt.Errorf("connection closed before bot audio")
			}
		case <-deadline:
			return nil, fmt.Errorf("timeout waiting for bot audio")
		case <-time.After(20 * time.Millisecond):
		}
	}
	total := botStarted.Sub(start).Seconds() * 1000
	_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	<-done
	return []stageRow{{File: f.Name, Stage: "mic_stop_to_first_playback_ms", MS: total}}, nil
}

func printStats(rows []stageRow) {
	by := map[string][]float64{}
	for _, r := range rows {
		by[r.Stage] = append(by[r.Stage], r.MS)
	}
	stages := make([]string, 0, len(by))
	for s := range by {
		stages = append(stages, s)
	}
	sort.Strings(stages)
	fmt.Println("stage,p50,p90,p99,n")
	for _, stage := range stages {
		vals := by[stage]
		sort.Float64s(vals)
		fmt.Printf("%s,%.1f,%.1f,%.1f,%d\n", stage, percentile(vals, 50), percentile(vals, 90), percentile(vals, 99), len(vals))
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	rank := (p / 100) * float64(len(sorted)-1)
	i := int(math.Floor(rank))
	frac := rank - float64(i)
	if i+1 >= len(sorted) {
		return sorted[i]
	}
	return sorted[i]*(1-frac) + sorted[i+1]*frac
}

func writeCSV(path string, rows []stageRow) error {
	// path comes from the explicit -out CLI flag.
	f, err := os.Create(path) //nolint:gosec // G304: user-supplied output path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := io.WriteString(f, "file,stage,ms\n"); err != nil {
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(f, "%s,%s,%.3f\n", r.File, r.Stage, r.MS); err != nil {
			return err
		}
	}
	return nil
}

func tonePCM(rate int, dur time.Duration) []byte {
	n := int(float64(rate) * dur.Seconds())
	out := make([]byte, n*2)
	const freq = 440.0
	for i := 0; i < n; i++ {
		v := int16(math.Sin(2*math.Pi*freq*float64(i)/float64(rate)) * 8000)
		binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
	}
	return out
}

// readWAV returns mono s16le PCM and sample rate from a minimal WAV file.
func readWAV(path string) ([]byte, int, error) {
	// path is a user-supplied WAV for the bench tool.
	b, err := os.ReadFile(path) //nolint:gosec // G304: user-supplied input path
	if err != nil {
		return nil, 0, err
	}
	if len(b) < 44 || string(b[0:4]) != "RIFF" || string(b[8:12]) != "WAVE" {
		return nil, 0, fmt.Errorf("not a WAV file")
	}
	rate := 16000
	var data []byte
	off := 12
	for off+8 <= len(b) {
		id := string(b[off : off+4])
		sz := int(binary.LittleEndian.Uint32(b[off+4 : off+8]))
		off += 8
		if off+sz > len(b) {
			break
		}
		chunk := b[off : off+sz]
		switch id {
		case "fmt ":
			if sz >= 16 {
				rate = int(binary.LittleEndian.Uint32(chunk[4:8]))
			}
		case "data":
			data = append([]byte(nil), chunk...)
		}
		off += sz
		if sz%2 == 1 {
			off++
		}
	}
	if len(data) == 0 {
		return nil, 0, fmt.Errorf("no data chunk")
	}
	return data, rate, nil
}
