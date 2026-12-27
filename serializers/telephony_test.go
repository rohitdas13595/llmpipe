package serializers

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/rohitdas13595/llmpipe/frames"
	"github.com/rohitdas13595/llmpipe/internal/g711"
)

func TestTwilioMediaRoundTrip(t *testing.T) {
	s := NewTwilio("MZabc", 16000)
	pcm8 := make([]byte, 160*2) // 20 ms silence @ 8 kHz
	ulaw := g711.PCMToUlaw(pcm8)
	inbound, _ := json.Marshal(map[string]any{
		"event":     "media",
		"streamSid": "MZabc",
		"media":     map[string]any{"payload": base64.StdEncoding.EncodeToString(ulaw)},
	})
	f, err := s.Deserialize(inbound)
	if err != nil {
		t.Fatal(err)
	}
	audio, ok := f.(*frames.InputAudioRawFrame)
	if !ok || audio.SampleRate != 16000 || len(audio.Audio) < 300 {
		t.Fatalf("audio = %#v", f)
	}

	out, err := s.Serialize(&frames.TTSAudioRawFrame{Audio: audio.Audio, SampleRate: 16000, NumChannels: 1})
	if err != nil {
		t.Fatal(err)
	}
	var msg map[string]any
	if err := json.Unmarshal(out, &msg); err != nil {
		t.Fatal(err)
	}
	if msg["event"] != "media" || msg["streamSid"] != "MZabc" {
		t.Fatalf("out = %s", out)
	}
	media := msg["media"].(map[string]any)
	raw, _ := base64.StdEncoding.DecodeString(media["payload"].(string))
	if len(raw) < 150 || len(raw) > 170 {
		t.Fatalf("μ-law bytes = %d, want ~160", len(raw))
	}
}

func TestTwilioClearAndDTMF(t *testing.T) {
	s := NewTwilio("MZabc", 16000)
	clear := s.ClearPayload()
	if !strings.Contains(string(clear), `"event":"clear"`) || !strings.Contains(string(clear), "MZabc") {
		t.Fatalf("clear = %s", clear)
	}
	out, err := s.Serialize(&frames.InterruptionFrame{})
	if err != nil || string(out) != string(clear) {
		t.Fatalf("interrupt serialize = %s err=%v", out, err)
	}

	start, _ := json.Marshal(map[string]any{
		"event": "start", "streamSid": "MZnew",
		"start": map[string]any{"streamSid": "MZnew"},
	})
	f, err := s.Deserialize(start)
	if err != nil {
		t.Fatal(err)
	}
	if s.StreamSID != "MZnew" {
		t.Fatalf("stream sid = %s", s.StreamSID)
	}
	if ev, ok := f.(*frames.StreamEventFrame); !ok || ev.Event != "start" {
		t.Fatalf("start frame = %#v", f)
	}

	dtmf, _ := json.Marshal(map[string]any{
		"event": "dtmf", "dtmf": map[string]any{"digit": "5"},
	})
	f, err = s.Deserialize(dtmf)
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Digit != "5" {
		t.Fatalf("dtmf = %#v", f)
	}

	mark, _ := json.Marshal(map[string]any{
		"event": "mark", "mark": map[string]any{"name": "t1"},
	})
	f, err = s.Deserialize(mark)
	if err != nil {
		t.Fatal(err)
	}
	if ev, ok := f.(*frames.StreamEventFrame); !ok || ev.MarkName != "t1" {
		t.Fatalf("mark = %#v", f)
	}
}

func TestTwilioFixtureByteExactClear(t *testing.T) {
	s := NewTwilio("MZXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX", 8000)
	got := string(s.ClearPayload())
	want := `{"event":"clear","streamSid":"MZXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"}`
	if got != want {
		t.Fatalf("clear = %s want %s", got, want)
	}
}

func TestTelnyxPCMUAndPCMA(t *testing.T) {
	for _, enc := range []string{EncodingPCMU, EncodingPCMA} {
		s := NewTelnyx("stream-1", enc, 16000)
		pcm := make([]byte, 320)
		out, err := s.Serialize(&frames.TTSAudioRawFrame{Audio: pcm, SampleRate: 16000})
		if err != nil {
			t.Fatal(err)
		}
		var msg map[string]any
		_ = json.Unmarshal(out, &msg)
		if msg["event"] != "media" {
			t.Fatalf("%s: %s", enc, out)
		}
		clear := string(s.ClearPayload())
		if clear != `{"event":"clear"}` {
			t.Fatalf("clear = %s", clear)
		}
	}
}

func TestTelnyxDTMF(t *testing.T) {
	s := NewTelnyx("", EncodingPCMU, 16000)
	raw, _ := json.Marshal(map[string]any{"event": "dtmf", "dtmf": map[string]any{"digit": "*"}})
	f, err := s.Deserialize(raw)
	if err != nil {
		t.Fatal(err)
	}
	if d, ok := f.(*frames.InputDTMFFrame); !ok || d.Digit != "*" {
		t.Fatalf("%#v", f)
	}
}

func TestPlivoPlayAudioAndClear(t *testing.T) {
	s := NewPlivo("stream-plivo", 16000)
	pcm := make([]byte, 320)
	out, err := s.Serialize(&frames.TTSAudioRawFrame{Audio: pcm, SampleRate: 16000})
	if err != nil {
		t.Fatal(err)
	}
	var msg map[string]any
	_ = json.Unmarshal(out, &msg)
	if msg["event"] != "playAudio" || msg["streamId"] != "stream-plivo" {
		t.Fatalf("%s", out)
	}
	media := msg["media"].(map[string]any)
	if media["contentType"] != "audio/x-mulaw" {
		t.Fatalf("media = %#v", media)
	}
	clear := string(s.ClearPayload())
	want := `{"event":"clearAudio","streamId":"stream-plivo"}`
	if clear != want {
		t.Fatalf("clear = %s want %s", clear, want)
	}
	out, err = s.Serialize(&frames.InterruptionFrame{})
	if err != nil || string(out) != want {
		t.Fatalf("interrupt = %s err=%v", out, err)
	}
}

func TestPlivoInboundMedia(t *testing.T) {
	s := NewPlivo("s1", 8000)
	ulaw := g711.PCMToUlaw(make([]byte, 160*2))
	raw, _ := json.Marshal(map[string]any{
		"event": "media",
		"media": map[string]any{"payload": base64.StdEncoding.EncodeToString(ulaw)},
	})
	f, err := s.Deserialize(raw)
	if err != nil {
		t.Fatal(err)
	}
	a, ok := f.(*frames.InputAudioRawFrame)
	if !ok || a.SampleRate != 8000 || len(a.Audio) != 320 {
		t.Fatalf("%#v", f)
	}
}
