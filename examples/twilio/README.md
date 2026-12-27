# Twilio Media Streams example

Runs a voicebot-compatible WebSocket server that speaks Twilio's Media Streams
protocol (μ-law @ 8 kHz, `start` / `media` / `stop` / `mark` / `clear`, DTMF).

## What it demonstrates

- `serializers.Twilio` encoding/decoding
- `transport/ws.MediaTransport` (serializer-driven WebSocket server)
- Interruption → Twilio `{"event":"clear","streamSid":...}`
- DTMF → pipeline interruption

The handler echoes a short PCM burst for every inbound media frame so you can
hear the loop without STT/LLM/TTS API keys. Wire a real voicebot pipeline the
same way `cmd/voicebot` does: `mt.Input()` → VAD → STT → user → LLM → TTS →
`mt.Output()`.

## Setup

1. Create a Twilio account and note `TWILIO_ACCOUNT_SID` / `TWILIO_AUTH_TOKEN`.
2. Expose this process publicly (ngrok, Cloudflare Tunnel, etc.):

   ```bash
   go run ./examples/twilio -addr :8080
   ngrok http 8080
   ```

3. In the Twilio console, set the phone number's **Voice** webhook to
   `POST https://<public-host>/twiml`.
4. Optional: pass `-public wss://<public-host>` so the TwiML `<Stream url>` uses
   a fixed host (needed when the webhook Host header is not the WSS name).
5. Call the number. Twilio opens a bidirectional Media Stream to `/ws`.

### TwiML

`/twiml` returns:

```xml
<Response>
  <Connect>
    <Stream url="wss://<public-host>/ws" />
  </Connect>
</Response>
```

## Manual checks

| Action | Expect |
|--------|--------|
| Call connects | Server logs a `/ws` upgrade; Twilio sends `connected` then `start` |
| Speak | Inbound `media` → pipeline `InputAudioRawFrame` → outbound `media` |
| Press a digit | `dtmf` → interruption → outbound `clear` |
| Hang up | Twilio `stop` → pipeline `EndFrame` |

## Related packages

- `internal/g711` — μ-law / A-law
- `internal/resample` — windowed-sinc 8/16/24/48 kHz
- `serializers` — `Twilio`, `Telnyx`, `Plivo`
- `transport/ws.MediaTransport` — serializer-driven server
