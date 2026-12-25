# stream-transcriber

Live transcription of a church service (or any live stream) using
[Mistral's Voxtral 3 realtime API](https://docs.mistral.ai/studio/audio),
with a built-in web page so people can follow the transcript live on
their phones, and an optional live translation pane.

## What it does

- Pulls the live audio from an online stream URL (YouTube live, HLS/m3u8,
  ...) via yt-dlp + ffmpeg, or records from a local microphone.
- Streams 16 kHz mono PCM to the Voxtral realtime transcription API over
  WebSocket.
- Prints the transcript to the console and serves it at
  `http://<host>:8765/` via Server-Sent Events; late joiners get the full
  transcript so far.
- Optionally translates the transcript live into a target language
  (`--translate`), shown in a second pane on the page.
- Saves the final transcript to `transcript_YYYY-MM-DD.txt` and the
  translation to `transcript_YYYY-MM-DD.<language>.txt`.

## Local run (no Docker)

```bash
pip install "mistralai[realtime]" sounddevice
sudo apt install ffmpeg && pip install yt-dlp   # for --stream mode
export MISTRAL_API_KEY="..."   # from console.mistral.ai

# microphone, no translation:
python live_transcriber.py --web

# online live stream with live translation to English:
python live_transcriber.py --stream "https://.../live" --web --translate "English"
```

If `--translate` is omitted, the target language can also be set with the
`TARGET_LANGUAGE` environment variable.

## Docker run

```bash
cp .env.example .env   # fill in MISTRAL_API_KEY, STREAM_URL, and optionally
                       # TARGET_LANGUAGE
docker compose up -d --build
```

The compose file joins an external `web-net` Docker network and publishes
no host ports, matching a Caddy reverse-proxy front door. Set
`TARGET_LANGUAGE` in `.env` to enable the translation pane.

## Reverse proxy (Caddy)

See `Caddyfile.example`. The `flush_interval -1` setting is required so
the SSE stream is not buffered.

## Notes

- The realtime model (`voxtral-mini-transcribe-realtime-3`) is billed
  per minute of audio, and translation uses a chat model
  (`mistral-small-latest`); check current pricing at
  <https://docs.mistral.ai/studio/audio>.
- Translation is sentence-by-sentence, capped at 3 concurrent requests, so
  it lags a sentence or two behind the transcript.
- Keep the web page behind your reverse proxy with authentication if you
  expose it beyond your LAN; do not open a raw port.
- Mic mode needs audio hardware and is meant for laptop/desktop use;
  in Docker, use `--stream` mode.
