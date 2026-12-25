"""
Live transcriber for a church service using Mistral's Voxtral 3 realtime API.

Two modes:
  python live_transcriber.py                        # microphone
  python live_transcriber.py --stream "<stream URL>"  # online live stream

Add --web to serve a live transcript page on your local network:
  http://<this-machine's-ip>:8765/

Add --translate "<language>" to also show a live translation next to the
transcript, e.g. --translate "English" or --translate "Dutch".

Streams 16-bit mono PCM to Mistral over WebSocket, prints the transcript while
people speak, serves it to browsers via Server-Sent Events, and saves the
final text to a file.

Setup (on a laptop, desktop, or a homelab server):

    pip install "mistralai[realtime]" sounddevice
    # for --stream mode you also need ffmpeg and yt-dlp on PATH:
    #   sudo apt install ffmpeg && pip install yt-dlp
    export MISTRAL_API_KEY="..."   # key from console.mistral.ai

Notes:
- For a YouTube live stream, pass the watch page URL; yt-dlp resolves it.
  Direct HLS URLs (https://...m3u8) also work.
- The API is pay-per-use; check current pricing for
  voxtral-mini-transcribe-realtime-3 (transcription) and the chat model
  used for translation.
- Stop with Ctrl+C; the transcript is saved to transcript_YYYY-MM-DD.txt
  (and transcript_YYYY-MM-DD.<language>.txt with --translate).
- Keep the web page on your LAN. If you want it outside your home, put it
  behind a reverse proxy (Caddy/nginx) with authentication instead of
  opening a raw port.
"""

import argparse
import asyncio
import datetime
import json
import os
import queue
import re
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import sounddevice as sd
from mistralai.client import Mistral
from mistralai.client.models import (
    AudioFormat,
    RealtimeTranscriptionError,
    TranscriptionStreamDone,
    TranscriptionStreamTextDelta,
)

MODEL = "voxtral-mini-transcribe-realtime-3"
TRANSLATE_MODEL = "mistral-small-latest"
SAMPLE_RATE = 16_000          # 16 kHz, 16-bit mono PCM
CHUNK_SECONDS = 0.1            # send 100 ms of audio every 100 ms
CHUNK_BYTES = int(SAMPLE_RATE * CHUNK_SECONDS) * 2  # 16-bit = 2 bytes/sample

WEB_PORT = 8765

# Shared state: original transcript and (optional) translation. One condition
# guards both logs; the web server pushes whichever has new text.
transcript_log: list[str] = []
translation_log: list[str] = []
new_text = threading.Condition()


def emit(text: str) -> None:
    """Make an original-text delta available to the web page."""
    with new_text:
        transcript_log.append(text)
        new_text.notify_all()


def emit_translation(text: str) -> None:
    """Make translated text available to the web page."""
    with new_text:
        translation_log.append(text)
        new_text.notify_all()


# ------------------------------------------------------------- web server

PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Live service transcript</title>
<style>
  body { font-family: Georgia, serif; max-width: 42rem; margin: 2rem auto;
         padding: 0 1rem; background: #faf8f4; color: #222; }
  #status { font-family: sans-serif; font-size: 0.85rem; color: #888;
            margin-bottom: 1rem; }
  #live { color: #b33; font-weight: bold; }
  h2 { font-family: sans-serif; font-size: 0.8rem; color: #888;
       text-transform: uppercase; letter-spacing: 0.08em; margin: 0; }
  .pane { font-size: 1.15rem; line-height: 1.7; white-space: pre-wrap;
          margin: 0 0 1.5rem; }
</style>
</head>
<body>
  <div id="status">connecting...</div>
  <h2>Transcript</h2>
  <div id="orig" class="pane"></div>
  <h2 id="trh" style="display:none">Translation</h2>
  <div id="tr" class="pane"></div>
<script>
const status = document.getElementById('status');
const orig = document.getElementById('orig');
const tr = document.getElementById('tr');
const trh = document.getElementById('trh');
const es = new EventSource('/events');
es.onopen = () => status.innerHTML = '<span id="live">&#9679; live</span>';
es.onerror = () => status.textContent = 'disconnected, retrying...';
es.onmessage = (e) => {
  const d = JSON.parse(e.data);
  if (d.o) orig.textContent += d.o;
  if (d.t) { trh.style.display = ''; tr.textContent += d.t; }
  window.scrollTo(0, document.body.scrollHeight);
};
</script>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            body = PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            sent_orig = 0
            sent_tr = 0
            try:
                while True:
                    with new_text:
                        while (sent_orig >= len(transcript_log)
                               and sent_tr >= len(translation_log)):
                            new_text.wait(timeout=15)
                            if (sent_orig >= len(transcript_log)
                                    and sent_tr >= len(translation_log)):
                                # periodic keepalive comment
                                self.wfile.write(b": keepalive\n\n")
                                self.wfile.flush()
                        chunk_o = "".join(transcript_log[sent_orig:])
                        chunk_t = "".join(translation_log[sent_tr:])
                        sent_orig = len(transcript_log)
                        sent_tr = len(translation_log)
                    payload = json.dumps({"o": chunk_o, "t": chunk_t})
                    self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionError):
                pass  # browser disconnected
        else:
            self.send_error(404)

    def log_message(self, *args):  # quiet the default request logging
        pass


def start_web_server() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", WEB_PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Live page: http://<this machine's IP>:{WEB_PORT}/")


# ---------------------------------------------------------------- mic mode

def mic_chunks(audio_queue: "queue.Queue[bytes]"):
    """Yield mic chunks as they arrive from the sounddevice callback."""
    while True:
        chunk = audio_queue.get()
        if chunk is None:      # sentinel: recording stopped
            return
        yield chunk


def make_mic_source():
    audio_queue: "queue.Queue[bytes]" = queue.Queue()

    def audio_callback(indata, frames, time_info, status):
        if status:
            print(f"[audio] {status}", flush=True)
        audio_queue.put(bytes(indata))

    stream = sd.RawInputStream(
        samplerate=SAMPLE_RATE,
        channels=1,
        dtype="int16",
        blocksize=int(SAMPLE_RATE * CHUNK_SECONDS),
        callback=audio_callback,
    )
    return stream, mic_chunks(audio_queue)


# -------------------------------------------------------------- stream mode

def make_stream_source(url: str):
    """
    yt-dlp pulls the live audio track, ffmpeg turns it into raw 16 kHz mono
    PCM on stdout. We read that pipe in chunks like a live source.
    """
    ytdlp = subprocess.Popen(
        ["yt-dlp", "-f", "bestaudio", "-o", "-", url],
        stdout=subprocess.PIPE,
    )
    ffmpeg = subprocess.Popen(
        [
            "ffmpeg", "-loglevel", "error",
            "-i", "pipe:0",
            "-ac", "1", "-ar", str(SAMPLE_RATE),
            "-f", "s16le", "pipe:1",
        ],
        stdin=ytdlp.stdout,
        stdout=subprocess.PIPE,
    )
    ytdlp.stdout.close()  # let yt-dlp receive SIGPIPE if ffmpeg exits

    def chunks():
        while True:
            chunk = ffmpeg.stdout.read(CHUNK_BYTES)
            if not chunk:
                ffmpeg.wait()
                return
            yield chunk

    return (ytdlp, ffmpeg), chunks()


# -------------------------------------------------------------- translation

SENTENCE_END = re.compile(r"(?<=[.!?])\s+")
MAX_PENDING = 300  # force a split at a word boundary after this many chars


class LiveTranslator:
    """
    Buffers transcript text, translates complete sentences as they finish
    (plus any remaining text at the end), and publishes them to the page.
    """

    def __init__(self, client: Mistral, target_language: str):
        self.client = client
        self.lang = target_language
        self.pending = ""
        self.tasks: set[asyncio.Task] = set()
        self.semaphore = asyncio.Semaphore(3)  # limit concurrent requests

    def _drain_sentences(self) -> None:
        parts = SENTENCE_END.split(self.pending)
        complete, self.pending = parts[:-1], parts[-1]
        for sentence in complete:
            self._spawn(sentence.strip())

    def add(self, text: str) -> None:
        if not self.lang:
            return
        self.pending += text
        self._drain_sentences()
        if len(self.pending) > MAX_PENDING:
            cut = self.pending.rfind(" ", 0, MAX_PENDING)
            if cut > 0:
                sentence, self.pending = self.pending[:cut], self.pending[cut:]
                self._spawn(sentence.strip())

    def _spawn(self, sentence: str) -> None:
        if not sentence:
            return
        task = asyncio.get_event_loop().create_task(self._translate(sentence))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _translate(self, sentence: str) -> None:
        async with self.semaphore:
            try:
                response = await asyncio.to_thread(
                    self.client.chat.complete,
                    model=TRANSLATE_MODEL,
                    messages=[{
                        "role": "user",
                        "content": (
                            f"Translate the following text to {self.lang}. "
                            "Output only the translation, nothing else.\n\n"
                            f"{sentence}"
                        ),
                    }],
                )
                translated = response.choices[0].message.content or ""
                emit_translation(translated + " ")
            except Exception as exc:  # never kill transcription over this
                print(f"\n[translate error] {exc}", flush=True)

    async def flush(self) -> None:
        """Translate any remaining partial sentence and await all tasks."""
        if self.lang:
            self._spawn(self.pending.strip())
            self.pending = ""
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)


# ----------------------------------------------------------------- common

async def main() -> None:
    parser = argparse.ArgumentParser(description="Live Voxtral transcriber")
    parser.add_argument(
        "--stream", metavar="URL",
        help="transcribe an online live stream instead of the microphone",
    )
    parser.add_argument(
        "--web", action="store_true",
        help=f"serve a live transcript page on port {WEB_PORT}",
    )
    parser.add_argument(
        "--translate", metavar="LANGUAGE", default=os.environ.get("TARGET_LANGUAGE"),
        help="also translate the transcript, e.g. 'English' or 'Dutch' "
             "(default: $TARGET_LANGUAGE)",
    )
    args = parser.parse_args()

    if args.web:
        start_web_server()

    client = Mistral(api_key=os.environ["MISTRAL_API_KEY"])
    translator = LiveTranslator(client, args.translate or "")
    date = datetime.date.today().isoformat()
    transcript_path = f"transcript_{date}.txt"
    translation_path = f"transcript_{date}.{args.translate}.txt"
    final_text = []

    if args.stream:
        procs, source = make_stream_source(args.stream)
        print(f"Listening to stream: {args.stream}\nCtrl+C to stop.\n", flush=True)
        ctx = procs[1]  # ffmpeg; opened/closed via Popen handles
    else:
        stream, source = make_mic_source()
        procs = None
        ctx = stream
        print("Listening to microphone... Ctrl+C to stop.\n", flush=True)

    try:
        with ctx:
            async for event in client.audio.realtime.transcribe_stream(
                source(),
                model=MODEL,
                audio_format=AudioFormat(
                    encoding="pcm_s16le", sample_rate=SAMPLE_RATE
                ),
            ):
                if isinstance(event, TranscriptionStreamTextDelta):
                    print(event.text, end="", flush=True)
                    emit(event.text)
                    final_text.append(event.text)
                    translator.add(event.text)
                elif isinstance(event, TranscriptionStreamDone):
                    print("\n\n--- Session ended ---")
                    emit("\n\n--- Session ended ---")
                    final_text.append(event.text)
                elif isinstance(event, RealtimeTranscriptionError):
                    print(f"\n[error] {event.error.message}", flush=True)
                    emit(f"\n[error] {event.error.message}")
    except KeyboardInterrupt:
        pass
    finally:
        if procs:
            for p in procs:
                p.terminate()
        await translator.flush()

    with open(transcript_path, "w", encoding="utf-8") as f:
        f.write("".join(final_text))
    print(f"\nTranscript saved to {transcript_path}")

    if args.translate and translation_log:
        with open(translation_path, "w", encoding="utf-8") as f:
            f.write("".join(translation_log))
        print(f"Translation saved to {translation_path}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
        sys.exit(0)
