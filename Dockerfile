FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "mistralai[realtime]" yt-dlp

COPY live_transcriber.py /app/live_transcriber.py

WORKDIR /transcripts
CMD ["python", "/app/live_transcriber.py"]
