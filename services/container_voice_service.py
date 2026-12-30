"""Polly adapter for the container workload; returns audio without local files."""

from services.aws_client import client


def synthesize_speech(text):
    response = client("polly").synthesize_speech(
        Text=text,
        OutputFormat="mp3",
        VoiceId="Joanna",
    )
    stream = response["AudioStream"]
    try:
        return stream.read()
    finally:
        stream.close()
