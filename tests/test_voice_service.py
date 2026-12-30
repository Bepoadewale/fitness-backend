"""Polly returns generated speech to the caller and follows the workload region."""

from __future__ import annotations

import io
import sys
import types

from services.container_voice_service import synthesize_speech


def test_speech_is_returned_as_bytes_and_uses_the_deployment_region(monkeypatch):
    audio = io.BytesIO(b"audio-bytes")
    requests = []

    class FakePolly:
        def synthesize_speech(self, **request):
            requests.append(request)
            return {"AudioStream": audio}

    def make_client(service, **options):
        assert service == "polly"
        assert options == {"region_name": "eu-west-1"}
        return FakePolly()

    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=make_client))
    monkeypatch.setenv("AWS_REGION", "eu-west-1")
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    result = synthesize_speech("Keep going!")

    assert result == b"audio-bytes"
    assert audio.closed
    assert requests == [{"Text": "Keep going!", "OutputFormat": "mp3", "VoiceId": "Joanna"}]
