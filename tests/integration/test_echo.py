"""Round-trip PCM through real Asterisk Echo() calls with tests/integration/run.sh."""

import asyncio
import os
from pathlib import Path

import numpy as np
import pytest
import uvicorn
from fastapi import FastAPI, WebSocket
from pipecat.frames.frames import (
    InputAudioRawFrame,
    InputTransportMessageFrame,
    OutputAudioRawFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.workers.runner import WorkerRunner

from pipecat_asterisk import AsteriskWebsocketTransport
from pipecat_asterisk.frames import AsteriskCommandFrame

pytestmark = pytest.mark.skipif(
    os.getenv("ASTERISK_ECHO_TESTS") != "1", reason="Requires tests/integration/run.sh"
)


@pytest.fixture
async def connection():
    """Hand the accepted Asterisk socket to the test for the lifetime of the call."""
    app = FastAPI()
    connected = asyncio.get_running_loop().create_future()
    finished = asyncio.Event()

    @app.websocket("/ws")
    async def endpoint(ws: WebSocket):
        await ws.accept(subprotocol="media")
        connected.set_result(ws)
        await finished.wait()

    server = uvicorn.Server(
        uvicorn.Config(
            app, host="0.0.0.0", port=7860, lifespan="off", log_level="warning"
        )
    )
    task = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(5):
            while not server.started:
                await asyncio.sleep(0.01)
        yield connected
    finally:
        finished.set()
        server.should_exit = True
        await asyncio.wait_for(task, 5)


class Capture(FrameProcessor):
    def __init__(self):
        super().__init__()
        self.events = asyncio.Queue()
        self.audio = asyncio.Queue()

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if direction == FrameDirection.DOWNSTREAM:
            if isinstance(frame, InputAudioRawFrame):
                self.audio.put_nowait(frame)
                return
            if isinstance(frame, InputTransportMessageFrame):
                self.events.put_nowait(frame.message)
        await self.push_frame(frame, direction)

    async def status(self, worker):
        await worker.queue_frames([AsteriskCommandFrame("GET_STATUS")])
        status = await asyncio.wait_for(self.events.get(), 5)
        assert status["event"] == "STATUS"
        return status


def originate(asterisk, codec, protocol):
    # Asterisk 21 only speaks plain text and has no per-call format option.
    options = "" if asterisk == 21 else f"f({protocol})"
    spool = Path("/calls") / str(asterisk)
    call = spool / "echo.call"
    call.write_text(
        f"Channel: WebSocket/pipecat/c({codec}){options}\nApplication: Echo\n"
    )
    # Asterisk watches outgoing. Move the completed file into place atomically.
    call.rename(spool / "outgoing" / call.name)


def make_signal(rate):
    """Generate 800 ms of mono PCM with distinct samples across packet boundaries."""
    t = np.arange(rate * 800 // 1000) / rate
    samples = (6000 * np.sin(2 * np.pi * (500 * t + 800 * t**2 + 0.1))).astype("<i2")
    if rate == 24000:
        samples[rate // 5 : 2 * rate // 5] = 0
    return samples.tobytes()


@pytest.mark.parametrize("asterisk", [20, 21, 22, 23, 24])
@pytest.mark.parametrize(
    "rate,chunk_ms",
    [
        pytest.param(8000, 20, id="slin-20ms"),
        pytest.param(16000, 7, id="slin16-unaligned"),
        pytest.param(24000, 80, id="slin24-interior-silence"),
        pytest.param(44100, 20, id="slin44-20ms"),
        pytest.param(48000, 800, id="slin48-large-burst"),
        pytest.param(192000, 800, id="slin192-large-burst"),
    ],
)
async def test_echo(connection, asterisk, rate, chunk_ms):
    codec = "slin" if rate == 8000 else f"slin{rate // 1000}"
    plain = asterisk == 21 or rate == 8000
    originate(asterisk, codec, "plain-text" if plain else "json")
    ws = await asyncio.wait_for(connection, 5)

    transport = AsteriskWebsocketTransport(websocket=ws)
    capture = Capture()
    worker = PipelineWorker(
        Pipeline([transport.input(), capture, transport.output()]),
        params=PipelineParams(audio_in_sample_rate=rate, audio_out_sample_rate=rate),
        enable_rtvi=False,
    )
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)

    # The 48 and 192 kHz bursts must span multiple WebSocket messages.
    expected = make_signal(rate)
    chunk_bytes = rate * chunk_ms // 1000 * 2
    received = bytearray()
    task = asyncio.create_task(runner.run())
    try:
        start = await asyncio.wait_for(capture.events.get(), 5)
        assert start["event"] == "MEDIA_START"
        assert start["format"] == codec
        status = await capture.status(worker)
        assert status["bulk_media"] == ("true" if plain else True)

        await worker.queue_frames(
            [
                OutputAudioRawFrame(expected[i : i + chunk_bytes], rate, 1)
                for i in range(0, len(expected), chunk_bytes)
            ]
        )
        async with asyncio.timeout(5):
            while len(received) < len(expected):
                frame = await capture.audio.get()
                assert (frame.sample_rate, frame.num_channels) == (rate, 1)
                # Asterisk 21 emits silent frames while waiting for media.
                if asterisk == 21 and not received and not any(frame.audio):
                    continue
                received.extend(frame.audio)
        assert bytes(received) == expected

        # Reject duplicates already queued at either end of the WebSocket.
        status = await capture.status(worker)
        assert int(status["queue_length"]) == 0
        while not capture.audio.empty():
            extra = capture.audio.get_nowait()
            assert asterisk == 21 and not any(extra.audio), "Unexpected trailing audio"
    finally:
        await asyncio.wait_for(worker.cancel(), 5)
        await asyncio.wait_for(task, 5)
