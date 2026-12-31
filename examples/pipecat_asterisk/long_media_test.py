#
# Copyright (c) 2026, Nikolai Shakin
#
# SPDX-License-Identifier: BSD-2-Clause
#

import asyncio
import os
import sys
from pathlib import Path

import uvicorn
from fastapi import FastAPI, WebSocket
from loguru import logger

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.workers.runner import WorkerRunner

from pipecat_asterisk import AsteriskWebsocketTransport, FileAudioGenerator

logger.remove(0)
logger.add(sys.stderr, level="DEBUG")

async def run_bot(websocket_client):

    ws_transport = AsteriskWebsocketTransport(websocket=websocket_client)

    sample = Path(__file__).with_name("1-24khz.raw")
    audio_file_generator = FileAudioGenerator(sampling_rate=24000, file_path=str(sample))

    pipeline = Pipeline(
        [
            ws_transport.input(),
            audio_file_generator,
            ws_transport.output(),
        ]
    )

    worker = PipelineWorker(
        pipeline,
        enable_rtvi=False,
        params=PipelineParams(
            audio_out_sample_rate=24000,
            audio_in_sample_rate=24000,
        )
    )

    @ws_transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        logger.info("Pipecat client connected.")

    @ws_transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(transport, client):
        logger.info("Pipecat Client disconnected")
        await worker.cancel()

    runner = WorkerRunner(handle_sigint=False)

    await runner.add_workers(worker)
    await runner.run()


app = FastAPI()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        await run_bot(websocket)
    except Exception as e:
        print(f"Exception in run_bot: {e}")


async def main():
    config = uvicorn.Config(app, host=os.getenv("PIPECAT_HOST", "127.0.0.1"), port=7860)
    server = uvicorn.Server(config)
    await server.serve()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Application stopped gracefully.")
