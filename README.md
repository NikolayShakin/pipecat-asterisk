# pipecat-asterisk

[Pipecat](https://github.com/pipecat-ai/pipecat) community integration for [Asterisk](https://github.com/asterisk/asterisk).
[PyPI package](https://pypi.org/project/pipecat-asterisk/)
This repository provides a transport and frame serializer to connect your Asterisk with Pipecat pipelines.

## Features

- **`AsteriskWebsocketTransport`**: Handles raw audio streaming and lifecycle events natively with Asterisk.
- **`AsteriskFrameSerializer`**: Serializer to translate Asterisk websocket JSON or plain-text payloads and raw(audio) payloads into Pipecat frames.
- **Flow Control**: Built-in logic to manage buffer utilization between the Pipecat application and Asterisk.
- **`AsteriskCommandFrame`**: If the frame with an arbitrary command is received by the transport, it will be sent to the Asterisk websocket channel. [The List of supported commands](https://docs.asterisk.org/Configuration/Channel-Drivers/WebSocket/#commands)

## Installation

```bash
uv add pipecat-asterisk
```
*(Or use `pip install pipecat-asterisk` if you are using `pip` for dependency management)*

## Usage

> Understanding sampling rates:: 
> The transport and the serializer are designed to autodetect and handle sampling rate mismatch, but it's a very good idea to have them equal to the `slin` sample rate on the Asterisk side. 
> Otherwise, we will have double resampling that might introduce some artifacts, CPU load, and latency. Please ensure that the `audio_out_sample_rate` and `audio_in_sample_rate` 
> parameters in the `PipelineParams` are set to match the sampling rate of the Asterisk channel. 
> Max reasonable sampling rate for Asterisk is 48kHz in case of using Opus codec, 
> if you don't use Opus codec, you can safely use 24kHz, it's more than enough for HD codes like G.722,
> and if you use G.711 (typical for PSTN), 8kHz is enough.

Here is a basic example of how to integrate the Asterisk WebSocket transport into a Pipecat pipeline:

```python
from fastapi import FastAPI, WebSocket
from pipecat.pipeline.worker import PipelineWorker, PipelineParams
from pipecat.workers.runner import WorkerRunner
from pipecat_asterisk import AsteriskWebsocketTransport

app = FastAPI()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    
    # Initialize the Asterisk Transport
    ws_transport = AsteriskWebsocketTransport(websocket=websocket)
    
    # Build your Pipecat pipeline
    pipeline = Pipeline([
        ws_transport.input(),
        # ... other pipeline components (VAD, LLM, TTS, etc.)
        ws_transport.output(),
    ])
    
    # Add the pipeline to a worker and run it
    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(
            audio_out_sample_rate=48000, # It's a very good idea to have them == slin sample rate on asterisk side
            audio_in_sample_rate=48000,  # Otherwise, we will have double resampling that might introduce some artifacts, cpu-load and latency
        )
    )
    ...
    # Run the worker
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await runner.run()
    ...
```

## Running the examples

Run these commands from the repository root with Docker Compose and uv.
Both examples use the same Asterisk dialplan and WebSocket port, so run
one Python server at a time.

### Start Asterisk

```bash
docker compose -f examples/pipecat_asterisk/docker-compose.yml up -d --wait
```

The default is `shakinnn/asterisk:24.0.0`, pinned to the same image digest
as the Echo tests. To try another release, set `ASTERISK_VERSION` to
`20.22.0`, `21.12.3`, `22.12.0` or `23.6.0` when starting Compose.

```bash
ASTERISK_VERSION=22.12.0 docker compose -f examples/pipecat_asterisk/docker-compose.yml up -d --wait
```

Register a local SIP phone with **127.0.0.1:5060** over UDP using username
`1` and password `1`. The example publishes SIP and RTP (UDP 10000–10050)
on the loopback interface only. Keep these demo credentials local.

Asterisk connects to `ws://host.docker.internal:7860/ws`. The Python servers
listen on `127.0.0.1` by default on Docker Desktop. On native Linux, set
`PIPECAT_HOST` to the Docker host gateway address reachable from the container
before starting Python.

### Play the bundled sample

```bash
uv run --no-project --python 3.14.11 --with-editable . --with pipecat-ai==1.18.0 --with uvicorn examples/pipecat_asterisk/long_media_test.py
```

Dial **24** to hear the 24 kHz mono PCM file without an API key. The
[dialplan](examples/pipecat_asterisk/etc/extensions.conf) also supports
`8`, `12`, `16`, `32`, `44`, `48`, `96` and `192`. Each extension selects
the WebSocket sample rate in kHz (`44` means 44.1 kHz). The SIP phone
negotiates its own codec with Asterisk.

### Talk to Gemini

Stop the playback server first. Set `GOOGLE_API_KEY` in the environment
or in `examples/pipecat_asterisk/.env`, then start the bot and dial **48**.
The pipeline uses 48 kHz input and output to match Asterisk's `slin48`.
Gemini Live handles voice activity detection.

```bash
uv run --no-project --python 3.14.11 --with-editable . --with 'pipecat-ai[google]==1.18.0' --with uvicorn examples/pipecat_asterisk/ws_server.py
```

When finished, stop Python with Ctrl+C and remove the example container.

```bash
docker compose -f examples/pipecat_asterisk/docker-compose.yml down
```

## Asterisk Echo integration tests

Run the following command from the repository root with Docker Compose 2.23.1 or newer.

```bash
./tests/integration/run.sh
```

The suite builds the current package with **Python 3.14.11** and **Pipecat 1.18.0**.
It runs real `Echo()` calls against the `shakinnn/asterisk` images for 20.22.0,
21.12.3, 22.12.0, 23.6.0 and 24.0.0 on a private network. It needs no SIP
account, API key, or host port. The script removes its containers, network,
call volumes and test image on exit. Regular `pytest` runs skip these cases.

Each call checks that Asterisk enabled media buffering and compares 800 ms of
returned mono PCM byte for byte. The pipeline and channel rates match in every
case so resampling cannot change the expected bytes.

| Asterisk codec | Input to the output transport |
| --- | --- |
| `slin` (8 kHz) | 20 ms chunks with plain-text control messages |
| `slin16` (16 kHz) | 7 ms chunks crossing packet boundaries |
| `slin24` (24 kHz) | 80 ms chunks with 200 ms of silence inside the signal |
| `slin44` (44.1 kHz) | 20 ms chunks of 882 samples each |
| `slin48` (48 kHz) | One 76,800-byte burst exceeding a single WebSocket message |
| `slin192` (192 kHz) | One 307,200-byte burst at the highest dialplan rate |

The higher rates use JSON control messages where supported. Asterisk 21 uses
plain text throughout and emits extra silence while idle. Only whole silent
frames outside the test signal are allowed on that version.

## Compatibility

- Tested with **Pipecat v1.18.0** on **Python 3.14.11**.
- Requires **Python 3.12+**
- The package requires `pipecat-ai>=1.1.0,<1.19`. Pipecat 1.19.0 changed the serializer return types and breaks outgoing audio in this transport.

## Internal Architecture

The transport and the serializer are designed to work with `slin` encoded audio, because Asterisk natively supports all the flavors of `slin` and Pipecat's audio frames require to be slin-encoded.
If you need to use a different codec, you can transcode on the Asterisk side, it's computationally more efficient and simplifies the transport and serializer logic.

Serializer and the transport implementation are based on the [Asterisk websocket channel documentation](https://docs.asterisk.org/Configuration/Channel-Drivers/WebSocket/).

The transport supports flow control logic to manage the buffer utilization between the Pipecat application and Asterisk. This ensures that we don't overwhelm the Asterisk server with too much data at once, while also ensuring that we send data as soon as there is capacity in the remote buffer. The output transport create an instance of flow controller and adds serialized (and resampled if needed) audio frames to the flow controller. The flow controller then decides when to send data to Asterisk based on the current buffer utilization and the amount of data in the local buffer. The flow control logic is as follows: 

### Flow control logic
```mermaid
flowchart TD
    C{Remote buffer utilization < <br>low water}
    C -->|yes| D{There are bytes in local buffer}
    C -->|no| H{Remote buffer utilization > <br>high water}
    H -->|yes| E[Skip]
    D -->|yes| F[Send up to MAX_WS_SEND <br> bytes from local buffer]
    D -->|no| E
    H -->|no| I{Do we have more than <br>MIN_BATCH bytes in local <br>buffer}
    I -->|yes| F
    I -->|no| E
```
