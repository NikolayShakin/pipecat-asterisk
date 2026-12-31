"""Compare streamed serializer audio against SciPy's independent resampler."""

import json
import math
from pathlib import Path

import numpy as np
import pytest
from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import InputAudioRawFrame, OutputAudioRawFrame, StartFrame
from scipy.signal import resample_poly

from pipecat_asterisk.serializer.serializer import AsteriskFrameSerializer


TONES_DIR = Path(__file__).parent / "tones"
SAMPLE_RATES = (8000, 16000, 24000, 48000)
FREQUENCIES = (500, 1000, 1500, 2000, 2500, 3000, 3500)
RATE_PAIRS = [
    (source, target)
    for source in SAMPLE_RATES
    for target in SAMPLE_RATES
    if source != target
]


async def _stream_alignment(source_rate: int, target_rate: int) -> tuple[int, int]:
    """Measure input padding and output trim independently of the serializer."""
    # Pipecat 1.18's sinc filter can delay audio by a fractional output sample.
    # Try each distinct input phase. The strongest impulse lands exactly on an
    # output sample, e.g. one extra input sample turns 57.5 into 58 at 16 -> 8 kHz.
    phases = source_rate // math.gcd(source_rate, target_rate)
    peaks = []
    for padding in range(phases):
        impulse = np.zeros(source_rate // 2, dtype="<i2")
        impulse[source_rate // 10 + padding] = 30000
        response = await create_stream_resampler().resample(
            impulse.tobytes(), source_rate, target_rate
        )
        samples = np.frombuffer(response, dtype="<i2")
        peak = int(np.argmax(samples))
        peaks.append((samples[peak], padding, peak - target_rate // 10))

    _, padding, trim = max(peaks)
    assert 0 <= trim <= target_rate // 100, f"Unexpected filter delay: {trim} samples"
    return padding, trim


@pytest.mark.parametrize("direction", ("input", "output"))
@pytest.mark.parametrize(("source_rate", "target_rate"), RATE_PAIRS)
@pytest.mark.parametrize("frequency", FREQUENCIES)
async def test_streamed_audio_matches_resample_poly(
    direction: str, source_rate: int, target_rate: int, frequency: int
):
    tone = np.fromfile(
        TONES_DIR / f"tone_{frequency}hz_{source_rate}hz.raw", dtype="<i2"
    )
    assert len(tone) == 15 * source_rate

    asterisk_rate = source_rate if direction == "input" else target_rate
    pipeline_rate = target_rate if direction == "input" else source_rate
    serializer = AsteriskFrameSerializer()
    await serializer.setup(
        StartFrame(
            audio_in_sample_rate=pipeline_rate,
            audio_out_sample_rate=pipeline_rate,
        )
    )
    audio_format = "slin" if asterisk_rate == 8000 else f"slin{asterisk_rate // 1000}"
    await serializer.deserialize(
        json.dumps({"event": "MEDIA_START", "format": audio_format})
    )

    async def convert(chunk: bytes) -> bytes:
        if direction == "input":
            frame = await serializer.deserialize(chunk)
            if frame is None:
                return b""
            assert isinstance(frame, InputAudioRawFrame)
            assert frame.sample_rate == target_rate
            assert frame.num_channels == 1
            return frame.audio

        payload = await serializer.serialize(
            OutputAudioRawFrame(audio=chunk, sample_rate=source_rate, num_channels=1)
        )
        assert payload is None or isinstance(payload, bytes)
        return payload or b""

    # Keep the 100 ms chunks and drain the last few samples with trailing silence.
    # Older SOXR streams buffer output but need no alignment (padding = trim = 0).
    padding, trim = await _stream_alignment(source_rate, target_rate)
    pcm = np.pad(tone, (padding, source_rate // 4))
    chunk_samples = source_rate // 10
    chunks = [
        await convert(pcm[offset : offset + chunk_samples].tobytes())
        for offset in range(0, len(tone), chunk_samples)
    ]
    samples_before_padding = sum(len(chunk) for chunk in chunks) // 2
    expected_samples = 15 * target_rate
    assert (
        expected_samples - target_rate // 5
        <= samples_before_padding
        <= expected_samples
    )

    chunks.append(await convert(pcm[len(tone) :].tobytes()))
    output = np.frombuffer(b"".join(chunks), dtype="<i2").astype(np.float64)
    assert len(output) >= trim + expected_samples
    output = output[trim : trim + expected_samples]

    divisor = math.gcd(source_rate, target_rate)
    reference = resample_poly(
        tone.astype(np.float64), target_rate // divisor, source_rate // divisor
    )
    assert len(reference) == expected_samples

    # SciPy's default filter rolls off more at 3.5 kHz near the 8 kHz Nyquist
    # frequency; elsewhere the observed difference is substantially smaller.
    # Boundary windows allow extra error for different filter edge transients.
    near_nyquist = frequency == 3500 and 8000 in (source_rate, target_rate)
    boundary_samples = target_rate // 10
    for section, tolerance in (
        (slice(None), 0.05 if near_nyquist else 0.005),
        (slice(0, boundary_samples), 0.06 if near_nyquist else 0.02),
        (slice(-boundary_samples, None), 0.06 if near_nyquist else 0.02),
    ):
        expected = reference[section]
        actual = output[section]
        relative_rms_error = np.sqrt(np.mean((actual - expected) ** 2)) / np.sqrt(
            np.mean(expected**2)
        )
        assert relative_rms_error < tolerance, (
            f"{direction} {source_rate}->{target_rate} Hz, {frequency} Hz tone, "
            f"section {section}: relative RMS error {relative_rms_error:.4%}"
        )
