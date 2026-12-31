# Changelog

## [Unreleased]

## [0.1.0] - 2026-05-04
### Added
- Initial release

## [0.1.1] - 2026-05-21
### Added
- Add long_audio_test
- Utilities for simulating long audio stream (FileAudioGenerator, WhiteNoiseGenerator)
### Fixed
- Fix bug remote buffer overflow when long audio is being processed

## [0.1.2] - 2026-06-10
### Added
- Handling for `AsteriskCommandFrame` in the transport, which allows sending arbitrary commands to the Asterisk websocket channel.
- Project structure improved, frames moved to a separate module `frames.py` thanks to the contribution of @abalashov.

## [0.1.3] - 2026-06-24
### Added
- Added unit tests, thanks to the contribution of @Salman778
### Changed
- Improved performance, thanks to the contribution of @Salman778
- Improved API, added decorator `@handler` for registering event and frame handlers in the serializer
- Handlers can be sync/async, and they are automatically registered to a respective dictionary
- Flow controller's `close` function is now async
- Improved documentation
- Updated examples

## [0.1.4] - 2026-09-09
### Added
- Remote buffer monitor for debugging the state of the remote audio buffer.
### Fixed
- Fixed issue early triggering of bot-stopped-speaking event.

## [0.1.5] - 2026-12-31
### Fixed
- Treat Asterisk `slin44` as 44,100 Hz to preserve playback timing.
- Limit outgoing WebSocket messages to 12 KiB to reduce disconnects during high-rate playback.
- Restart media buffering after an interruption and stop the flow controller when a pipeline ends.
- Use 16 kHz input for Silero VAD and 24 kHz output for Gemini Live in the example bot.
### Changed
- Require Pipecat below 1.19 because the new serializer return types break outgoing audio.
- Use `shakinnn/asterisk` in the examples, defaulting to 24.0.0 with local SIP and RTP ports.
### Added
- Byte-for-byte `Echo()` tests on Asterisk 20 through 24 and resampling tests that account for filter delay.

## [0.1.6] - 2026-12-31
### Changed
- Restore the 65,500-byte WebSocket message limit. The 12 KiB cap in 0.1.5 worked around [Asterisk issue #2457](https://github.com/asterisk/asterisk/issues/2457).
- Use 48 kHz input and output in the Gemini example and let Gemini Live detect speech. Dial **48** to match Asterisk's `slin48` channel.
### Fixed
- Build source distributions in PAX format with `uv_build` 0.14 to resolve PyPI's GNU tar header warning.
