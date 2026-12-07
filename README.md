# Announcement Stream

Home Assistant custom integration connecting an existing Assist pipeline to
announcement scripts. Models stay in their current services. No extra server,
WebSocket client, access token, third-party Python dependency or polling loop.

`announcement_stream.prepare` accepts either `message` or `prompt`, a required
`expires_at` timestamp, optional fallback text, logical cache key and metadata.
It returns audio as soon as a native TTS stream has bytes. A pending result means
generation is still running; the audio-ready event can wake the announcement queue.
`announcement_stream.status` distinguishes complete generation from partial audio.
Neither action selects speakers or modifies playback, volume, music queues or
presence policies. Those responsibilities remain in the caller.

First playback uses the pipeline TTS provider (Piper). Completed text is rendered
once by the configured cache provider (Gemini). A valid repetition uses that audio,
or the saved Piper rendition if the cache provider failed. Logical repeats preserve
the original expiration. Cache signatures include effective provider settings;
text/voice/model/style changes do not reuse an unrelated rendition.

Audio lives privately in `announcement_stream/cache` under the HA configuration
directory, metadata in HA's `.storage`. Native tokenized TTS URLs serve audio; no
`www` files or extra HTTP route. Expiration uses one exact deadline and startup
reconciliation. The normal native TTS memory cache also temporarily holds streams.

Configure from Devices & Services after installing the versioned custom component.
Choose a generation-only conversation pipeline and a streaming TTS provider. Native
Assist chooses when enough text exists to begin TTS; short responses can still
wait for the complete text. Player buffering can delay actual audible playback.

Compatibility: initially targeted at Home Assistant 2026.12. Assist's Python
pipeline interfaces are isolated in `manager.py` and require upgrade validation.
Unloading cancels owned generation/cache tasks. Shutdown may interrupt audio;
callers must retain their persistent queue and restore player state.

## 0.1.0

Initial progressive announcement preparation, full-text cache and private expiry.
