# Announcement Stream

Progressive announcement audio through an existing Home Assistant Assist pipeline,
with a complete-text cache for natural-sounding repetitions. Designed and tested
with Piper for first playback and Gemini TTS for cached playback.

Models remain in their existing services. No additional server, access token,
third-party Python dependency or polling loop is required.

## Installation

Requires **Home Assistant 2026.12.0 or newer**, an Assist pipeline with a
conversation agent and streaming TTS, and an installed TTS cache provider.

1. Open **Settings → Marketplace → Custom repositories** (HACS on older versions).
2. Add `https://github.com/dbustosrc/announcement-stream`, category **Integration**.
3. Download **Announcement Stream** and follow Home Assistant's reload/restart prompt.
4. Open **Settings → Devices & services → Add integration → Announcement Stream**.
5. Select the Assist pipeline and the complete-text cache TTS entity. Optionally
   select its voice and speaking style. Providers can be reconfigured later.

Use a conversation pipeline dedicated to text generation if announcements must
not execute the conversation agent's device-control tools. The integration does
not change or restrict the tools of your chosen agent.

## Actions

`announcement_stream.prepare` accepts either `message` or `prompt`, a required
`expires_at` timestamp, optional fallback text, logical cache key and metadata.
It returns audio as soon as a native TTS stream has bytes. A pending result means
generation is still running; the audio-ready event can wake the announcement queue.
`announcement_stream.status`, with `job_id`, distinguishes complete generation from partial audio.
Neither action selects speakers or modifies playback, volume, music queues or
presence policies. Those responsibilities remain in the caller.

```yaml
action: announcement_stream.prepare
data:
  prompt: "Write a brief, welcoming announcement."
  fallback: "Welcome home."
  cache_key: welcome
  expires_at: "{{ (now() + timedelta(minutes=10)).isoformat() }}"
response_variable: announcement
```

A successful response includes `job_id`, a native TTS `url`, `engine`, `cached`,
timestamps and the available message. A pending response is not a playback URL:
wait for `announcement_stream_audio_ready` with the matching `job_id` and call
`prepare` again using the same content and logical key. If busy, retry only while
the caller still needs the announcement. Do not play a missing URL.

Observe `announcement_stream_failed` for failure and
`announcement_stream_content_ready` for complete text and supplied metadata.
These events do not report speaker playback completion. Partial audio alone
does not establish successful generation.

## Cache and privacy

First playback uses the pipeline TTS provider (Piper). Completed text is rendered
once by the configured cache provider (Gemini). A valid repetition uses that audio,
or the saved Piper rendition if the cache provider failed. Logical repeats preserve
the original expiration. Cache signatures include effective provider settings;
text/voice/model/style changes do not reuse an unrelated rendition.

Audio lives privately in `announcement_stream/cache` under the HA configuration
directory, metadata in HA's `.storage`. Native tokenized TTS URLs serve audio; no
`www` files or extra HTTP route. Expiration uses one exact deadline and startup
reconciliation. The normal native TTS memory cache also temporarily holds streams.
The cache can contain private announcement text/audio: protect configuration
backups accordingly. A cloud cache provider receives the completed text under
that provider's own settings.

Configure from Devices & Services after installing the versioned custom component.
Choose a generation-only conversation pipeline and a streaming TTS provider. Native
Assist chooses when enough text exists to begin TTS; short responses can still
wait for the complete text. Player buffering can delay actual audible playback.

## Compatibility and limits

Validated against **Home Assistant 2026.12.0**. Assist's Python
pipeline interfaces are isolated in `manager.py` and require upgrade validation.
Unloading cancels owned generation/cache tasks. Shutdown may interrupt audio;
callers must retain their persistent queue and restore player state.

Pipeline-generated speech currently requests **Spanish**; written messages can
use the language configured in the TTS providers. Other provider combinations
have not been validated. Engine labels in responses currently use `piper` and
`gemini`.

## Development

CI runs hassfest, the Marketplace/HACS validator and isolated checks in the
official Home Assistant container. To run the native suite:

```sh
docker run --rm --entrypoint python3 -e PYTHONDONTWRITEBYTECODE=1 \
  -v "$PWD:/repo:ro" ghcr.io/home-assistant/home-assistant:2026.12.0 \
  /repo/tests/run_native.py
```

Original transparent icons are generated with `tools/build_icon.ps1` on Windows.
See [CHANGELOG.md](CHANGELOG.md) for release history and [LICENSE](LICENSE) for
the MIT license. Report problems through [GitHub issues](https://github.com/dbustosrc/announcement-stream/issues).
