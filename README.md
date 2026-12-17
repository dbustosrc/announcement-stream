# Announcement Stream

Expose native Home Assistant Assist/TTS audio to scripts while text is still
being generated. Choose an existing Assist pipeline, or explicitly request
speech for an already-written message with a TTS entity.

The integration never selects a second provider, starts an automatic fallback,
chooses a speaker or changes playback. No particular LLM, local TTS, cloud TTS,
additional server or provider credential is required by this integration.

## Installation

Requires Home Assistant **2026.12.0 or newer**.

1. Add `https://github.com/dbustosrc/announcement-stream` to Marketplace custom
   repositories (HACS on older releases), category **Integration**.
2. Install the release and follow Home Assistant's restart prompt.
3. Add **Announcement Stream** in Settings → Devices & services.
4. Optionally select a default Assist pipeline. Each action can instead specify
   its pipeline. A complete message can select a TTS entity independently.

Configure the LLM and voice in Home Assistant's existing pipelines/providers.
Multiple LLMs or TTS entities are supported through explicit selection; there is
no first-entity discovery rule. Streaming requires compatible conversation and
TTS providers. A provider that waits for full text cannot deliver progressive
speech. A pipeline may execute its agent's tools: use a generation-only agent
when announcement prompts must not control devices. Extra instructions are not
a security boundary.

## Actions

### `announcement_stream.prepare`

Supply exactly one of `prompt` or `message`, and `expires_at` within the next
24 hours. Optional fields:

- `pipeline_id`: override the configured default pipeline.
- `tts_entity_id`: select any existing TTS entity for **message** input. A prompt
  always uses its pipeline's conversation and TTS providers together.
- `language` and `options`: native TTS options for message input.
- `system_prompt`: extra instructions for prompt input. Language/content policy
  belongs to the caller, not this integration.
- `cache_key`: logical identity for this requested rendition.
- `cache`: whether to keep the requested audio for reuse (default true).
- `metadata`: caller context included in the completion event.

```yaml
action: announcement_stream.prepare
data:
  prompt: "Write a short welcome message."
  pipeline_id: "YOUR_EXISTING_PIPELINE_ID"
  cache_key: "welcome-request-identity"
  expires_at: "{{ (now() + timedelta(minutes=10)).isoformat() }}"
response_variable: speech
```

A successful response contains `job_id`, native tokenized `url`, actual provider
entity in `engine`, timestamps, `cached` and `audio_available`. It means audio is
available, not that generation or playback has finished. `pending: true` means
wait for `announcement_stream_audio_ready` with that job ID and repeat the same
request. Do not play a missing URL. `busy` is demand backpressure, not permission
to retry forever. Bound any caller retry by its announcement validity.

The integration does not act on partial-audio failures. The caller must avoid
starting another greeting if playback might already have begun. A missing
provider returns a pre-audio failure; a script may explicitly request another
provider or a literal message if its policy allows that.

### `announcement_stream.lookup`

Look up an existing complete-message rendition by `cache_key` and the same
`tts_entity_id` (or pipeline), `language` and `options`. It **never** synthesizes
audio or text. Missing/expired audio returns `cache_miss`. The caller can use
this to prefer an optional complete-text rendition; that policy is not built in.

### `announcement_stream.status` and `announcement_stream.cancel`

Both accept `job_id`. Status reports generation separately from playback:

- Running: `complete: false`, `success: false`.
- Complete: `complete: true`, with success or an error and whether audio existed.
- Unknown: `complete: false`, `error: job_not_found`.

Cancel stops only that active generation and records cancellation. It does not
operate a speaker or choose an alternative provider.

Events are `announcement_stream_audio_ready`, `announcement_stream_content_ready`
and `announcement_stream_failed`. Only content-ready contains completed text;
audio-ready may occur much earlier. Completion events retain caller metadata.

## Audio lifetime and results

`expires_at` controls whether the caller-named audio can be reused. Repetitions
preserve the original deadline. Effective provider configuration, voice/options
and pipeline are included in the rendition identity; changing a provider model
does not accidentally return old audio.

Native Assist/TTS generates and serves the audio. A small provider-neutral store
retains only requested renditions, privately under `announcement_stream/cache`,
so they can be replayed after reload with a fresh native stream URL. This also
avoids aliasing provider model changes in the native text-only TTS cache. There
is no background second-provider synthesis. Limit: 128 retained renditions,
16 MiB each, four active jobs. Expiration uses an exact one-shot deadline and
startup reconciliation; an idle installation has no periodic poller.

**Audio expiration never changes a terminal generation result or cancels a
stream that a consumer already started.** Terminal outcomes are retained for
24 hours from completion independently of audio. Request IDs identify individual
attempts; cache identities do not replace job IDs. Callers retain their own
playback receipts, persistent queue and content-validity policy. Buffer eviction
is not evidence that a delivered announcement failed.

Audio, completed text and job outcomes can be private. Protect configuration
backups. Files are not stored in `www`; native tokenized TTS URLs are used.
Unloading cancels active jobs, but preserves terminal results.

## Migrating from 0.1.x

The default pipeline is migrated automatically. The mandatory secondary TTS,
voice/style settings and internal literal fallback are removed. Move these
choices to your scripts **before resuming producers** after the update:

1. Call the selected pipeline for primary streaming.
2. After content-ready, optionally submit the whole text once using `message`
   and an explicitly selected `tts_entity_id`. Pass its voice/style in `options`.
3. On repetitions, explicitly look up that rendition before starting the primary.
4. Handle pre-audio literal fallback in the script. Do not pass `fallback` to
   the integration; it is rejected rather than silently ignored.
5. Record generation and player delivery separately, including terminal partial
   failure. Never infer successful generation from partial audio alone.

Old provider-labelled audio files are not reused as new generic requests. Back
up configuration/cache before upgrading. No provider dependency is added.

## Development

Responsibilities are isolated in `providers.py` (native adapters), `storage.py`
(private assets/results) and `manager.py` (job lifecycle). CI validates hassfest,
Marketplace compatibility and isolated native HA tests.

```sh
docker run --rm --entrypoint python3 -e PYTHONDONTWRITEBYTECODE=1 \
  -v "$PWD:/repo:ro" ghcr.io/home-assistant/home-assistant:2026.12.0 \
  /repo/tests/run_native.py
```

Assist's Python interfaces require compatibility testing across HA releases.
Tests simulate providers and storage; they are not acoustic acceptance tests.
See [CHANGELOG.md](CHANGELOG.md) and [LICENSE](LICENSE).
