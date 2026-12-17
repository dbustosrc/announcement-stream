# Changelog

## 0.2.0

- Select an Assist pipeline per request, or an explicit TTS entity for complete
  text. No mandatory secondary provider or automatic provider fallback.
- Separate native provider adapters, audio storage and job lifecycle. Provider
  names in responses identify actual entities rather than fixed engine labels.
- Add non-generating rendition lookup and explicit job cancellation.
- Retain terminal generation results independently of audio expiration, including
  across reloads. Expiration does not interrupt an already-started stream.
- Unknown jobs remain unknown instead of appearing complete. Partial speech
  remains distinguishable from successful complete generation.
- Keep bounded private requested-audio reuse with provider configuration-aware
  identity and caller-selected expiration; no periodic polling.
- Migrate the default pipeline automatically. Callers must move optional
  secondary synthesis and literal fallback into scripts; the old `fallback`
  field is no longer accepted.

## 0.1.2

- Keep provider configuration changes authoritative over Home Assistant's
  independent short-term text cache. Complete-text synthesis still uses one
  provider request; valid repetitions continue to use the integration cache.

## 0.1.1

- Return an explicit failure when a pending preparation is cancelled during unload.
- Reject new preparation requests while the entry is unloading.

## 0.1.0

- Prepare progressive speech through an existing Assist pipeline.
- Reuse one complete-text rendition for valid repetitions, preserving original expiry.
- Keep cache files private and serve audio through native TTS URLs.
- Support entry reload, cancellation and provider reconfiguration.
