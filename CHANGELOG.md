# Changelog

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
