"""Native Assist/TTS adapter. Provider selection always belongs to the caller."""

import asyncio
import hashlib
import json

from homeassistant.components import assist_pipeline, tts
from homeassistant.components.assist_pipeline.pipeline import PipelineInput, PipelineRun
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import chat_session, entity_registry


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str,
                                     separators=(",", ":")).encode()).hexdigest()


async def text_stream(message):
    """A complete text is submitted once, without sentence-by-sentence requests."""
    yield message


class NativeSpeech:
    """Isolate the native interfaces from job and audio lifetime management."""

    def __init__(self, hass):
        self.hass = hass

    def resolve(self, data, default_pipeline):
        pipeline_id = data.get("pipeline_id") or default_pipeline
        pipeline = None
        if data.get("prompt") or not data.get("tts_entity_id"):
            if not pipeline_id:
                raise ServiceValidationError("Select an Assist pipeline explicitly")
            try:
                pipeline = assist_pipeline.async_get_pipeline(self.hass, pipeline_id)
            except assist_pipeline.PipelineNotFound as err:
                raise ServiceValidationError("Selected Assist pipeline is missing") from err
            if not pipeline.tts_engine:
                raise ServiceValidationError("Selected pipeline has no TTS provider")
        if data.get("prompt") and data.get("tts_entity_id"):
            raise ServiceValidationError("A prompt uses its pipeline TTS; do not override it")
        engine = pipeline.tts_engine if data.get("prompt") else (
            data.get("tts_entity_id") or pipeline.tts_engine)
        if tts.get_engine_instance(self.hass, engine) is None:
            raise ServiceValidationError("Selected TTS provider is unavailable")
        return pipeline, engine

    def fingerprint(self, pipeline, engine, data):
        registry = entity_registry.async_get(self.hass)
        providers = {}
        entities = [engine]
        if pipeline:
            entities.append(pipeline.conversation_engine)
        for entity_id in entities:
            registered = registry.async_get(entity_id)
            if registered and (entry := self.hass.config_entries.async_get_entry(
                    registered.config_entry_id)):
                providers[entity_id] = [entry.data, entry.options,
                    {key: value.as_dict() for key, value in entry.subentries.items()}]
        # Only the digest is retained. Provider credentials never leave this method.
        return digest([pipeline.to_json() if pipeline else None, engine, providers,
                       data.get("language"), data.get("options", {}),
                       data.get("system_prompt", "")])

    async def render(self, job, data, context, drain, task):
        if not data.get("prompt"):
            job.message = data["message"].strip()
            stream = tts.async_create_stream(self.hass, job.engine,
                data.get("language") or (job.pipeline.tts_language if job.pipeline else None),
                data.get("options") or (
                    {"voice": job.pipeline.tts_voice} if job.pipeline and
                    job.pipeline.tts_voice else None))
            # A unique native text stream avoids HA's text-only cache aliasing a
            # changed provider model. The provider-neutral audio store owns reuse.
            stream.use_file_cache = False
            stream.async_set_message_stream(text_stream(job.message))
            return await drain(job, stream)

        reader = None
        failures = []

        def event(event):
            nonlocal reader
            value = event.data or {}
            if event.type == assist_pipeline.PipelineEventType.RUN_START:
                token = value.get("tts_output", {}).get("token")
                if token and (stream := tts.async_get_stream(self.hass, token)):
                    reader = task(drain(job, stream), "announcement audio reader")
                    job.children.append(reader)
            elif event.type == assist_pipeline.PipelineEventType.INTENT_END:
                response = value.get("intent_output", {}).get("response", {})
                if response.get("response_type") == "error":
                    failures.append("conversation_error")
                job.message = response.get("speech", {}).get("plain", {}).get("speech", "").strip()
            elif event.type == assist_pipeline.PipelineEventType.ERROR:
                failures.append(value.get("code", "pipeline_error"))

        with chat_session.async_get_chat_session(self.hass, None, context=None) as session:
            run = PipelineRun(self.hass, context=context, pipeline=job.pipeline,
                start_stage=assist_pipeline.PipelineStage.INTENT,
                end_stage=assist_pipeline.PipelineStage.TTS, event_callback=event)
            try:
                await PipelineInput(run=run, session=session, intent_input=data["prompt"],
                    conversation_extra_system_prompt=data.get("system_prompt", "")).execute(validate=True)
                if failures or reader is None or not job.message:
                    raise HomeAssistantError(failures[0] if failures else "incomplete_pipeline")
                return await reader
            finally:
                if reader and not reader.done():
                    reader.cancel()
                    await asyncio.gather(reader, return_exceptions=True)
