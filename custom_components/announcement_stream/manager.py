"""Short-lived native streams and private, expiring audio cache.

Only this adapter depends on Assist's Python interfaces. No Core internals are
modified; models, provider clients, HTTP delivery and conversion remain native.
"""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import hashlib
import json
import logging
from pathlib import Path
import re

from homeassistant.components import assist_pipeline, tts
from homeassistant.components.assist_pipeline.pipeline import PipelineInput, PipelineRun
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import chat_session, entity_registry
from homeassistant.helpers.event import async_track_point_in_utc_time
from homeassistant.helpers.network import get_url
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .const import DOMAIN, EVENT_READY, MAX_ACTIVE, MAX_AUDIO_BYTES, MAX_CACHE_ENTRIES

_LOGGER = logging.getLogger(__name__)
PLAIN_SPEECH = (
    "Devuelve exclusivamente el texto hablado en español. Sin herramientas, "
    "markdown, etiquetas entre corchetes, acotaciones ni explicaciones. "
    "No realices acciones ni controles dispositivos."
)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str,
                                     separators=(",", ":")).encode()).hexdigest()


def plain(text):
    return re.sub(r"\s+", " ", re.sub(r"\[[^\]]*\]", "", text)).strip()


async def complete_text(message):
    """One complete request, with a unique native stream cache identity."""
    yield message


@dataclass
class Job:
    key: str
    ready: asyncio.Future
    expires: datetime
    started: str
    message: str = ""
    stream: object = None
    engine: str = "piper"
    error: str = ""
    complete: bool = False
    audio_ready: str = ""
    task: asyncio.Task | None = None
    children: list = field(default_factory=list)


class AnnouncementManager:
    def __init__(self, hass, entry):
        self.hass, self.entry = hass, entry
        self.store = Store(hass, 1, DOMAIN + ".cache")
        self.directory = Path(hass.config.path(DOMAIN, "cache"))
        self.records, self.jobs = {}, {}
        self.expiry_cancel = None
        self.closed = False
        self.save_lock = asyncio.Lock()

    def task(self, coro, name):
        return self.entry.async_create_background_task(self.hass, coro, name)

    async def load(self):
        await self.hass.async_add_executor_job(self._mkdir)
        saved = await self.store.async_load() or {}
        self.records = saved.get("records", {})
        missing = await self.hass.async_add_executor_job(self._missing_audio)
        for key in missing:
            self.records.pop(key, None)
        await self.expire()
        await self.hass.async_add_executor_job(self._prune_files)
        if missing:
            await self.save()

    def _mkdir(self):
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.directory.chmod(0o700)

    def _missing_audio(self):
        return [key for key, record in self.records.items() if not
                (self.directory / (key + (".gemini.mp3" if record.get("gemini") else ".piper.mp3"))).is_file()]

    def _prune_files(self):
        # Only this integration's hash-named cache files; never a shared TTS directory.
        for path in self.directory.iterdir():
            match = re.fullmatch(r"([a-f0-9]{64})\.(piper|gemini)\.(mp3|writing)", path.name)
            if match and (match[1] not in self.records or match[3] == "writing"):
                path.unlink(missing_ok=True)

    async def save(self):
        async with self.save_lock:
            await self.store.async_save({"records": self.records})

    def signature(self):
        """Include effective provider config, without exporting credentials."""
        config = self.entry.data
        pipeline = assist_pipeline.async_get_pipeline(self.hass, config["pipeline_id"])
        registry = entity_registry.async_get(self.hass)
        providers = {}
        for entity_id in [pipeline.conversation_engine, pipeline.tts_engine, config["cache_tts"]]:
            registered = registry.async_get(entity_id)
            if registered and (entry := self.hass.config_entries.async_get_entry(registered.config_entry_id)):
                providers[entity_id] = [entry.data, entry.options,
                    {k: v.as_dict() for k, v in entry.subentries.items()}]
        return digest([config, pipeline.to_json(), providers])

    async def prepare(self, data, context):
        if self.closed:
            raise ServiceValidationError("Announcement Stream is unloading")
        now = dt_util.utcnow()
        expires = dt_util.as_utc(data["expires_at"])
        if not now < expires <= now + timedelta(days=1):
            raise ServiceValidationError("expires_at must be in the next 24 hours")
        message, prompt = data.get("message", "").strip(), data.get("prompt", "").strip()
        if bool(message) == bool(prompt):
            raise ServiceValidationError("Provide either message or prompt")
        await self.expire()
        key = digest([self.signature(), "prompt" if prompt else "message",
                      data.get("cache_key") or prompt or message])
        if record := self.records.get(key):
            return self.cached_audio(key, record)
        if job := self.jobs.get(key):
            # Generation and Gemini synthesis are shared across repeated requests.
            return await self.wait_ready(job)
        if sum(not j.complete and not j.error for j in self.jobs.values()) >= MAX_ACTIVE:
            return {"success": False, "pending": True, "error": "busy"}
        job = Job(key, asyncio.get_running_loop().create_future(), expires, now.isoformat())
        self.jobs[key] = job
        job.task = self.task(self.generate(job, data, context), "announcement generation")
        return await self.wait_ready(job)

    async def wait_ready(self, job):
        try:
            async with asyncio.timeout(40):
                await asyncio.shield(job.ready)
        except TimeoutError:
            return {"success": False, "pending": True, "job_id": job.key}
        if job.error and not job.audio_ready:
            return {"success": False, "job_id": job.key, "error": job.error}
        return self.response(job.key, job.stream, job.engine, job.started, job.audio_ready,
                             job.expires.isoformat(), job.message, False)

    def response(self, key, stream, engine, started, ready, expires, message, cached):
        return dict(success=True, job_id=key, url=get_url(self.hass, allow_external=False,
                    allow_cloud=False) + stream.url, engine=engine, duration=0,
                    generation_started=started, audio_ready=ready, expires_at=expires,
                    message=message, cached=cached)

    def cached_audio(self, key, record):
        kind = "gemini" if record.get("gemini") else "piper"
        stream = tts.async_create_audio_stream(self.hass)
        stream.async_override_result(self.directory / (key + "." + kind + ".mp3"))
        return self.response(key, stream, kind, record["generated_at"], dt_util.utcnow().isoformat(),
                             record["expires_at"], record["message"], True)

    def status(self, key):
        if job := self.jobs.get(key):
            return dict(success=job.complete and not job.error, complete=job.complete,
                        error=job.error, message=job.message)
        return dict(success=key in self.records, complete=True,
                    message=self.records.get(key, {}).get("message", ""))

    async def drain(self, job, stream):
        chunks, size = [], 0
        async for chunk in stream.async_stream_result():
            size += len(chunk)
            if size > MAX_AUDIO_BYTES:
                raise HomeAssistantError("Announcement exceeds audio size limit")
            chunks.append(chunk)
            if chunk and not job.ready.done():
                job.stream = stream
                job.audio_ready = dt_util.utcnow().isoformat()
                job.ready.set_result(True)
                self.hass.bus.async_fire(DOMAIN + "_audio_ready", {"job_id": job.key})
        if not size:
            raise HomeAssistantError("TTS returned no audio")
        return b"".join(chunks)

    async def generate(self, job, data, context):
        try:
            try:
                async with asyncio.timeout(240):
                    if data.get("prompt"):
                        audio = await self.pipeline(job, data["prompt"], context)
                    else:
                        job.message = data["message"].strip()
                        audio = await self.speak(job, plain(job.message))
            except Exception:
                # An audible partial response must never be followed by a second greeting.
                if job.audio_ready or not data.get("fallback"):
                    raise
                for child in job.children:
                    child.cancel()
                await asyncio.gather(*job.children, return_exceptions=True)
                job.children.clear()
                job.error = ""
                job.message = plain(data["fallback"])
                async with asyncio.timeout(60):
                    audio = await self.speak(job, job.message)
            if dt_util.utcnow() >= job.expires:
                raise HomeAssistantError("Content expired during generation")
            await self.write_audio(job.key, "piper", audio)
            self.records[job.key] = dict(message=job.message, generated_at=job.started,
                expires_at=job.expires.isoformat(), gemini=False)
            job.complete = True
            await self.save()
            self.schedule_expiry()
            self.hass.bus.async_fire(EVENT_READY, dict(job_id=job.key,
                cache_key=data.get("cache_key", ""), message=job.message,
                generated_at=job.started, expires_at=job.expires.isoformat(),
                metadata=data.get("metadata", {})))
            # Exactly one complete-text Gemini request for this valid content.
            await self.gemini(job)
        except asyncio.CancelledError:
            job.error = "cancelled"
            job.complete = True
            raise
        except Exception as err:
            job.error = type(err).__name__
            job.complete = True
            _LOGGER.warning("Announcement generation failed (%s)", job.error)
            self.hass.bus.async_fire(DOMAIN + "_failed", {"job_id": job.key, "error": job.error})
        finally:
            for child in job.children:
                if not child.done():
                    child.cancel()
            if job.children:
                await asyncio.gather(*job.children, return_exceptions=True)
            if not job.ready.done():
                job.ready.set_result(False)
            # Failed jobs are retryable on the queue's bounded, demand-driven retry.
            if job.error:
                self.jobs.pop(job.key, None)

    async def speak(self, job, message):
        p = assist_pipeline.async_get_pipeline(self.hass, self.entry.data["pipeline_id"])
        stream = tts.async_create_stream(self.hass, p.tts_engine, p.tts_language,
                                         {"voice": p.tts_voice} if p.tts_voice else None)
        stream.use_file_cache = False
        # HA's text cache omits provider model config. This single-chunk input
        # keeps our signature authoritative without clearing other TTS caches.
        stream.async_set_message_stream(complete_text(message))
        return await self.drain(job, stream)

    async def pipeline(self, job, prompt, context):
        reader = None
        failure = []

        def event(event):
            nonlocal reader
            data = event.data or {}
            if event.type == assist_pipeline.PipelineEventType.RUN_START:
                token = data.get("tts_output", {}).get("token")
                if token and (stream := tts.async_get_stream(self.hass, token)):
                    reader = self.task(self.drain(job, stream), "announcement Piper stream")
                    job.children.append(reader)
            elif event.type == assist_pipeline.PipelineEventType.INTENT_END:
                response = data.get("intent_output", {}).get("response", {})
                if response.get("response_type") == "error":
                    failure.append("conversation_error")
                job.message = response.get("speech", {}).get("plain", {}).get("speech", "").strip()
            elif event.type == assist_pipeline.PipelineEventType.ERROR:
                failure.append(data.get("code", "pipeline_error"))

        with chat_session.async_get_chat_session(self.hass, None, context=None) as session:
            run = PipelineRun(self.hass, context=context,
                pipeline=assist_pipeline.async_get_pipeline(self.hass, self.entry.data["pipeline_id"]),
                start_stage=assist_pipeline.PipelineStage.INTENT,
                end_stage=assist_pipeline.PipelineStage.TTS, event_callback=event)
            await PipelineInput(run=run, session=session, intent_input=prompt,
                                conversation_extra_system_prompt=PLAIN_SPEECH).execute(validate=True)
        if failure or reader is None or not job.message:
            raise HomeAssistantError("Pipeline did not produce a complete announcement")
        return await reader

    async def gemini(self, job):
        try:
            config = self.entry.data
            options = {key: config[field] for key, field in
                       [("voice", "cache_voice"), ("style", "cache_style")] if config.get(field)}
            stream = tts.async_create_stream(self.hass, config["cache_tts"], options=options)
            stream.use_file_cache = False
            # Non-streaming providers join this single full text into ONE request.
            stream.async_set_message_stream(complete_text(job.message))
            async with asyncio.timeout(120):
                chunks, size = [], 0
                async for chunk in stream.async_stream_result():
                    size += len(chunk)
                    if size > MAX_AUDIO_BYTES:
                        raise HomeAssistantError("Cached audio exceeds size limit")
                    chunks.append(chunk)
            if not size or dt_util.utcnow() >= job.expires or self.closed:
                return
            await self.write_audio(job.key, "gemini", b"".join(chunks))
            if record := self.records.get(job.key):
                record["gemini"] = True
                await self.save()
        except asyncio.CancelledError:
            raise
        except Exception as err:
            # Piper remains usable. Do not spend quota retrying Gemini per sentence/playback.
            _LOGGER.warning("Gemini cache unavailable; keeping Piper (%s)", type(err).__name__)

    async def write_audio(self, key, kind, data):
        def write():
            path = self.directory / (key + "." + kind + ".mp3")
            temporary = path.with_suffix(".writing")
            try:
                with temporary.open("wb") as out:
                    temporary.chmod(0o600)
                    out.write(data)
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
        await self.hass.async_add_executor_job(write)

    def schedule_expiry(self):
        if self.expiry_cancel:
            self.expiry_cancel()
        dates = [dt_util.parse_datetime(r["expires_at"]) for r in self.records.values()]
        self.expiry_cancel = async_track_point_in_utc_time(self.hass, self.expire, min(dates)) if dates else None

    async def expire(self, _now=None):
        now = dt_util.utcnow()
        expired = [k for k, r in self.records.items()
                   if (dt_util.parse_datetime(r.get("expires_at", "")) or now) <= now]
        survivors = [k for k in self.records if k not in expired]
        expired += survivors[:max(0, len(survivors) - MAX_CACHE_ENTRIES)]
        for key in expired:
            self.records.pop(key, None)
            if job := self.jobs.pop(key, None):
                if job.task and not job.task.done():
                    job.task.cancel()
            if re.fullmatch(r"[a-f0-9]{64}", key):
                await self.hass.async_add_executor_job(self._remove_audio, key)
        # Expire failed/unfinished jobs too; they have no persisted record yet.
        for key, job in list(self.jobs.items()):
            if job.expires <= now:
                if job.task and not job.task.done():
                    job.task.cancel()
                self.jobs.pop(key, None)
        if expired:
            await self.save()
        self.schedule_expiry()

    def _remove_audio(self, key):
        for kind in ["piper", "gemini"]:
            (self.directory / (key + "." + kind + ".mp3")).unlink(missing_ok=True)

    async def close(self):
        self.closed = True
        if self.expiry_cancel:
            self.expiry_cancel()
        for job in self.jobs.values():
            if not job.complete:
                job.error = "cancelled"
                job.complete = True
            if not job.ready.done():
                job.ready.set_result(False)
        tasks = [j.task for j in self.jobs.values() if j.task and not j.task.done()]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.save()
