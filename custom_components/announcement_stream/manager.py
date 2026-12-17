"""Coordinate explicitly requested speech jobs, without announcement policy."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import logging
import uuid

from homeassistant.components import tts
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers.event import async_track_point_in_utc_time
from homeassistant.helpers.network import get_url
from homeassistant.util import dt as dt_util

from .const import DOMAIN, EVENT_READY, MAX_ACTIVE, MAX_AUDIO_BYTES, MAX_CACHE_ENTRIES
from .providers import NativeSpeech, digest
from .storage import JobStorage

_LOGGER = logging.getLogger(__name__)
RESULT_RETENTION = timedelta(hours=24)


@dataclass
class Job:
    key: str
    asset_key: str
    ready: asyncio.Future
    expires: datetime
    started: str
    engine: str
    pipeline: object = None
    message: str = ""
    stream: object = None
    error: str = ""
    complete: bool = False
    audio_ready: str = ""
    task: asyncio.Task | None = None
    children: list = field(default_factory=list)


class AnnouncementManager:
    """One native provider request per job; callers own alternatives and TTLs."""

    def __init__(self, hass, entry):
        self.hass, self.entry = hass, entry
        self.provider = NativeSpeech(hass)
        self.storage = JobStorage(hass)
        self.results, self.assets, self.jobs = {}, {}, {}
        self.expiry_cancel = None
        self.closed = False
        self.save_lock = asyncio.Lock()

    def task(self, coro, name):
        return self.entry.async_create_background_task(self.hass, coro, name)

    async def load(self):
        saved = await self.storage.load()
        self.results, self.assets = saved.get("results", {}), saved.get("assets", {})
        missing = False
        for key in list(self.assets):
            if not await self.storage.exists(key):
                self.assets.pop(key)
                missing = True
        await self.expire()
        await self.storage.prune_orphans(self.assets)
        if missing:
            await self.save()

    async def save(self):
        async with self.save_lock:
            await self.storage.save(self.results, self.assets)

    async def prepare(self, data, context):
        if self.closed:
            raise ServiceValidationError("Announcement Stream is unloading")
        message, prompt = data.get("message", "").strip(), data.get("prompt", "").strip()
        if bool(message) == bool(prompt):
            raise ServiceValidationError("Provide either message or prompt")
        now = dt_util.utcnow()
        expires = dt_util.as_utc(data["expires_at"])
        if not now < expires <= now + timedelta(days=1):
            raise ServiceValidationError("expires_at must be in the next 24 hours")
        try:
            pipeline, engine = self.provider.resolve(data, self.entry.data.get("pipeline_id"))
        except ServiceValidationError:
            return dict(success=False, pending=False, audio_available=False,
                        error="provider_unavailable")
        signature = self.provider.fingerprint(pipeline, engine, data)
        asset_key = digest([signature, "prompt" if prompt else "message",
                            data.get("cache_key") or prompt or message])
        await self.expire()
        if data.get("cache", True) and (asset := self.assets.get(asset_key)):
            return self.cached_audio(asset_key, asset)
        if job := next((j for j in self.jobs.values() if j.asset_key == asset_key
                       and not j.complete), None):
            return await self.wait_ready(job)
        if sum(not j.complete for j in self.jobs.values()) >= MAX_ACTIVE:
            return {"success": False, "pending": True, "error": "busy"}
        job_id = digest([asset_key, uuid.uuid4().hex])
        job = Job(job_id, asset_key, asyncio.get_running_loop().create_future(), expires,
                  now.isoformat(), engine, pipeline)
        self.jobs[job_id] = job
        job.task = self.task(self.generate(job, data, context), "announcement generation")
        return await self.wait_ready(job)

    async def lookup(self, data):
        """Retrieve a caller-named complete-text rendition without synthesis."""
        request = dict(data, message="lookup")
        try:
            pipeline, engine = self.provider.resolve(request, self.entry.data.get("pipeline_id"))
        except ServiceValidationError:
            return dict(success=False, error="provider_unavailable")
        key = digest([self.provider.fingerprint(pipeline, engine, request),
                      "message", data["cache_key"]])
        await self.expire()
        if asset := self.assets.get(key):
            return self.cached_audio(key, asset)
        return dict(success=False, error="cache_miss")

    async def wait_ready(self, job):
        try:
            async with asyncio.timeout(40):
                await asyncio.shield(job.ready)
        except TimeoutError:
            return {"success": False, "pending": True, "job_id": job.key}
        if not job.audio_ready:
            return {"success": False, "job_id": job.key, "error": job.error or "no_audio",
                    "audio_available": False}
        return self.response(job.key, job.stream, job.engine, job.started, job.audio_ready,
                             job.expires.isoformat(), job.message, False)

    def response(self, key, stream, engine, started, ready, expires, message, cached):
        return dict(success=True, job_id=key,
                    url=get_url(self.hass, allow_external=False, allow_cloud=False) + stream.url,
                    engine=engine, duration=0, generation_started=started,
                    audio_ready=ready, expires_at=expires, message=message, cached=cached,
                    audio_available=True)

    def cached_audio(self, asset_key, asset):
        stream = tts.async_create_audio_stream(self.hass)
        stream.async_override_result(self.storage.path(asset_key))
        return self.response(asset["job_id"], stream, asset["engine"], asset["generated_at"],
            dt_util.utcnow().isoformat(), asset["expires_at"], asset["message"], True)

    def status(self, key):
        if job := self.jobs.get(key):
            return dict(success=job.complete and not job.error, complete=job.complete,
                        error=job.error, message=job.message, audio_available=bool(job.audio_ready))
        if result := self.results.get(key):
            return {name: result[name] for name in
                    ["success", "complete", "error", "message", "audio_available"]}
        return dict(success=False, complete=False, error="job_not_found",
                    message="", audio_available=False)

    async def cancel(self, key):
        if (job := self.jobs.get(key)) and not job.complete and job.task:
            job.task.cancel()
            await asyncio.gather(job.task, return_exceptions=True)
            if not job.complete:
                self._cancel_before_start(job)
                await self.save()
                self.schedule_expiry()
        return self.status(key)

    def _cancel_before_start(self, job):
        """A task cancelled before its first instruction cannot run finally."""
        job.complete, job.error = True, "cancelled"
        if not job.ready.done():
            job.ready.set_result(False)
        self.results[job.key] = dict(success=False, complete=True, error="cancelled",
            message=job.message, audio_available=bool(job.audio_ready),
            retain_until=(dt_util.utcnow() + RESULT_RETENTION).isoformat())

    async def drain(self, job, stream):
        chunks, size = [], 0
        async for chunk in stream.async_stream_result():
            size += len(chunk)
            if size > MAX_AUDIO_BYTES:
                raise HomeAssistantError("Audio size limit exceeded")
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
            async with asyncio.timeout(240):
                audio = await self.provider.render(job, data, context, self.drain, self.task)
            # Expired content cannot be reused, but expiration is NOT a failed
            # generation. A consumer may already be playing its native stream.
            if data.get("cache", True) and dt_util.utcnow() < job.expires:
                await self.storage.write(job.asset_key, audio)
                self.assets[job.asset_key] = dict(job_id=job.key, engine=job.engine,
                    message=job.message, generated_at=job.started,
                    expires_at=job.expires.isoformat())
            job.complete = True
        except asyncio.CancelledError:
            job.error = "cancelled"
            job.complete = True
            raise
        except Exception as err:  # Provider errors are reported, never rerouted.
            job.error = type(err).__name__
            job.complete = True
            _LOGGER.warning("Speech job failed (%s)", job.error)
        finally:
            for child in job.children:
                if not child.done():
                    child.cancel()
            if job.children:
                await asyncio.gather(*job.children, return_exceptions=True)
            if not job.ready.done():
                job.ready.set_result(False)
            self.results[job.key] = dict(success=not job.error, complete=True,
                error=job.error, message=job.message, audio_available=bool(job.audio_ready),
                retain_until=(dt_util.utcnow() + RESULT_RETENTION).isoformat())
            await self.save()
            self.schedule_expiry()
            event = DOMAIN + "_failed" if job.error else EVENT_READY
            self.hass.bus.async_fire(event, dict(job_id=job.key, error=job.error,
                cache_key=data.get("cache_key", ""), message=job.message if not job.error else "",
                engine=job.engine, generated_at=job.started,
                expires_at=job.expires.isoformat(), metadata=data.get("metadata", {})))

    def schedule_expiry(self):
        if self.expiry_cancel:
            self.expiry_cancel()
        dates = [dt_util.parse_datetime(a["expires_at"]) for a in self.assets.values()]
        dates += [dt_util.parse_datetime(r["retain_until"]) for r in self.results.values()]
        self.expiry_cancel = async_track_point_in_utc_time(
            self.hass, self.expire, min(dates)) if dates else None

    async def expire(self, _now=None):
        now = dt_util.utcnow()
        expired = [k for k, a in self.assets.items()
                   if dt_util.parse_datetime(a["expires_at"]) <= now]
        survivors = [k for k in self.assets if k not in expired]
        expired += survivors[:max(0, len(survivors) - MAX_CACHE_ENTRIES)]
        for key in expired:
            self.assets.pop(key, None)
            await self.storage.remove(key)
        # Result retention is independent of audio/content expiration. Never
        # evict a running job or cancel a stream to enforce an audio deadline.
        changed = bool(expired)
        for key, result in list(self.results.items()):
            if dt_util.parse_datetime(result["retain_until"]) <= now:
                self.results.pop(key)
                self.jobs.pop(key, None)
                changed = True
        if changed:
            await self.save()
        for key, job in list(self.jobs.items()):
            if job.complete and job.task and job.task.done() and job.asset_key not in self.assets:
                self.jobs.pop(key)
        self.schedule_expiry()

    async def close(self):
        self.closed = True
        if self.expiry_cancel:
            self.expiry_cancel()
        active = [j.task for j in self.jobs.values() if j.task and not j.task.done()]
        for task in active:
            task.cancel()
        if active:
            await asyncio.gather(*active, return_exceptions=True)
        for job in self.jobs.values():
            if not job.complete:
                self._cancel_before_start(job)
        if self.expiry_cancel:
            self.expiry_cancel()
        await self.save()
