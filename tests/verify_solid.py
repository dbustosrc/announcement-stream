"""Native HA isolation: job lifecycle, explicit providers, no physical calls."""

import asyncio
import copy
from datetime import timedelta
import importlib.abc
import importlib.util
import json
import logging
from pathlib import Path
import sys
import time
import types
from unittest.mock import patch

from homeassistant.core import Context, HomeAssistant
from homeassistant.util import dt as dt_util


class MemorySource(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, files):
        self.files = files

    def find_spec(self, fullname, path=None, target=None):
        name = fullname.replace(".", "/")
        if name + "/__init__.py" in self.files:
            return importlib.util.spec_from_loader(fullname, self, is_package=True)
        if name + ".py" in self.files:
            return importlib.util.spec_from_loader(fullname, self)
        return None

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        name = module.__name__.replace(".", "/")
        name += "/__init__.py" if module.__spec__.submodule_search_locations is not None else ".py"
        module.__file__ = "/__memory__/" + name
        exec(compile(self.files[name], module.__file__, "exec"), module.__dict__)


async def main():
    started = time.monotonic()
    files = json.load(sys.stdin)["files"]
    package = types.ModuleType("custom_components")
    package.__path__ = []
    sys.modules["custom_components"] = package
    sys.meta_path.insert(0, MemorySource(files))
    from custom_components.announcement_stream import manager as mod
    from custom_components.announcement_stream import providers as native
    from custom_components.announcement_stream import PREPARE_SCHEMA, async_migrate_entry
    from custom_components.announcement_stream.config_flow import AnnouncementStreamConfigFlow

    hass = HomeAssistant('/__announcement_solid_memory__')
    hass.config.internal_url = 'http://127.0.0.1:8123'
    checks, events, tasks, calls, deadlines = [], [], [], [], []
    persisted, audio = {}, {}
    provider_data = {"model": "one"}
    registry = types.SimpleNamespace(async_get=lambda _: types.SimpleNamespace(config_entry_id='provider'))
    provider = types.SimpleNamespace(data=provider_data, options={}, subentries={})
    hass.config_entries = types.SimpleNamespace(async_get_entry=lambda _: provider)
    gate, pipeline_started = asyncio.Event(), asyncio.Event()
    failure = ''
    available = {'tts.local_a', 'tts.local_b', 'tts.optional_cloud'}

    def pipeline(name):
        return types.SimpleNamespace(id=name, name=name, tts_engine='tts.local_a' if name == 'a' else 'tts.local_b',
            conversation_engine='conversation.' + name, tts_language='es', tts_voice='test',
            to_json=lambda: {'id': name, 'engine': 'tts.local_a' if name == 'a' else 'tts.local_b'})

    class Entry:
        data = {'pipeline_id': 'a'}

        def async_create_background_task(self, hass, coro, name):
            task = asyncio.create_task(coro, name=name)
            tasks.append(task)
            return task

    class Storage:
        async def load(self):
            return copy.deepcopy(persisted) or {'results': {}, 'assets': {}}

        async def save(self, results, assets):
            persisted.clear()
            persisted.update(copy.deepcopy({'results': results, 'assets': assets}))

        async def exists(self, key):
            return key in audio

        async def prune_orphans(self, assets):
            pass

        async def write(self, key, data):
            audio[key] = data

        async def remove(self, key):
            audio.pop(key, None)

        def path(self, key):
            return Path('/__memory__/' + key + '.mp3')

    streams = {}

    class Stream:
        count = 0

        def __init__(self, engine='buffer'):
            Stream.count += 1
            self.url = '/api/tts_proxy/' + str(Stream.count)
            self.engine = engine
            self.queue = None

        def async_set_message_stream(self, source):
            self.messages = source

        def async_override_result(self, path):
            self.path = path

        async def async_stream_result(self):
            if self.queue:
                while (chunk := await self.queue.get()) is not None:
                    yield chunk
            else:
                parts = [v async for v in self.messages]
                assert len(parts) == 1, 'Complete text must be a single provider request'
                calls.append(('tts', self.engine, ''.join(parts)))
                if failure == 'message':
                    raise RuntimeError('simulated TTS failure')
                yield b'audio'

    class Run:
        def __init__(self, *args, **kwargs):
            self.callback = kwargs['event_callback']
            self.pipeline = kwargs['pipeline']

    class Input:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

        async def execute(self, validate):
            cb = self.kwargs['run'].callback
            calls.append(('pipeline', self.kwargs['run'].pipeline.id, self.kwargs['intent_input']))
            stream = Stream()
            stream.queue = asyncio.Queue()
            token = str(id(stream))
            streams[token] = stream
            cb(types.SimpleNamespace(type=native.assist_pipeline.PipelineEventType.RUN_START,
                                     data={'tts_output': {'token': token}}))
            pipeline_started.set()
            if failure == 'before':
                cb(types.SimpleNamespace(type=native.assist_pipeline.PipelineEventType.ERROR, data={'code': 'failure'}))
                return
            if failure != 'silent':
                stream.queue.put_nowait(b'first')
                await asyncio.sleep(0)
            await gate.wait()
            cb(types.SimpleNamespace(type=native.assist_pipeline.PipelineEventType.INTENT_END,
                data={'intent_output': {'response': {'speech': {'plain': {'speech': 'Complete text.'}}}}}))
            if failure == 'after':
                cb(types.SimpleNamespace(type=native.assist_pipeline.PipelineEventType.ERROR, data={'code': 'failure'}))
            stream.queue.put_nowait(b'last')
            stream.queue.put_nowait(None)

    def schedule(hass, callback, when):
        deadlines.append(when)
        return lambda: None

    def manager():
        value = mod.AnnouncementManager(hass, Entry())
        value.storage = Storage()
        return value

    def request(**kwargs):
        return PREPARE_SCHEMA(dict(expires_at=dt_util.utcnow() + timedelta(minutes=5), **kwargs))

    with patch.object(native.assist_pipeline, 'async_get_pipeline', lambda h, p: pipeline(p)), \
         patch.object(native.tts, 'get_engine_instance', lambda h, e: object() if e in available else None), \
         patch.object(native.entity_registry, 'async_get', lambda h: registry), \
         patch.object(native.tts, 'async_create_stream', lambda h, e, *a, **kw: Stream(e)), \
         patch.object(native.tts, 'async_get_stream', lambda h, token: streams[token]), \
         patch.object(native, 'PipelineRun', Run), patch.object(native, 'PipelineInput', Input), \
         patch.object(mod.tts, 'async_create_audio_stream', lambda *a: Stream()), \
         patch.object(mod, 'async_track_point_in_utc_time', schedule), \
         patch.object(type(hass.bus), 'async_fire', lambda self, event, data=None, **kw: events.append((event, data))):
        m = manager()
        await m.load()
        assert not deadlines
        checks.append('idle manager has no periodic task')
        data = request(prompt='Generate.', cache_key='one')
        pending = asyncio.create_task(m.prepare(data, Context()))
        await pipeline_started.wait()
        result = await pending
        assert result['success'] and not gate.is_set() and result['engine'] == 'tts.local_a'
        assert not m.status(result['job_id'])['complete']
        checks.append('audio is ready while LLM generation remains incomplete')
        repeated = await m.prepare(data, Context())
        assert repeated['job_id'] == result['job_id'] and len(calls) == 1
        gate.set()
        await m.jobs[result['job_id']].task
        assert m.status(result['job_id'])['success']
        assert len(calls) == 1
        checks.append('one native pipeline request; no automatic secondary TTS or fallback')
        assert len([e for e in events if e[0] == mod.EVENT_READY]) == 1
        checks.append('one completion event with complete text')
        repeat = await m.prepare(data, Context())
        assert repeat['cached'] and repeat['job_id'] == result['job_id']
        checks.append('explicit same request reuses its own rendition')
        key = m.jobs[result['job_id']].asset_key
        m.assets[key]['expires_at'] = (dt_util.utcnow() - timedelta(seconds=1)).isoformat()
        await m.expire()
        assert key not in m.assets and m.status(result['job_id'])['success']
        checks.append('audio expiration during playback never erases a successful outcome')
        reloaded = manager()
        await reloaded.load()
        assert reloaded.status(result['job_id'])['success']
        checks.append('terminal success survives reload independently of expired audio')
        assert reloaded.status('missing') == dict(success=False, complete=False, error='job_not_found',
                                                message='', audio_available=False)
        checks.append('unknown job is not falsely marked complete')

        before = len(calls)
        missing = await reloaded.prepare(request(message='Hi', tts_entity_id='tts.absent'), Context())
        assert not missing['success'] and not missing['audio_available'] and len(calls) == before
        checks.append('missing provider returns controlled pre-audio failure')
        available.discard('tts.optional_cloud')
        direct = await reloaded.prepare(request(message='Hi', pipeline_id='b', cache_key='local-b'), Context())
        await reloaded.jobs[direct['job_id']].task
        assert direct['engine'] == 'tts.local_b'
        checks.append('multiple local TTS entities selected by explicit pipeline without a cloud provider')
        second = await reloaded.prepare(request(prompt='Another.', pipeline_id='b', cache_key='llm-b'), Context())
        await reloaded.jobs[second['job_id']].task
        assert ('pipeline', 'b', 'Another.') in calls
        checks.append('multiple LLM entities selected through explicit pipelines')
        available.add('tts.optional_cloud')
        explicit = request(message='One complete piece.', tts_entity_id='tts.optional_cloud', cache_key='caller-chosen')
        cloud = await reloaded.prepare(explicit, Context())
        await reloaded.jobs[cloud['job_id']].task
        assert ('tts', 'tts.optional_cloud', 'One complete piece.') in calls
        assert (await reloaded.lookup(dict(cache_key='caller-chosen', tts_entity_id='tts.optional_cloud')))['job_id'] == cloud['job_id']
        count = len(calls)
        miss = await reloaded.lookup(dict(cache_key='missing', tts_entity_id='tts.optional_cloud'))
        assert miss['error'] == 'cache_miss' and len(calls) == count
        checks.append('caller-selected complete-text TTS and lookup never invoke an implicit provider')
        provider_data['model'] = 'two'
        assert (await reloaded.lookup(dict(cache_key='caller-chosen', tts_entity_id='tts.optional_cloud')))['error'] == 'cache_miss'
        changed = await reloaded.prepare(explicit, Context())
        await reloaded.jobs[changed['job_id']].task
        assert changed['job_id'] != cloud['job_id']
        checks.append('effective provider model change invalidates only its own rendition')

        uncached = await reloaded.prepare(request(message='Do not retain audio.',
            tts_entity_id='tts.local_a', cache=False, cache_key='uncached'), Context())
        uncached_job = reloaded.jobs[uncached['job_id']]
        await uncached_job.task
        assert uncached_job.asset_key not in reloaded.assets and reloaded.status(uncached_job.key)['success']
        checks.append('cache can be disabled without losing terminal status')

        failure = 'before'
        no_audio = await reloaded.prepare(request(prompt='Fail before.', cache_key='before'), Context())
        assert not no_audio['success'] and no_audio['audio_available'] is False
        checks.append('pre-audio failure never starts an integration-owned fallback')
        failure = 'after'
        partial = await reloaded.prepare(request(prompt='Fail after.', cache_key='after'), Context())
        await reloaded.jobs[partial['job_id']].task
        assert partial['success'] and not reloaded.status(partial['job_id'])['success']
        assert reloaded.status(partial['job_id'])['audio_available']
        checks.append('partial speech is a failed job with audio, never a completed successful generation')
        failure = ''
        gate.clear()
        late = await reloaded.prepare(request(prompt='Cross deadline.', cache_key='late'), Context())
        job = reloaded.jobs[late['job_id']]
        job.expires = dt_util.utcnow() - timedelta(seconds=1)
        await reloaded.expire()
        assert not job.task.done()
        gate.set()
        await job.task
        assert reloaded.status(job.key)['success'] and job.asset_key not in reloaded.assets
        checks.append('content expiration does not cancel an already-started native stream')
        gate.clear()
        cancel = await reloaded.prepare(request(prompt='Cancel.', cache_key='cancel'), Context())
        state = await reloaded.cancel(cancel['job_id'])
        assert state['complete'] and state['error'] == 'cancelled' and not state['success']
        checks.append('explicit cancellation records a terminal failure')
        failure = 'silent'
        pipeline_started.clear()
        waiting = asyncio.create_task(reloaded.prepare(request(prompt='Unload.', cache_key='unload'), Context()))
        await pipeline_started.wait()
        await reloaded.close()
        cancelled = await waiting
        assert not cancelled['success'] and cancelled['error'] == 'cancelled'
        assert all(t.done() for t in tasks)
        checks.append('unload wakes pre-audio waiters and cancels owned tasks')
        flow = AnnouncementStreamConfigFlow()
        flow.hass = hass
        flow.context = {'source': 'user'}
        with patch.object(flow, '_async_current_entries', lambda: []), \
             patch.object(native.assist_pipeline, 'async_get_pipelines', lambda h: [pipeline('a'), pipeline('b')]):
            assert (await flow.async_step_user({}))['type'] == 'create_entry'
            assert (await flow.async_step_user({'pipeline_id': 'b'}))['data'] == {'pipeline_id': 'b'}
        checks.append('configuration requires no secondary TTS or vendor-specific entity')
        updates = []
        hass.config_entries.async_update_entry = lambda entry, **kwargs: updates.append(kwargs)
        entry = types.SimpleNamespace(version=1, data={'pipeline_id': 'b', 'cache_tts': 'tts.old'})
        assert await async_migrate_entry(hass, entry)
        assert updates == [{'version': 2, 'data': {'pipeline_id': 'b'}}]
        checks.append('config migration retains pipeline while removing obsolete secondary-provider policy')
        try:
            PREPARE_SCHEMA(dict(message='x', fallback='not allowed', expires_at=dt_util.utcnow()))
        except Exception:
            pass
        else:
            raise AssertionError('Old internal fallback was silently accepted')
        checks.append('obsolete fallback field rejected rather than silently executed')
        await m.close()
    print(json.dumps({'passed': len(checks), 'failed': 0, 'checks': checks,
        'elapsed_seconds': round(time.monotonic() - started, 3),
        'environment': 'native HA isolated memory; mocked providers/storage; no physical calls'}))


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    try:
        asyncio.run(main())
    except Exception as error:
        import traceback
        print(json.dumps({'failed': 1, 'error': repr(error), 'trace': traceback.format_exc()}))
        sys.exit(1)
