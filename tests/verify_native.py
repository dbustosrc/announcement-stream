"""Isolated tests in the installed HA Python; source is supplied through stdin.

No live HA object, network, synthesis, filesystem writes or physical devices.
"""

import asyncio
import copy
from datetime import timedelta
import importlib.abc
import importlib.util
import json
import logging
import sys
import time
import types
from unittest.mock import patch

from homeassistant.core import HomeAssistant, Context, callback
from homeassistant.util import dt as dt_util


class MemorySource(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def __init__(self, files):
        self.files = files

    def find_spec(self, fullname, path=None, target=None):
        rel = fullname.replace(".", "/")
        if rel + "/__init__.py" in self.files:
            return importlib.util.spec_from_loader(fullname, self, is_package=True)
        if rel + ".py" in self.files:
            return importlib.util.spec_from_loader(fullname, self)
        return None

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        rel = module.__name__.replace(".", "/")
        rel += "/__init__.py" if module.__spec__.submodule_search_locations is not None else ".py"
        module.__file__ = "/__memory__/" + rel
        exec(compile(self.files[rel], module.__file__, "exec"), module.__dict__)


async def main():
    started = time.monotonic()
    files = json.load(sys.stdin)["files"]
    package = types.ModuleType("custom_components")
    package.__path__ = []
    sys.modules["custom_components"] = package
    sys.meta_path.insert(0, MemorySource(files))
    from custom_components.announcement_stream import manager as mod
    from custom_components.announcement_stream import PREPARE_SCHEMA
    from custom_components.announcement_stream.config_flow import AnnouncementStreamConfigFlow
    hass = HomeAssistant('/__announcement_stream_memory_only__')
    hass.config.internal_url = 'http://127.0.0.1:8123'
    checks, events = [], []
    @callback
    def on_ready(event):
        events.append(event.data)
    hass.bus.async_listen(mod.EVENT_READY, on_ready)
    stored, writes, tasks = {}, {}, []

    class Entry:
        data = {"pipeline_id": "test", "cache_tts": "tts.gemini", "cache_voice": "leda"}
        def async_create_background_task(self, hass, coro, name):
            task = asyncio.create_task(coro, name=name)
            tasks.append(task)
            return task

    class Store:
        def __init__(self, *args): pass
        async def async_load(self): return copy.deepcopy(stored)
        async def async_save(self, value):
            stored.clear(); stored.update(copy.deepcopy(value))

    class Stream:
        counter = 0
        def __init__(self, engine="piper"):
            Stream.counter += 1
            self.engine = engine
            self.url = '/api/tts_proxy/' + str(Stream.counter) + '.mp3'
            self.queue = None
            self.message = ''
        def async_set_message(self, message): self.message = message
        def async_set_message_stream(self, messages): self.messages = messages
        def async_override_result(self, path): self.path = path
        async def async_stream_result(self):
            if self.queue:
                while (chunk := await self.queue.get()) is not None: yield chunk
            else:
                if hasattr(self,'messages'):
                    parts=[part async for part in self.messages]
                    assert len(parts)==1, 'Complete-text provider must get one full text'
                    self.message=''.join(parts)
                if self.engine == "tts.gemini":
                    gemini_calls.append(self.message)
                    if gemini_failure: raise RuntimeError('simulated provider failure')
                yield b'valid-audio'

    gemini_calls, streams = [], {}
    gemini_failure = False
    gate, pipeline_started = asyncio.Event(), asyncio.Event()
    pipeline_calls, failure = [], ''
    provider_data = {"model": "one"}
    pipeline = types.SimpleNamespace(tts_engine='tts.piper',tts_language='es_MX',tts_voice='claude',
        conversation_engine='conversation.test',to_json=lambda: {'voice': 'claude'})
    provider = types.SimpleNamespace(data=provider_data, options={}, subentries={})
    registry = types.SimpleNamespace(async_get=lambda _: types.SimpleNamespace(config_entry_id='provider'))
    hass.config_entries = types.SimpleNamespace(async_get_entry=lambda _: provider)
    deadlines = []

    def schedule(hass, action, when):
        deadlines.append(when)
        return lambda: None

    class Run:
        def __init__(self, *args, **kwargs): self.callback = kwargs['event_callback']

    class Input:
        def __init__(self, **kwargs): self.kwargs = kwargs
        async def execute(self, validate):
            nonlocal failure
            pipeline_calls.append(self.kwargs['intent_input'])
            callback = self.kwargs['run'].callback
            stream = Stream(); stream.queue = asyncio.Queue(); streams['pipeline'] = stream
            callback(types.SimpleNamespace(type=mod.assist_pipeline.PipelineEventType.RUN_START,
                data={'tts_output': {'token': 'pipeline'}}))
            pipeline_started.set()
            if failure == 'silent':
                await gate.wait()
            if failure == 'before':
                callback(types.SimpleNamespace(type=mod.assist_pipeline.PipelineEventType.ERROR,
                    data={'code': 'test'}))
                return
            stream.queue.put_nowait(b'first')
            await asyncio.sleep(0)
            await gate.wait()
            callback(types.SimpleNamespace(type=mod.assist_pipeline.PipelineEventType.INTENT_END,
                data={'intent_output': {'response': {'speech': {'plain': {'speech': 'Texto completo.'}}}}}))
            if failure == 'after':
                callback(types.SimpleNamespace(type=mod.assist_pipeline.PipelineEventType.ERROR,
                    data={'code': 'test'}))
            stream.queue.put_nowait(b'last');stream.queue.put_nowait(None)

    async def write(key, kind, data): writes[(key, kind)] = data
    def remove(key):
        for kind in ['gemini', 'piper']: writes.pop((key, kind), None)

    def new_manager():
        m = mod.AnnouncementManager(hass, Entry())
        m._mkdir = lambda: None
        m._prune_files = lambda: None
        m._missing_audio = lambda: []
        m.write_audio = write
        m._remove_audio = remove
        return m

    with patch.object(mod, 'Store', Store), \
         patch.object(mod, 'async_track_point_in_utc_time', schedule), \
         patch.object(mod.entity_registry, 'async_get', lambda _: registry), \
         patch.object(mod.assist_pipeline, 'async_get_pipeline', lambda *a, **k: pipeline), \
         patch.object(mod.tts, 'async_create_stream', lambda h, e, *a, **kw: Stream(e)), \
         patch.object(mod.tts, 'async_create_audio_stream', lambda *a, **k: Stream()), \
         patch.object(mod.tts, 'async_get_stream', lambda h, t: streams[t]), \
         patch.object(mod, 'PipelineRun', Run), patch.object(mod, 'PipelineInput', Input):
        flow = AnnouncementStreamConfigFlow()
        flow.hass = hass
        flow.context = {'source': 'user'}
        with patch.object(flow, '_async_current_entries', lambda: []), \
             patch.object(mod.assist_pipeline, 'async_get_pipelines', lambda _: [types.SimpleNamespace(id='test',name='Test')]), \
             patch.object(mod.tts, 'get_engine_instance', lambda *a: object()):
            form = await flow.async_step_user()
            assert form['type'] == 'form'
            result = await flow.async_step_user(dict(Entry.data))
            assert result['type'] == 'create_entry'
        checks.append('native config flow displays selectors and accepts existing providers')
        m = new_manager();await m.load()
        assert not deadlines, 'idle manager must not schedule polling'
        checks.append('idle integration has no recurring task or deadline')
        signature = m.signature();provider_data['model'] = 'two'
        assert m.signature() != signature
        checks.append('effective model change invalidates signature')
        data = PREPARE_SCHEMA({'prompt': 'Saluda.', 'cache_key': 'arrival',
            'expires_at': (dt_util.utcnow()+timedelta(minutes=5)).isoformat(),
            'metadata': {'category': 'arrival'}})
        prepare = asyncio.create_task(m.prepare(data, Context()))
        await pipeline_started.wait()
        response = await prepare
        assert response['success'] and not gate.is_set()
        assert not m.status(response['job_id'])['complete']
        checks.append('first audio returned while LLM is still generating')
        repeat = await m.prepare(data, Context())
        assert repeat['url'] == response['url'] and len(pipeline_calls) == 1
        checks.append('concurrent preparation shares one generation and stream')
        gate.set();await m.jobs[response['job_id']].task;await asyncio.sleep(0)
        assert len(gemini_calls) == 1 and gemini_calls[0] == 'Texto completo.'
        assert len(events) == 1 and events[0]['metadata']['category'] == 'arrival'
        checks.append('Gemini gets exactly one complete text; one content event')
        cached = await m.prepare(dict(data, expires_at=dt_util.utcnow()+timedelta(minutes=10)), Context())
        assert cached['engine'] == 'gemini' and cached['cached']
        assert cached['expires_at'] == response['expires_at']
        assert len(gemini_calls) == 1 and len(pipeline_calls) == 1
        checks.append('cache hit reuses Gemini and preserves original expiry')
        await m.close()
        reloaded = new_manager();await reloaded.load()
        assert (await reloaded.prepare(data, Context()))['engine'] == 'gemini'
        checks.append('cache metadata survives entry reload without generation')
        key = response['job_id'];reloaded.records[key]['expires_at'] = (dt_util.utcnow()-timedelta(seconds=1)).isoformat()
        await reloaded.expire()
        assert key not in reloaded.records and (key, 'gemini') not in writes
        checks.append('expiry removes only owned audio and metadata')
        gemini_failure = True
        direct = PREPARE_SCHEMA({'message': '[Risas] Hola.', 'expires_at': data['expires_at']})
        a = await reloaded.prepare(direct, Context());await reloaded.jobs[a['job_id']].task
        b = await reloaded.prepare(direct, Context())
        assert b['engine'] == 'piper' and len(gemini_calls) == 2
        assert mod.plain('[Risas] Hola.') == 'Hola.'
        checks.append('failed Gemini keeps Piper; repetition does not retry quota')
        changed_signature=reloaded.signature()
        provider_data['model']='three'
        assert reloaded.signature()!=changed_signature
        changed=await reloaded.prepare(direct,Context());await reloaded.jobs[changed['job_id']].task
        assert changed['job_id'] != a['job_id'] and len(gemini_calls)==3
        checks.append('changed model creates a unique native full-text stream, without global cache clearing')
        failure = 'before'
        fallback = await reloaded.prepare(dict(data, cache_key='fallback', fallback='Bienvenido.'), Context())
        await reloaded.jobs[fallback['job_id']].task
        assert fallback['success'] and reloaded.records[fallback['job_id']]['message'] == 'Bienvenido.'
        checks.append('pre-audio failure uses one literal fallback')
        failure = 'after'
        partial = await reloaded.prepare(dict(data, cache_key='partial', fallback='Must not play'), Context())
        await asyncio.sleep(0)
        assert not reloaded.status(partial['job_id'])['success']
        checks.append('partial generation is not reported as success or followed by fallback')
        failure = '';gate.clear();pipeline_started.clear()
        pending = asyncio.create_task(reloaded.prepare(dict(data,cache_key='cancel'), Context()))
        await pipeline_started.wait();await pending
        await reloaded.close()
        assert all(t.done() for t in tasks)
        checks.append('unload cancels all owned pipeline and reader tasks')
        cancelling = new_manager();await cancelling.load()
        failure = 'silent';gate.clear();pipeline_started.clear()
        # Cancel before a producer can deliver its first audio byte.
        waiting = asyncio.create_task(cancelling.prepare(dict(data,cache_key='before-first-byte'), Context()))
        await pipeline_started.wait()
        await cancelling.close()
        cancelled = await waiting
        assert not cancelled['success'] and cancelled['error'] == 'cancelled'
        checks.append('unload before first byte returns failure, never a success with no URL')
        try:
            await reloaded.prepare(dict(direct, prompt='both'), Context())
        except mod.ServiceValidationError: pass
        else: raise AssertionError('ambiguous input accepted')
        checks.append('ambiguous input rejected')
    print(json.dumps({'passed': len(checks), 'failed': 0, 'checks': checks,
                      'elapsed_seconds': round(time.monotonic()-started,3),
                      'environment': 'installed HA, isolated memory; mocked synthesis/files/events'}))


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    try:
        asyncio.run(main())
    except Exception as error:
        import traceback
        print(json.dumps({'failed': 1, 'error': repr(error), 'trace': traceback.format_exc()}))
        sys.exit(1)
