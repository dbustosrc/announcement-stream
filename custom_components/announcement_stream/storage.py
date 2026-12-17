"""Provider-neutral stream buffers and independently retained terminal results."""

from pathlib import Path
import re

from homeassistant.helpers.storage import Store

from .const import DOMAIN


class JobStorage:
    """Persist outcomes separately so deleting audio never changes success."""

    def __init__(self, hass):
        self.hass = hass
        self.store = Store(hass, 2, DOMAIN + ".jobs")
        self.directory = Path(hass.config.path(DOMAIN, "cache"))

    async def load(self):
        await self.hass.async_add_executor_job(self._mkdir)
        return await self.store.async_load() or {"results": {}, "assets": {}}

    def _mkdir(self):
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.directory.chmod(0o700)

    async def save(self, results, assets):
        await self.store.async_save({"results": results, "assets": assets})

    def path(self, key):
        if not re.fullmatch(r"[a-f0-9]{64}", key):
            raise ValueError("Invalid audio identifier")
        return self.directory / (key + ".mp3")

    async def write(self, key, audio):
        def write():
            path = self.path(key)
            temporary = path.with_suffix(".writing")
            try:
                with temporary.open("wb") as stream:
                    temporary.chmod(0o600)
                    stream.write(audio)
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
        await self.hass.async_add_executor_job(write)

    async def remove(self, key):
        await self.hass.async_add_executor_job(self.path(key).unlink, True)

    async def exists(self, key):
        return await self.hass.async_add_executor_job(self.path(key).is_file)

    async def prune_orphans(self, assets):
        def prune():
            for path in self.directory.iterdir():
                # Include old version-owned buffers, never arbitrary/native TTS files.
                match = re.fullmatch(r"([a-f0-9]{64})(?:\.(?:piper|gemini))?\.(mp3|writing)", path.name)
                if match and (match[1] not in assets or match[2] == "writing" or
                              path.name != match[1] + ".mp3"):
                    path.unlink(missing_ok=True)
        await self.hass.async_add_executor_job(prune)
