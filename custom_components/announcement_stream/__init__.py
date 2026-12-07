"""Expose native Assist streaming to scripts without an external bridge."""

from homeassistant.core import SupportsResponse
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers import config_validation as cv
import voluptuous as vol

from .const import DOMAIN
from .manager import AnnouncementManager

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)

PREPARE_SCHEMA = vol.All(vol.Schema({
    vol.Optional("message", default=""): vol.All(str, vol.Length(max=16000)),
    vol.Optional("prompt", default=""): vol.All(str, vol.Length(max=24000)),
    vol.Optional("fallback", default=""): vol.All(str, vol.Length(max=16000)),
    vol.Optional("cache_key", default=""): vol.All(str, vol.Length(max=256)),
    vol.Required("expires_at"): cv.datetime,
    vol.Optional("metadata", default=dict): dict,
}), cv.has_at_least_one_key("message", "prompt"))


async def async_setup(hass, config):
    """Keep actions registered even while the config entry is unavailable."""
    async def prepare(call):
        if not (entries := hass.data.get(DOMAIN)):
            raise ServiceValidationError("Announcement Stream is not configured")
        return await next(iter(entries.values())).prepare(dict(call.data), call.context)

    async def status(call):
        if not (entries := hass.data.get(DOMAIN)):
            raise ServiceValidationError("Announcement Stream is not configured")
        return next(iter(entries.values())).status(call.data["job_id"])

    hass.services.async_register(DOMAIN, "prepare", prepare, schema=PREPARE_SCHEMA,
                                 supports_response=SupportsResponse.ONLY)
    hass.services.async_register(DOMAIN, "status", status,
                                 schema=vol.Schema({vol.Required("job_id"): str}),
                                 supports_response=SupportsResponse.ONLY)
    return True


async def async_setup_entry(hass, entry):
    manager = AnnouncementManager(hass, entry)
    await manager.load()
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = manager
    entry.runtime_data = manager
    return True


async def async_unload_entry(hass, entry):
    await entry.runtime_data.close()
    hass.data[DOMAIN].pop(entry.entry_id, None)
    return True
