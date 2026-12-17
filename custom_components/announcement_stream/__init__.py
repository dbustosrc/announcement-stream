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
    vol.Optional("pipeline_id"): str,
    vol.Optional("tts_entity_id"): cv.entity_id,
    vol.Optional("language"): str,
    vol.Optional("options", default=dict): dict,
    vol.Optional("system_prompt", default=""): vol.All(str, vol.Length(max=4000)),
    vol.Optional("cache", default=True): bool,
    vol.Optional("cache_key", default=""): vol.All(str, vol.Length(max=256)),
    vol.Required("expires_at"): cv.datetime,
    vol.Optional("metadata", default=dict): dict,
}), cv.has_at_least_one_key("message", "prompt"))


async def async_setup(hass, config):
    """Keep actions registered even while the config entry is unavailable."""
    def manager():
        entries = hass.data.get(DOMAIN, {})
        if len(entries) != 1:
            raise ServiceValidationError("Configure one Announcement Stream service")
        return next(iter(entries.values()))

    async def prepare(call):
        return await manager().prepare(dict(call.data), call.context)

    async def status(call):
        return manager().status(call.data["job_id"])

    async def cancel(call):
        return await manager().cancel(call.data["job_id"])

    async def lookup(call):
        return await manager().lookup(dict(call.data))

    hass.services.async_register(DOMAIN, "prepare", prepare, schema=PREPARE_SCHEMA,
                                 supports_response=SupportsResponse.ONLY)
    hass.services.async_register(DOMAIN, "status", status,
                                 schema=vol.Schema({vol.Required("job_id"): str}),
                                 supports_response=SupportsResponse.ONLY)
    hass.services.async_register(DOMAIN, "cancel", cancel,
                                 schema=vol.Schema({vol.Required("job_id"): str}),
                                 supports_response=SupportsResponse.ONLY)
    hass.services.async_register(DOMAIN, "lookup", lookup,
        schema=vol.Schema({vol.Required("cache_key"): vol.All(str, vol.Length(min=1, max=256)),
            vol.Optional("pipeline_id"): str, vol.Optional("tts_entity_id"): cv.entity_id,
            vol.Optional("language"): str, vol.Optional("options", default=dict): dict}),
        supports_response=SupportsResponse.ONLY)
    return True


async def async_migrate_entry(hass, entry):
    """Retain pipeline selection, remove obsolete secondary-provider policy."""
    if entry.version > 2:
        return False
    if entry.version == 1:
        hass.config_entries.async_update_entry(entry, version=2,
            data={"pipeline_id": entry.data["pipeline_id"]} if entry.data.get("pipeline_id") else {})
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
