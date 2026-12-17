"""Choose an optional default pipeline; every call can select its provider."""

from homeassistant import config_entries
from homeassistant.components import assist_pipeline, tts
from homeassistant.helpers import selector
import voluptuous as vol

from .const import DOMAIN


class AnnouncementStreamConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """One coordinator using existing providers."""

    VERSION = 2

    async def async_step_user(self, user_input=None):
        if self._async_current_entries():
            return self.async_abort(reason="single_instance_allowed")
        return await self._configure(user_input)

    async def async_step_reconfigure(self, user_input=None):
        return await self._configure(user_input, self._get_reconfigure_entry())

    async def _configure(self, user_input, entry=None):
        errors = {}
        if user_input is not None:
            try:
                if user_input.get("pipeline_id"):
                    pipeline = assist_pipeline.async_get_pipeline(self.hass, user_input["pipeline_id"])
                    if not pipeline.tts_engine or tts.get_engine_instance(self.hass, pipeline.tts_engine) is None:
                        raise ValueError("Pipeline requires an available TTS provider")
            except (ValueError, assist_pipeline.PipelineNotFound):
                errors["base"] = "invalid_provider"
            else:
                data = {"pipeline_id": user_input["pipeline_id"]} if user_input.get("pipeline_id") else {}
                if entry is not None:
                    return self.async_update_reload_and_abort(entry,
                        data_updates={"pipeline_id": user_input.get("pipeline_id", "")})
                return self.async_create_entry(title="Announcement Stream", data=data)
        pipelines = assist_pipeline.async_get_pipelines(self.hass)
        schema = vol.Schema({
            vol.Optional("pipeline_id", default=""): selector.SelectSelector(selector.SelectSelectorConfig(
                options=[{"value": "", "label": "Select on each action"}] +
                    [{"value": p.id, "label": p.name} for p in pipelines],
            )),
        })
        if entry is not None:
            schema = self.add_suggested_values_to_schema(schema, entry.data)
        return self.async_show_form(step_id="reconfigure" if entry else "user", data_schema=schema, errors=errors)
