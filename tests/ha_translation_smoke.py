"""Resolve field labels through HA's real translation loader and flow serializers.

Run with Python 3.14 and Home Assistant 2026.12.4. The temporary config entry
is registered without setup. No broker, network device or cloud account is used.
"""

import asyncio
import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from ha_broker_smoke import config_entry
from ha_upgrade import DOMAIN, HOST, SERIAL
from homeassistant import bootstrap, config_entries, core, loader
from homeassistant.components.config.config_entries import (
    ConfigManagerFlowResourceView,
    OptionManagerFlowResourceView,
)
from homeassistant.helpers import translation

ROOT = Path(__file__).resolve().parents[1]
LANGUAGES = ("en", "ro")
CATEGORIES = ("options", "config", "selector", "entity")
PREFIX = f"component.{DOMAIN}."
BIND = "192.168.10.90"
BUILTIN = {
    "embedded_bind": BIND,
    "embedded_port": 1884,
    "embedded_username": "emblyx",
    "embedded_password": "simulated-device-secret",
    "embedded_device_ip": HOST,
}
SAVED = {
    "mqtt_enabled": True,
    "mqtt_host": "example.local",
    "mqtt_username": "fixture",
    "mqtt_password": "simulated-broker-secret",
    "cloud_enabled": True,
    "local_host": HOST,
    "local_https": True,
    "local_username": "fixture",
    "local_password": "simulated-dashboard-secret",
}


async def resources(hass, language):
    """Check localized files directly too so English fallback cannot hide omissions."""
    path = ROOT / "custom_components" / DOMAIN / "translations" / f"{language}.json"
    raw = json.loads(await hass.async_add_executor_job(path.read_text))
    strings = {}
    for category in CATEGORIES:
        loaded = await translation.async_get_translations(
            hass, language, category, {DOMAIN}
        )
        expected = translation.recursive_flatten(f"{PREFIX}{category}.", raw[category])
        assert loaded == expected, (language, category, loaded.keys() ^ expected.keys())
        strings.update(loaded)
    return strings


def check(view, result, strings, category, expected_step):
    """Require a readable, translated label for every field in the API response."""
    from custom_components.emblyx_native.ui_fields import form_values

    form = view._prepare_result_json(result)
    assert form["step_id"] == expected_step, form.get("errors")
    assert form["type"] == "form"
    for secret in (
        SAVED["local_password"],
        SAVED["mqtt_password"],
        BUILTIN["embedded_password"],
        "pbkdf2_sha256$",
    ):
        assert secret not in repr(form)
    fields = {field["name"]: field for field in form["data_schema"]}
    assert fields
    prefix = f"{PREFIX}{category}.step.{expected_step}."
    for language, catalog in strings.items():

        def text(key, catalog=catalog, language=language):
            value = catalog.get(key)
            assert value and value.strip(), (language, key)
            return value.format(**(form.get("description_placeholders") or {}))

        text(prefix + "title")
        text(prefix + "description")
        labels = []
        for name, field in fields.items():
            # A browser with cached translations falls back to this field name.
            assert "_" not in name, (category, expected_step, name)
            label = text(prefix + "data." + name)
            assert "_" not in label, (language, name, label)
            labels.append(label)
            if expected_step in {"connection", "embedded", "local", "external"}:
                help_text = text(prefix + "data_description." + name)
                assert help_text != label
            select = field.get("selector", {}).get("select", {})
            if key := select.get("translation_key"):
                for option in select["options"]:
                    value = option if isinstance(option, str) else option["value"]
                    text(f"{PREFIX}selector.{key}.options.{value}")
        assert len(set(labels)) == len(labels), (language, labels)
        for error in (form.get("errors") or {}).values():
            text(f"{PREFIX}{category}.error.{error}")
    return form_values(fields)


async def exercise(hass):
    from custom_components.emblyx_native.ui_fields import FIELDS

    def payload(data):
        return {FIELDS[key]: value for key, value in data.items()}

    ce = hass.config_entries
    config = ConfigManagerFlowResourceView(ce.flow)
    opts = OptionManagerFlowResourceView(ce.options)
    entry = config_entry(
        DOMAIN,
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        dict(SAVED),
        SERIAL,
    )
    local = config_entry(
        DOMAIN,
        {"mode": "local", "local_host": "192.168.10.110"},
        {"mqtt_enabled": False},
        "lan:192.168.10.110",
    )
    with patch.object(config_entries.ConfigEntries, "async_setup", return_value=True):
        await ce.async_add(entry)
        await ce.async_add(local)
    strings = {lang: await resources(hass, lang) for lang in LANGUAGES}
    assert strings["en"].keys() == strings["ro"].keys()
    print(
        "PASS  Home Assistant loaded English and Romanian setup, options, selectors and entity labels"
    )

    for path in ("embedded", "mqtt", "local", "cloud"):
        start = await ce.flow.async_init(DOMAIN, context={"source": "user"})
        assert path in start["menu_options"]
        for catalog in strings.values():
            assert catalog[f"{PREFIX}config.step.user.menu_options.{path}"]
        result = await ce.flow.async_configure(start["flow_id"], {"next_step_id": path})
        check(config, result, strings, "config", path)
        if path == "embedded":
            confirm = await ce.flow.async_configure(
                start["flow_id"], payload({**BUILTIN, "node_id": "F0F1F2F3F4F5"})
            )
            check(config, confirm, strings, "config", "confirm_embedded")
        ce.flow.async_abort(start["flow_id"])
    print(
        "PASS  All setup paths resolve translated field names, selector choices and built-in connection help"
    )

    initial = await ce.options.async_init(local.entry_id)
    fields = check(opts, initial, strings, "options", "connection")
    assert "mqtt_serial" in fields and "cloud_enabled" not in fields
    ce.options.async_abort(initial["flow_id"])

    for edit, step, host in (
        ("edit_mqtt", "external", "mqtt_host"),
        ("edit_local", "local", "local_host"),
    ):
        initial = await ce.options.async_init(entry.entry_id)
        flow_id = initial["flow_id"]
        details = await ce.options.async_configure(flow_id, payload({edit: True}))
        fields = check(opts, details, strings, "options", step)
        assert host in fields and "embedded_bind" not in fields
        ce.options.async_abort(flow_id)
    print(
        "PASS  External broker and local dashboard fields include labels and help in both languages"
    )

    initial = await ce.options.async_init(entry.entry_id)
    fields = check(opts, initial, strings, "options", "connection")
    assert {
        "poll_profile",
        "mqtt_mode",
        "edit_mqtt",
        "edit_local",
        "cloud_enabled",
        "pause_cloud_on_mqtt",
    } <= fields.keys()
    assert not ({"mqtt_host", "embedded_bind", "local_host"} & fields.keys())
    for key in ("mqtt_mode", "poll_profile"):
        selector = fields[key]["selector"]["select"]
        assert selector["translation_key"] == key
        assert len(selector["options"]) == 3
    flow_id = initial["flow_id"]
    result = await ce.options.async_configure(
        flow_id, payload({"mqtt_mode": "built-in"})
    )
    fields = check(opts, result, strings, "options", "embedded")
    assert BUILTIN.keys() <= fields.keys()
    assert fields["embedded_port"]["default"] == 1884
    assert not fields["embedded_password"].get("default")
    assert fields["embedded_password"]["selector"]["text"]["type"] == "password"
    invalid = await ce.options.async_configure(
        flow_id, payload({**BUILTIN, "embedded_bind": "0.0.0.0"})
    )
    assert invalid["errors"]["base"] == "embedded_address"
    check(opts, invalid, strings, "options", "embedded")
    confirm = await ce.options.async_configure(flow_id, payload(BUILTIN))
    check(opts, confirm, strings, "options", "confirm_embedded")
    ce.options.async_abort(flow_id)
    assert entry.options == SAVED
    print(
        "PASS  Existing entry, five built-in settings, validation errors and confirmation resolve cleanly in both languages"
    )


async def run(directory):
    (directory / "custom_components").symlink_to(ROOT / "custom_components")
    sys.path.insert(0, str(directory))
    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    try:
        hass.config_entries = config_entries.ConfigEntries(hass, {})
        await loader.async_get_custom_components(hass)
        assert await bootstrap.async_load_base_functionality(hass)
        await hass.async_start()
        await exercise(hass)
    finally:
        await hass.async_stop(force=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work)))
