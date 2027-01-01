"""HA 2026.12.4 onboarding and migration with synthetic devices and zero sockets.

Run with Python 3.14 and the HA dependencies in ha_broker_smoke.py.
"""

import asyncio
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from ha_broker_smoke import config_entry
from ha_upgrade import DOMAIN, HOST, SERIAL, snapshot
from homeassistant import bootstrap, config_entries, core, loader
from homeassistant.components import hassio
from homeassistant.components.config.config_entries import (
    ConfigManagerFlowResourceView,
    OptionManagerFlowResourceView,
)

_BUILTIN = "built-in"
_EXTERNAL = "external"
_OFF = "off"
MOCK_MQTT = "MQTT-test-password"
MOCK_SUPERVISOR = "supervisor-test-password"
MOCK_LAN = "LAN-test-password"
MOCK_EMBEDDED = "Embedded-test-password"
EMBEDDED = {
    "embedded_bind": "192.168.10.90",
    "embedded_device_ip": HOST,
    "embedded_username": "emblyx",
    "embedded_password": MOCK_EMBEDDED,
}
MANUAL = {
    "mqtt_host": "broker.local",
    "mqtt_username": "test-client",
    "mqtt_password": MOCK_MQTT,
    "mqtt_port": 8883,
    "mqtt_tls": True,
}


def form(view, result):
    """Check the same form/response representation the frontend receives."""
    output = view._prepare_result_json(result)
    for secret in (
        MOCK_MQTT,
        MOCK_SUPERVISOR,
        MOCK_LAN,
        MOCK_EMBEDDED,
        "pbkdf2_sha256$",
    ):
        assert secret not in repr(output)
    return {field["name"]: field for field in output.get("data_schema", [])}


async def _submit(manager, flow_id, values):
    """Submit the field names actually sent by the Home Assistant frontend."""
    from custom_components.emblyx_native.ui_fields import FIELDS

    visible = {FIELDS.get(key, key): value for key, value in values.items()}
    result = await manager.async_configure(flow_id, visible)
    if result["type"] == "create_entry":
        stored = result["data"]
        assert not set(FIELDS.values()).intersection(stored)
        assert not {
            "mqtt_mode",
            "edit_mqtt",
            "edit_local",
            "confirm_embedded",
        }.intersection(stored)
    return result


def _checked_fields(view, result):
    """Check user-facing field names, then index by stored option name."""
    from custom_components.emblyx_native.ui_fields import FIELDS

    fields = form(view, result)
    names = {label: key for key, label in FIELDS.items()}
    assert len(names) == len(FIELDS)
    assert all(key in names and "_" not in key for key in fields), fields.keys()
    return {names[label]: spec for label, spec in fields.items()}


async def test_profile(hass, options_view, scan):
    options = hass.config_entries.options
    saved = {
        "local_host": HOST,
        "local_username": "fixture",
        "local_password": MOCK_LAN,
        "local_https": True,
        "allow_insecure_local": False,
        "mqtt_enabled": True,
        "cloud_enabled": True,
        "poll_interval": 15,
    }
    entry = config_entry(
        DOMAIN,
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        saved.copy(),
        SERIAL,
    )
    await hass.config_entries.async_add(entry)
    await hass.async_block_till_done()
    assert entry.state == config_entries.ConfigEntryState.LOADED, entry.reason
    start = await options.async_init(entry.entry_id)
    fields = _checked_fields(options_view, start)
    assert start["step_id"] == "connection"
    assert fields.keys() == {
        "mqtt_mode",
        "poll_profile",
        "cloud_enabled",
        "pause_cloud_on_mqtt",
        "edit_mqtt",
        "edit_local",
    }
    assert fields["mqtt_mode"]["default"] == _EXTERNAL
    choices = fields["mqtt_mode"]["selector"]["select"]["options"]
    assert {item["value"] if isinstance(item, dict) else item for item in choices} == {
        _BUILTIN,
        _EXTERNAL,
        _OFF,
    }
    assert fields["poll_profile"]["default"] == "eco"
    assert fields["poll_profile"]["selector"]["select"]["options"] == [
        "eco",
        "balanced",
        "performance",
    ]
    assert fields["pause_cloud_on_mqtt"]["default"] is False
    result = await _submit(
        options,
        start["flow_id"],
        {"poll_profile": "balanced", "pause_cloud_on_mqtt": True},
    )
    assert result["type"] == "create_entry", result.get("errors")
    _checked_fields(options_view, result)
    await hass.async_block_till_done()
    assert entry.options["poll_profile"] == "balanced"
    assert entry.options["pause_cloud_on_mqtt"] is True
    assert all(entry.options[k] == v for k, v in saved.items())
    assert entry.data["refresh_token"] == "fixture"
    scan.assert_not_awaited()
    print(
        "PASS  b2 profile-only update preserves LAN credentials, fallback, token and old poll interval"
    )
    return entry


async def test_mqtt(hass, view, opts_view, automatic):
    flow = hass.config_entries.flow
    options = hass.config_entries.options
    start = await flow.async_init(DOMAIN, context={"source": "user"})
    assert "mqtt" in start["menu_options"]
    step = await _submit(flow, start["flow_id"], {"next_step_id": "mqtt"})
    fields = _checked_fields(view, step)
    assert fields["mqtt_password"]["selector"]["text"]["type"] == "password"
    assert fields["mqtt_host"]["default"] == ""
    assert fields["poll_profile"]["default"] == "eco"
    choices = await _submit(flow, start["flow_id"], {} if automatic else MANUAL.copy())
    assert choices["step_id"] == "mqtt_device", choices.get("errors")
    assert len(_checked_fields(view, choices)["node_id"]["options"]) == 2
    serial = "A1A2A3A4A5A6" if automatic else "B1B2B3B4B5B6"
    result = await _submit(flow, start["flow_id"], {"node_id": serial})
    assert result["type"] == "create_entry", result.get("errors")
    _checked_fields(view, result)
    await hass.async_block_till_done()
    entry = result["result"]
    assert entry.unique_id == serial
    assert entry.data == {"mode": "mqtt", "node_id": serial}
    assert entry.state == config_entries.ConfigEntryState.LOADED, entry.reason
    assert entry.options["poll_profile"] == "eco"
    assert entry.options["mqtt_enabled"]
    assert not entry.runtime_data.local and not entry.runtime_data.cloud
    opened = await options.async_init(entry.entry_id)
    fields = _checked_fields(opts_view, opened)
    assert "cloud_enabled" not in fields and "mqtt_serial" not in fields
    if automatic:
        assert not any(key in entry.options for key in MANUAL)
        options.async_abort(opened["flow_id"])
        print(
            "PASS  Supervisor broker discovery keeps credentials out of the config entry"
        )
    else:
        assert all(entry.options[key] == value for key, value in MANUAL.items())
        external = await _submit(options, opened["flow_id"], {"edit_mqtt": True})
        assert external["step_id"] == "external"
        external_fields = _checked_fields(opts_view, external)
        assert not external_fields["mqtt_password"].get("default")
        assert (
            "embedded_bind" not in external_fields
            and "local_host" not in external_fields
        )
        denied = await _submit(options, opened["flow_id"], {"mqtt_host": "other.local"})
        assert denied["errors"]["base"] == "broker_credentials"
        _checked_fields(opts_view, denied)
        options.async_abort(opened["flow_id"])
        opened = await options.async_init(entry.entry_id)
        changed = await _submit(
            options, opened["flow_id"], {"poll_profile": "performance"}
        )
        assert changed["type"] == "create_entry", changed.get("errors")
        _checked_fields(opts_view, changed)
        await hass.async_block_till_done()
        assert entry.options["mqtt_password"] == MOCK_MQTT
        assert entry.options["poll_profile"] == "performance"
        print(
            "PASS  Explicit broker pairing hides passwords and blocks their reuse on a different host"
        )
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_embedded(hass, view, opts_view, legacy, listen, scan, local):
    """Verify HA's real form serialization, save/abort, migration and restart."""
    ce = hass.config_entries
    flow = ce.flow
    options = ce.options
    saved = dict(legacy.options)
    local.reset_mock()
    start = await options.async_init(legacy.entry_id)
    fields = _checked_fields(opts_view, start)
    assert fields["mqtt_mode"]["default"] == _EXTERNAL
    local_form = await _submit(options, start["flow_id"], {"edit_local": True})
    assert local_form["step_id"] == "local"
    local_fields = _checked_fields(opts_view, local_form)
    assert "local_host" in local_fields and "mqtt_host" not in local_fields
    assert not local_fields["local_password"].get("default")
    denied_local = await _submit(
        options, start["flow_id"], {"local_host": "192.168.10.31"}
    )
    assert denied_local["step_id"] == "local"
    assert denied_local["errors"]["base"] == "incomplete_credentials"
    _checked_fields(opts_view, denied_local)
    options.async_abort(start["flow_id"])
    assert legacy.options == saved
    start = await options.async_init(legacy.entry_id)
    with patch(
        "custom_components.emblyx_native.config_flow.async_suggest_bind",
        return_value=EMBEDDED["embedded_bind"],
    ) as suggest:
        new = await _submit(
            options, start["flow_id"], {"mqtt_mode": _BUILTIN, "poll_profile": "eco"}
        )
        suggest.assert_awaited_once_with(hass, HOST)
    assert new["step_id"] == "embedded", new.get("errors")
    fields = _checked_fields(opts_view, new)
    assert fields.keys() == {*EMBEDDED, "embedded_port"}
    assert fields["embedded_bind"]["default"] == EMBEDDED["embedded_bind"]
    assert fields["embedded_username"]["default"] == "emblyx"
    assert fields["embedded_username"]["selector"]["text"]["autocomplete"] == "off"
    assert (
        fields["embedded_password"]["selector"]["text"]["autocomplete"]
        == "new-password"
    )
    assert not fields["embedded_device_ip"].get("default")
    assert fields["embedded_port"]["default"] == 1884
    assert fields["embedded_password"]["default"] == ""
    assert fields["embedded_password"]["selector"]["text"]["type"] == "password"
    bad = await _submit(
        options, start["flow_id"], {**EMBEDDED, "embedded_bind": "0.0.0.0"}
    )
    assert bad["errors"]["base"] == "embedded_address"
    _checked_fields(opts_view, bad)
    confirm = await _submit(options, start["flow_id"], EMBEDDED.copy())
    assert confirm["step_id"] == "confirm_embedded", confirm.get("errors")
    assert _checked_fields(opts_view, confirm)["confirm_embedded"]["default"] is False
    assert confirm["description_placeholders"]["serial_suffix"] == SERIAL[-6:]
    unchecked = await _submit(options, start["flow_id"], {})
    assert unchecked["errors"]["base"] == "embedded_confirm"
    _checked_fields(opts_view, unchecked)
    listen.assert_not_awaited()
    assert legacy.options == saved
    result = await _submit(options, start["flow_id"], {"confirm_embedded": True})
    assert result["type"] == "create_entry", result.get("errors")
    _checked_fields(opts_view, result)
    await hass.async_block_till_done()
    assert legacy.state == config_entries.ConfigEntryState.LOADED, legacy.reason
    listen.assert_awaited_once()
    assert (
        legacy.options["embedded_enabled"] and legacy.options["poll_profile"] == "eco"
    )
    assert legacy.options["embedded_password"].startswith("pbkdf2_sha256$")
    assert MOCK_EMBEDDED not in repr(legacy.options)
    assert all(legacy.options[k] == v for k, v in saved.items() if k != "poll_profile")
    assert legacy.data["refresh_token"] == "fixture"
    local.assert_not_awaited()
    scan.assert_not_awaited()
    opened = await options.async_init(legacy.entry_id)
    assert _checked_fields(opts_view, opened)["mqtt_mode"]["default"] == _BUILTIN
    with patch(
        "custom_components.emblyx_native.config_flow.async_suggest_bind"
    ) as suggest:
        edit = await _submit(options, opened["flow_id"], {"edit_mqtt": True})
        suggest.assert_not_awaited()
    assert edit["step_id"] == "embedded"
    assert (
        _checked_fields(opts_view, edit)["embedded_bind"]["default"]
        == EMBEDDED["embedded_bind"]
    )
    assert _checked_fields(opts_view, edit)["embedded_password"]["default"] == ""
    denied = await _submit(options, opened["flow_id"], {"embedded_port": 1885})
    assert denied["errors"]["base"] == "embedded_password"
    _checked_fields(opts_view, denied)
    options.async_abort(opened["flow_id"])
    assert legacy.options["embedded_port"] == 1884
    listen.assert_awaited_once()
    print(
        "PASS  b3 migration, credential preservation, credential redaction and no listener before explicit confirmation"
    )
    rollback = await options.async_init(legacy.entry_id)
    external = await _submit(options, rollback["flow_id"], {"mqtt_mode": _EXTERNAL})
    assert external["step_id"] == "external"
    assert "mqtt_host" in _checked_fields(opts_view, external)
    result = await _submit(options, rollback["flow_id"], {})
    assert result["type"] == "create_entry"
    _checked_fields(opts_view, result)
    await hass.async_block_till_done()
    assert not legacy.options["embedded_enabled"]
    assert legacy.options["embedded_password"].startswith("pbkdf2_sha256$")
    disable = await options.async_init(legacy.entry_id)
    result = await _submit(options, disable["flow_id"], {"mqtt_mode": _OFF})
    assert result["type"] == "create_entry", result.get("errors")
    _checked_fields(opts_view, result)
    await hass.async_block_till_done()
    assert not legacy.options["mqtt_enabled"] and legacy.runtime_data.mqtt is None
    assert (
        legacy.options["cloud_enabled"] and legacy.options["local_password"] == MOCK_LAN
    )
    assert legacy.options["embedded_password"].startswith("pbkdf2_sha256$")
    assert await ce.async_unload(legacy.entry_id)
    print(
        "PASS  Readable connection modes, separate local and external forms, suggested address and Off"
    )

    start = await flow.async_init(DOMAIN, context={"source": "user"})
    assert "embedded" in start["menu_options"]
    setup = await _submit(flow, start["flow_id"], {"next_step_id": "embedded"})
    fields = _checked_fields(view, setup)
    assert fields["embedded_port"]["default"] == 1884
    assert fields["poll_profile"]["default"] == "eco"
    assert fields["embedded_password"]["selector"]["text"]["type"] == "password"
    serial = "F0F1F2F3F4F5"
    confirmed = await _submit(
        flow, start["flow_id"], {**EMBEDDED, "node_id": serial.lower()}
    )
    assert confirmed["step_id"] == "confirm_embedded", confirmed.get("errors")
    _checked_fields(view, confirmed)
    listen.assert_awaited_once()
    result = await _submit(flow, start["flow_id"], {"confirm_embedded": True})
    assert result["type"] == "create_entry", result.get("errors")
    _checked_fields(view, result)
    await hass.async_block_till_done()
    added = result["result"]
    assert added.unique_id == serial
    assert added.data == {"mode": "mqtt", "node_id": serial}
    assert added.options["embedded_password"].startswith("pbkdf2_sha256$")
    assert MOCK_EMBEDDED not in repr(added.options)
    assert added.state == config_entries.ConfigEntryState.LOADED, added.reason
    assert not added.runtime_data.cloud and not added.runtime_data.local
    assert listen.await_count == 2
    local.assert_not_awaited()
    scan.assert_not_awaited()
    assert await ce.async_unload(added.entry_id)
    print(
        "PASS  Embedded-only onboarding without HTTP, cloud, add-on or external MQTT discovery"
    )


async def exercise(hass):
    from custom_components.emblyx_native import api, broker, embedded

    view = ConfigManagerFlowResourceView(hass.config_entries.flow)
    opts_view = OptionManagerFlowResourceView(hass.config_entries.options)
    service = SimpleNamespace(
        service="mqtt",
        addon="core_mosquitto",
        config={
            "host": "test-mosquitto",
            "port": 1883,
            "username": "supervisor",
            "password": MOCK_SUPERVISOR,
        },
    )
    supervisor = SimpleNamespace(
        discovery=SimpleNamespace(list=AsyncMock(return_value=[service]))
    )

    async def scan(hass, settings, timeout):
        assert timeout == 5
        if settings:
            assert settings == MANUAL
        else:
            assert await broker._endpoint(hass, settings) == (
                "test-mosquitto",
                1883,
                "supervisor",
                MOCK_SUPERVISOR,
                False,
            )
        return {"A1A2A3A4A5A6": "Test device A", "B1B2B3B4B5B6": "Test device B"}

    async def read_only(role):
        return {"battery": "3.75V • 53%", "ipaddress": HOST}[role]

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(hassio, "get_supervisor_client", return_value=supervisor),
        patch.object(broker.NativeBroker, "async_start", return_value=None),
        patch.object(
            embedded.EmbeddedBroker, "async_start", return_value=None
        ) as listen,
        patch.object(
            broker.NativeBroker,
            "async_publish",
            side_effect=AssertionError("unexpected publish"),
        ),
        patch.object(broker, "async_discover", side_effect=scan) as discover,
        patch.object(api.LocalClient, "call", side_effect=read_only) as local,
        patch.object(api.RainMakerClient, "node", return_value=snapshot()),
        patch.object(
            api.RainMakerClient,
            "set_param",
            side_effect=AssertionError("unexpected write"),
        ),
    ):
        legacy = await test_profile(hass, opts_view, discover)
        await test_embedded(hass, view, opts_view, legacy, listen, discover, local)
        supervisor.discovery.list.assert_not_awaited()
        hass.config.components.add("hassio")
        await test_mqtt(hass, view, opts_view, automatic=True)
        await test_mqtt(hass, view, opts_view, automatic=False)
        assert discover.await_count == 2
        supervisor.discovery.list.assert_awaited()
        assert not hass.config_entries.async_entries("mqtt")
        hass.config.components.remove("hassio")


async def run(directory):
    (directory / "custom_components").symlink_to(
        Path(__file__).resolve().parents[1] / "custom_components"
    )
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
