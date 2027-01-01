"""Transport preferences and legacy credential handling with no network access."""

import asyncio
import importlib
import sys
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch


class FlowBase:
    def __init_subclass__(cls, **kwargs):
        pass

    def async_create_entry(self, *, title, data, options=None):
        if options is None:
            return data
        return {"title": title, "data": data, "options": options}

    def async_show_menu(self, **kwargs):
        return kwargs

    def async_abort(self, *, reason):
        return {"reason": reason}

    async def async_set_unique_id(self, serial):
        self.unique_id = serial

    def _abort_if_unique_id_configured(self):
        pass

    def async_show_form(self, **kwargs):
        return kwargs


def load_flow():
    name = "_emblyx_options_tests"
    package = ModuleType(name)
    root = Path(__file__).resolve().parents[1]
    package.__path__ = [
        str(root / "custom_components" / "emblyx_native"),
        str(root / "emblyx_native"),
    ]
    package.resolved_options = lambda entry: dict(entry.options)
    ha = ModuleType("homeassistant")
    ha.config_entries = SimpleNamespace(
        ConfigFlow=FlowBase, OptionsFlowWithReload=FlowBase
    )
    modules = {
        name: package,
        "homeassistant": ha,
        "homeassistant.const": SimpleNamespace(
            CONF_PASSWORD="password", CONF_USERNAME="username"
        ),
        "homeassistant.core": SimpleNamespace(callback=lambda f: f),
        "homeassistant.helpers": SimpleNamespace(selector=Mock()),
        "homeassistant.helpers.aiohttp_client": SimpleNamespace(
            async_get_clientsession=Mock(side_effect=AssertionError("unexpected HTTP"))
        ),
        # Capture the actual fields and defaults. Individual step tests provide
        # validated data as HA would pass it to the options handler.
        "voluptuous": SimpleNamespace(
            Schema=lambda fields: fields,
            Optional=lambda key, default: (key, default),
            Required=lambda key, default=None: (key, default),
            In=lambda values: values,
            All=Mock(),
            Coerce=Mock(),
            Range=Mock(),
        ),
    }
    with patch.dict(sys.modules, modules):
        return importlib.import_module(f"{name}.config_flow")


flow = load_flow()
NODE = "ABCD12345678"
HOST = "192.168.10.20"


def visible(**values):
    """Submit the field names actually emitted by Home Assistant."""
    return {flow.FIELDS[key]: value for key, value in values.items()}


class BrokerError(Exception):
    def __init__(self, code):
        self.code = code


MANUAL = {
    "mqtt_host": "broker.local",
    "mqtt_port": 8883,
    "mqtt_tls": True,
    "mqtt_username": "local-user",
    "mqtt_password": "private-mqtt",
}
EMBEDDED = {
    "embedded_bind": "192.168.10.90",
    "embedded_port": 1884,
    "embedded_username": "emblyx",
    "embedded_password": "Embedded-test-password",
    "embedded_device_ip": HOST,
}
CONFIRM = visible(confirm_embedded=True)


class TransportOptionsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.suggest_bind = self.enterContext(
            patch.object(flow, "async_suggest_bind", AsyncMock(return_value=""))
        )
        self.discover = AsyncMock(return_value={NODE: "Test Emblyx"})
        self.enterContext(
            patch.dict(
                sys.modules,
                {
                    "_emblyx_options_tests.broker": SimpleNamespace(
                        async_discover=self.discover,
                        BrokerError=BrokerError,
                        valid_host=lambda host: host in {"broker.local", "other.local"},
                    )
                },
            )
        )
        self.entry = SimpleNamespace(
            data={"mode": "cloud", "node_id": NODE, "refresh_token": "saved"},
            unique_id=NODE,
            entry_id="test-entry",
            options={
                "local_host": HOST,
                "poll_interval": 15,
                "local_username": "test",
                "local_password": "saved-password",
                "local_https": True,
            },
        )
        self.form = flow.EmblyxOptions()
        self.form.config_entry = self.entry
        self.form.hass = SimpleNamespace(
            async_add_executor_job=asyncio.to_thread,
            config_entries=SimpleNamespace(async_entries=lambda _: [self.entry]),
        )
        self.data = {
            "local_host": HOST,
            "local_username": "test",
            "local_password": "",
            "local_https": True,
            "poll_profile": "eco",
        }
        self.validate = self.enterContext(
            patch.object(flow, "validate_lan", AsyncMock())
        )
        self.enterContext(
            patch.object(flow, "RainMakerClient", side_effect=AssertionError("cloud"))
        )

    def make_local(self):
        self.entry.data = {"mode": "local"}
        self.entry.unique_id = f"lan:{HOST}"
        self.data.pop("local_host")
        self.entry.options["poll_interval"] = 120

    async def test_legacy_cloud_entry_binds_without_exposing_id_or_password(self):
        first = await self.form.async_step_init()
        self.assertEqual(first["step_id"], "connection")
        defaults = visible(
            mqtt_mode=flow._EXTERNAL,
            poll_profile="eco",
            cloud_enabled=True,
            pause_cloud_on_mqtt=False,
            edit_mqtt=False,
            edit_local=False,
        )
        self.assertEqual(dict(first["data_schema"].keys()), defaults)
        self.assertNotIn("saved-password", repr(first))
        self.assertNotIn(NODE, repr(first))
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), NODE)
        saved = await self.form.async_step_connection(defaults)
        self.assertTrue(saved["mqtt_enabled"])
        self.assertTrue(saved["cloud_enabled"])
        self.assertEqual(saved["local_password"], "saved-password")
        self.assertFalse(set(saved) & set(flow.FIELDS.values()))
        self.validate.assert_not_awaited()

    async def test_local_then_external_only_show_relevant_settings_and_retain_draft(
        self,
    ):
        self.entry.options.update(MANUAL)
        start = await self.form.async_step_connection(
            visible(edit_mqtt=True, edit_local=True, poll_profile="balanced")
        )
        self.assertEqual(start["step_id"], "local")
        local = dict(start["data_schema"].keys())
        self.assertEqual(local[flow.FIELDS["local_host"]], HOST)
        self.assertEqual(local[flow.FIELDS["local_password"]], "")
        self.assertNotIn(flow.FIELDS["mqtt_host"], local)
        self.assertNotIn("saved-password", repr(start))
        bad = await self.form.async_step_local(
            {**local, **visible(local_host="192.168.10.21")}
        )
        self.assertEqual(bad["step_id"], "local")
        self.assertEqual(bad["errors"]["base"], "incomplete_credentials")
        broker = await self.form.async_step_local(local)
        self.assertEqual(broker["step_id"], "external")
        external = dict(broker["data_schema"].keys())
        self.assertEqual(external[flow.FIELDS["mqtt_host"]], MANUAL["mqtt_host"])
        self.assertEqual(external[flow.FIELDS["mqtt_password"]], "")
        self.assertNotIn(flow.FIELDS["local_password"], external)
        self.assertNotIn(flow.FIELDS["embedded_bind"], external)
        self.assertNotIn("private-mqtt", repr(broker))
        bad = await self.form.async_step_external(
            {**external, **visible(mqtt_host="other.local")}
        )
        self.assertEqual(bad["step_id"], "external")
        self.assertEqual(bad["errors"]["base"], "broker_credentials")
        saved = await self.form.async_step_external(external)
        self.assertEqual(saved["poll_profile"], "balanced")
        self.assertEqual(saved["local_password"], "saved-password")
        self.assertEqual(saved["mqtt_password"], MANUAL["mqtt_password"])
        self.assertFalse(set(saved) & set(flow.FIELDS.values()))
        self.validate.assert_not_awaited()
        self.discover.assert_not_awaited()

    async def test_off_hides_broker_edit_and_rejects_unknown_mode(self):
        self.entry.options.update(MANUAL)
        self.entry.options = await self.form.async_step_connection(
            visible(mqtt_mode=flow._OFF)
        )
        self.assertFalse(self.entry.options["mqtt_enabled"])
        self.assertEqual(self.entry.options["mqtt_password"], MANUAL["mqtt_password"])
        first = await self.form.async_step_init()
        self.assertIn((flow.FIELDS["mqtt_mode"], flow._OFF), first["data_schema"])
        self.assertNotIn(flow.FIELDS["edit_mqtt"], dict(first["data_schema"].keys()))
        bad = await self.form.async_step_connection(visible(mqtt_mode="invalid"))
        self.assertEqual(bad["errors"]["base"], "invalid_mqtt_mode")
        external = await self.form.async_step_connection(
            visible(mqtt_mode=flow._EXTERNAL)
        )
        self.assertEqual(external["step_id"], "external")
        self.discover.assert_not_awaited()

    async def test_fully_local_preserves_cloud_token_and_settings(self):
        self.data.update(cloud_enabled=False, mqtt_enabled=True)
        self.entry.options = await self.form._apply(self.data)
        self.assertFalse(self.entry.options["cloud_enabled"])
        self.assertEqual(self.entry.data["refresh_token"], "saved")
        self.assertEqual(self.entry.options["poll_interval"], 15)
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), NODE)
        schema = (await self.form.async_step_init())["data_schema"]
        self.assertIn((flow.FIELDS["cloud_enabled"], False), schema)
        self.data.update(cloud_enabled=True, mqtt_enabled=False)
        restored = await self.form._apply(self.data)
        self.assertTrue(restored["cloud_enabled"])
        self.assertFalse(restored["mqtt_enabled"])
        self.validate.assert_not_awaited()

    async def test_cloud_can_go_mqtt_only_after_verifying_matching_serial(self):
        self.entry.options = {}
        settings = {"cloud_enabled": False, "mqtt_enabled": True}
        self.discover.return_value = {"000000000001": "Wrong intercom"}
        rejected = await self.form._apply(settings)
        self.assertEqual(rejected["errors"]["base"], "mqtt_serial_mismatch")
        self.discover.return_value = {NODE: "Test Emblyx"}
        saved = await self.form._apply(settings)
        self.assertFalse(saved["cloud_enabled"])
        self.assertTrue(saved["mqtt_enabled"])
        self.assertFalse(saved["local_host"])
        self.assertEqual(self.entry.data["refresh_token"], "saved")
        self.validate.assert_not_awaited()

    async def test_cloud_identity_cannot_be_replaced(self):
        self.data["mqtt_serial"] = "1234567890AB"
        result = await self.form._apply(self.data)
        self.assertEqual(result["errors"]["base"], "mqtt_serial_mismatch")
        self.entry.options["mqtt_serial"] = "1234567890AB"
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), "")
        self.entry.options.clear()
        self.entry.unique_id = "1234567890AB"
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), "")
        self.entry.unique_id = None
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), NODE)
        self.entry.data["node_id"] = "invalid"
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), "")

    async def test_lan_only_normalizes_serial_keeps_fixed_host_and_allows_clear(self):
        self.make_local()
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), "")
        schema = (await self.form.async_step_init())["data_schema"]
        self.assertIn((flow.FIELDS["mqtt_serial"], ""), schema)
        self.assertNotIn(flow.FIELDS["cloud_enabled"], dict(schema.keys()))
        self.data.update(mqtt_serial=" abcd12345678 ", local_host="192.168.10.21")
        self.entry.options = await self.form._apply(self.data)
        self.assertEqual(self.entry.options["local_host"], HOST)
        self.assertEqual(self.entry.options["mqtt_serial"], NODE)
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), NODE)
        self.data.update(mqtt_serial="", mqtt_enabled=False)
        self.entry.options = await self.form._apply(self.data)
        self.assertFalse(self.entry.options["mqtt_enabled"])
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), "")
        self.validate.assert_not_awaited()

    async def test_invalid_topic_or_serial_is_rejected(self):
        self.make_local()
        for value in ("#", "a/b", "0" * 11, "abcde123456g", "A" * 13, "+", 42):
            with self.subTest(value=value):
                result = await self.form._apply(dict(self.data, mqtt_serial=value))
                self.assertEqual(result["errors"]["base"], "invalid_mqtt_serial")
        self.validate.assert_not_awaited()

    async def test_mqtt_change_does_not_copy_password_to_new_host(self):
        self.data.update(mqtt_enabled=True, local_host="192.168.10.21")
        result = await self.form._apply(self.data)
        self.assertEqual(result["errors"]["base"], "incomplete_credentials")
        self.validate.assert_not_awaited()

    def onboarding(self):
        setup = flow.EmblyxFlow()
        setup.hass = SimpleNamespace(
            async_add_executor_job=asyncio.to_thread,
            config_entries=SimpleNamespace(async_entries=lambda _: []),
        )
        return setup

    async def test_embedded_onboarding_verifies_before_creation(self):
        setup = self.onboarding()
        self.assertIn("embedded", (await setup.async_step_user())["menu_options"])
        schema = (await setup.async_step_embedded())["data_schema"]
        self.assertIn((flow.FIELDS["embedded_port"], 1884), schema)
        self.assertIn((flow.FIELDS["embedded_password"], ""), schema)
        self.assertIn((flow.FIELDS["poll_profile"], "eco"), schema)
        ready = await setup.async_step_embedded(
            visible(**EMBEDDED, node_id=NODE.lower())
        )
        self.assertEqual(ready["step_id"], "confirm_embedded")
        self.assertEqual(ready["description_placeholders"]["serial_suffix"], NODE[-6:])
        self.assertNotIn(EMBEDDED["embedded_password"], repr(ready))
        self.assertNotIn("pbkdf2", repr(ready))
        self.assertFalse(hasattr(setup, "unique_id"))
        cancelled = await setup.async_step_confirm_embedded(
            visible(confirm_embedded=False)
        )
        self.assertEqual(cancelled["errors"]["base"], "embedded_confirm")
        self.assertFalse(hasattr(setup, "unique_id"))
        entry = await setup.async_step_confirm_embedded(CONFIRM)
        self.assertEqual(setup.unique_id, NODE)
        self.assertEqual(entry["data"]["mode"], "mqtt")
        self.assertTrue(entry["options"]["mqtt_enabled"])
        self.assertTrue(entry["options"]["embedded_enabled"])
        self.assertNotIn("embedded_password", entry["options"])
        self.assertNotIn(EMBEDDED["embedded_password"], repr(entry))
        self.assertTrue(entry["data"]["embedded_password"].startswith("pbkdf2_sha256$"))
        self.assertIsNone(setup._embedded_pending)
        self.discover.assert_not_awaited()
        self.validate.assert_not_awaited()

    async def test_embedded_input_errors_and_duplicate_pairing(self):
        setup = self.onboarding()
        for key, value, error in (
            ("embedded_bind", "0.0.0.0", "embedded_address"),
            ("embedded_bind", "127.0.0.1", "embedded_address"),
            ("embedded_username", "bad/user", "embedded_username"),
            ("embedded_port", 22, "embedded_port"),
            ("embedded_password", "short", "embedded_password"),
            ("embedded_device_ip", "0.0.0.0", "embedded_device_ip"),
            ("node_id", "", "invalid_mqtt_serial"),
            ("node_id", "#", "invalid_mqtt_serial"),
        ):
            result = await setup.async_step_embedded(
                {**EMBEDDED, "node_id": NODE, key: value}
            )
            self.assertEqual(result["errors"]["base"], error)
            self.assertNotIn(EMBEDDED["embedded_password"], repr(result))
            self.assertIn((flow.FIELDS["embedded_password"], ""), result["data_schema"])
        self.assertIsNone(setup._embedded_pending)
        setup.hass = self.form.hass
        duplicate = await setup.async_step_embedded({**EMBEDDED, "node_id": NODE})
        self.assertEqual(duplicate["reason"], "already_configured")
        self.discover.assert_not_awaited()

    async def _enable_embedded(self):
        self.entry.options.update(MANUAL)
        start = await self.form.async_step_connection(
            visible(mqtt_mode=flow._BUILTIN, mqtt_password="inadvertent-autofill")
        )
        self.assertEqual(start["step_id"], "embedded")
        self.assertNotIn(MANUAL["mqtt_password"], repr(start))
        self.assertNotIn("saved-password", repr(start))
        pending = await self.form.async_step_embedded(visible(**EMBEDDED))
        self.assertEqual(pending["step_id"], "confirm_embedded")
        self.assertNotIn(EMBEDDED["embedded_password"], repr(pending))
        self.assertNotIn("embedded_enabled", self.entry.options)
        self.entry.options = await self.form.async_step_confirm_embedded(CONFIRM)
        self.assertTrue(self.entry.options["embedded_enabled"])
        self.assertTrue(
            self.entry.options["embedded_password"].startswith("pbkdf2_sha256$")
        )

    async def test_b3_to_embedded_preserves_other_routes_without_network(self):
        await self._enable_embedded()
        for key, val in MANUAL.items():
            self.assertEqual(self.entry.options[key], val)
        self.assertEqual(self.entry.options["local_password"], "saved-password")
        self.assertEqual(self.entry.data["refresh_token"], "saved")
        updated = await self.form.async_step_connection(
            visible(poll_profile="balanced")
        )
        self.assertEqual(updated["poll_profile"], "balanced")
        self.assertEqual(
            updated["embedded_password"], self.entry.options["embedded_password"]
        )
        self.entry.options = await self.form._apply({"embedded_enabled": False})
        self.assertFalse(self.entry.options["embedded_enabled"])
        self.assertTrue(self.entry.options["embedded_password"])
        self.assertEqual(self.entry.options["mqtt_password"], MANUAL["mqtt_password"])
        await self.form.async_step_connection(visible(mqtt_mode=flow._BUILTIN))
        self.assertEqual(
            (
                await self.form.async_step_embedded(
                    {**EMBEDDED, "embedded_password": ""}
                )
            )["step_id"],
            "confirm_embedded",
        )
        self.discover.assert_not_awaited()
        self.validate.assert_not_awaited()

    async def test_edited_endpoint_cannot_inherit_password(self):
        await self._enable_embedded()
        answer = await self.form.async_step_connection(visible(edit_mqtt=True))
        self.assertIn((flow.FIELDS["embedded_password"], ""), answer["data_schema"])
        self.assertNotIn("pbkdf2", repr(answer))
        for key, value in (
            ("embedded_username", "other"),
            ("embedded_port", 8883),
            ("embedded_bind", "192.168.10.91"),
        ):
            answer = await self.form.async_step_embedded(
                {**EMBEDDED, key: value, "embedded_password": ""}
            )
            self.assertEqual(answer["errors"]["base"], "embedded_password")
        other = SimpleNamespace(entry_id="other", options=self.entry.options, data={})
        self.form.hass.config_entries.async_entries = lambda _: [other, self.entry]
        same = await self.form.async_step_embedded(
            {**EMBEDDED, "embedded_password": ""}
        )
        self.assertEqual(same["errors"]["base"], "embedded_conflict")
        self.discover.assert_not_awaited()
        self.validate.assert_not_awaited()

    async def test_embedded_lan_serial_change_needs_fresh_verifier(self):
        self.make_local()
        rejected = await self.form.async_step_connection(
            visible(mqtt_mode=flow._BUILTIN)
        )
        self.assertEqual(rejected["errors"]["base"], "invalid_mqtt_serial")
        self.entry.options["mqtt_serial"] = NODE
        await self._enable_embedded()
        await self.form.async_step_connection(visible(mqtt_serial="ABCDEF000000"))
        rejected = await self.form.async_step_embedded(
            {**EMBEDDED, "embedded_password": ""}
        )
        self.assertEqual(rejected["errors"]["base"], "embedded_password")
        self.discover.assert_not_awaited()

    async def test_embedded_blocks_scan_or_disabled_mqtt(self):
        for key, value, error in (
            ("discover_mqtt", True, "embedded_scan"),
            ("mqtt_enabled", False, "embedded_needs_mqtt"),
        ):
            result = await self.form._apply({"embedded_enabled": True, key: value})
            self.assertEqual(result["errors"]["base"], error)
        self.discover.assert_not_awaited()

    async def test_embedded_only_rollback_verifies_old_broker_first(self):
        self.entry.options = {}
        self.entry.data = {"mode": "mqtt", "node_id": NODE}
        await self._enable_embedded()
        self.discover.assert_not_awaited()
        self.discover.return_value = {"000000000001": "Wrong"}
        wrong = await self.form._apply({"embedded_enabled": False})
        self.assertEqual(wrong["errors"]["base"], "mqtt_serial_mismatch")
        self.assertTrue(self.entry.options["embedded_enabled"])
        self.discover.assert_awaited_once_with(self.form.hass, MANUAL, timeout=5)
        self.discover.return_value = {NODE: "Correct"}
        verified = await self.form._apply({"embedded_enabled": False})
        self.assertFalse(verified["embedded_enabled"])
        self.assertEqual(verified["mqtt_password"], MANUAL["mqtt_password"])
        self.validate.assert_not_awaited()

    async def test_automatic_onboarding_needs_deliberate_choice(self):
        setup = self.onboarding()
        menu = await setup.async_step_user()
        self.assertIn("mqtt", menu["menu_options"])
        schema = (await setup.async_step_mqtt())["data_schema"]
        self.assertIn((flow.FIELDS["poll_profile"], "eco"), schema)
        self.assertIn((flow.FIELDS["mqtt_password"], ""), schema)
        self.discover.return_value = {
            NODE: "Kitchen",
            "123456789012": "Hall",
            "#": "Malformed",
            "a/b": "Bad",
        }
        devices = await setup.async_step_mqtt({})
        self.discover.assert_awaited_once_with(setup.hass, {}, timeout=5)
        self.assertEqual(devices["step_id"], "mqtt_device")
        self.assertEqual(
            set(devices["data_schema"][(flow.FIELDS["node_id"], None)]),
            {NODE, "123456789012"},
        )
        self.assertFalse(hasattr(setup, "unique_id"))
        new = await setup.async_step_mqtt_device(visible(node_id="123456789012"))
        self.assertEqual(setup.unique_id, "123456789012")
        self.assertEqual(new["data"], {"mode": "mqtt", "node_id": "123456789012"})
        self.assertEqual(new["options"], {"poll_profile": "eco", "mqtt_enabled": True})
        self.assertEqual(new["title"], "Hall")

    async def test_manual_broker_never_echoes_password_in_form_or_creation_options(
        self,
    ):
        setup = self.onboarding()
        result = await setup.async_step_mqtt(
            visible(**MANUAL, poll_profile="performance")
        )
        self.discover.assert_awaited_once_with(setup.hass, MANUAL, timeout=5)
        self.assertNotIn("private-mqtt", repr(result))
        new = await setup.async_step_mqtt_device(visible(node_id=NODE))
        self.assertNotIn("private-mqtt", repr(new["options"]))
        self.assertEqual(new["data"]["mqtt_password"], "private-mqtt")
        self.assertEqual(new["options"]["poll_profile"], "performance")
        self.assertEqual(new["options"]["mqtt_host"], "broker.local")
        self.assertEqual(setup._mqtt_options, {})

    async def test_onboarding_duplicate_cloud_or_lan_identity(self):
        for mode in ("cloud", "local"):
            if mode == "local":
                self.make_local()
                self.entry.options["mqtt_serial"] = NODE.lower()
            setup = flow.EmblyxFlow()
            setup.hass = self.form.hass
            await setup.async_step_mqtt({})
            result = await setup.async_step_mqtt_device(visible(node_id=NODE))
            self.assertEqual(result["reason"], "already_configured")

    async def test_onboarding_no_device_and_safe_errors(self):
        setup = self.onboarding()
        self.discover.return_value = {}
        result = await setup.async_step_mqtt(MANUAL)
        self.assertEqual(result["errors"]["base"], "no_mqtt_devices")
        self.assertNotIn("private-mqtt", repr(result))
        for code in (
            "broker_unavailable",
            "authentication_failed",
            "tls_error",
            "subscription_error",
            "disconnected",
            "private-mqtt",
        ):
            self.discover.side_effect = BrokerError(code)
            result = await setup.async_step_mqtt(MANUAL)
            self.assertEqual(
                result["errors"]["base"],
                code if code != "private-mqtt" else "broker_unavailable",
            )
            self.assertNotIn("private-mqtt", repr(result))
            self.assertIn((flow.FIELDS["mqtt_password"], ""), result["data_schema"])

    async def test_manual_broker_identity_cannot_inherit_password(self):
        self.entry.options.update(MANUAL)
        data = {**self.data, **MANUAL, "mqtt_password": ""}
        for change in (
            {"mqtt_host": "other.local"},
            {"mqtt_port": 1883},
            {"mqtt_username": "other"},
            {"mqtt_tls": False},
            {"mqtt_username": ""},
            {"mqtt_host": ""},
        ):
            result = await self.form._apply({**data, **change})
            self.assertEqual(result["errors"]["base"], "broker_credentials")
            self.assertNotIn("private-mqtt", repr(result))
        self.discover.assert_not_awaited()
        same = await self.form._apply(data)
        self.assertEqual(same["mqtt_password"], MANUAL["mqtt_password"])
        self.assertEqual(same["local_password"], "saved-password")
        self.discover.assert_not_awaited()
        updated = await self.form._apply(
            {**data, "mqtt_host": "other.local", "mqtt_password": "changed"}
        )
        self.assertEqual(updated["mqtt_password"], "changed")
        self.discover.assert_awaited_once_with(
            self.form.hass,
            {**MANUAL, "mqtt_host": "other.local", "mqtt_password": "changed"},
            timeout=5,
        )

    async def test_clear_manual_broker_while_offline(self):
        self.entry.options.update(MANUAL)
        result = await self.form._apply(
            {**self.data, **MANUAL, "mqtt_password": "", "clear_mqtt_broker": True}
        )
        self.assertFalse(set(MANUAL) & set(result))
        self.assertEqual(result["local_password"], "saved-password")
        self.discover.assert_not_awaited()

    async def test_no_route_cannot_be_saved(self):
        for mode in ("mqtt", "cloud"):
            self.entry.options = {}
            self.entry.data["mode"] = mode
            result = await self.form._apply(
                {"mqtt_enabled": False, "cloud_enabled": False}
            )
            self.assertEqual(result["errors"]["base"], "no_transport")
            self.discover.assert_not_awaited()

    async def test_mqtt_only_options_never_offer_cloud_or_new_identity(self):
        self.entry.options = MANUAL.copy()
        self.entry.data = {"mode": "mqtt", "node_id": NODE}
        schema = (await self.form.async_step_init())["data_schema"]
        self.assertNotIn(flow.FIELDS["cloud_enabled"], dict(schema.keys()))
        self.assertNotIn(flow.FIELDS["mqtt_serial"], dict(schema.keys()))
        self.assertNotIn(flow.FIELDS["mqtt_password"], dict(schema.keys()))
        external = await self.form.async_step_connection(visible(edit_mqtt=True))
        self.assertEqual(external["step_id"], "external")
        schema = external["data_schema"]
        self.assertIn((flow.FIELDS["clear_mqtt_broker"], False), schema)
        self.assertIn((flow.FIELDS["mqtt_password"], ""), schema)
        self.assertNotIn("private-mqtt", repr(schema))
        saved = await self.form.async_step_connection(visible(poll_profile="balanced"))
        self.assertEqual(saved["poll_profile"], "balanced")
        self.assertEqual(saved["mqtt_password"], "private-mqtt")
        self.assertFalse(saved["local_host"])
        self.assertNotIn("cloud_enabled", saved)
        self.assertEqual(flow.mqtt_serial_for_entry(self.entry), NODE)
        self.discover.assert_not_awaited()

    async def test_cloud_pairing_readonly_rescan(self):
        self.discover.return_value = {NODE: "My intercom"}
        result = await self.form._apply({**self.data, "discover_mqtt": True})
        self.assertEqual(result["poll_profile"], "eco")
        self.assertNotIn("discover_mqtt", result)
        self.discover.assert_awaited_once()
        self.discover.return_value = {"002233445566": "Another intercom"}
        err = await self.form._apply({**self.data, "discover_mqtt": True})
        self.assertEqual(err["errors"]["base"], "mqtt_serial_mismatch")
        self.validate.assert_not_awaited()

    async def test_discovery_for_lan_only_entry_keeps_password_private(self):
        self.make_local()
        result = await self.form._apply({**self.data, **MANUAL, "discover_mqtt": True})
        self.assertEqual(result["step_id"], "mqtt_device")
        self.discover.assert_awaited_once_with(self.form.hass, MANUAL, timeout=5)
        self.assertNotIn("saved-password", repr(result))
        saved = await self.form.async_step_mqtt_device(visible(node_id=NODE))
        self.assertEqual(saved["mqtt_serial"], NODE)
        self.assertEqual(saved["local_password"], "saved-password")
        self.assertEqual(saved["mqtt_password"], "private-mqtt")
        self.validate.assert_not_awaited()

    async def test_serial_already_assigned_to_another_entry(self):
        self.make_local()
        other = SimpleNamespace(
            entry_id="other",
            data={"mode": "mqtt", "node_id": NODE},
            options={},
            unique_id=NODE,
        )
        self.form.hass.config_entries.async_entries = lambda _: [other, self.entry]
        result = await self.form._apply({**self.data, "mqtt_serial": NODE})
        self.assertEqual(result["errors"]["base"], "duplicate_mqtt_serial")

    async def test_anonymous_manual_broker_profile_edit_needs_no_scan(self):
        self.entry.options = {"mqtt_host": "broker.local", "mqtt_enabled": True}
        self.entry.data = {"mode": "mqtt", "node_id": NODE}
        updated = await self.form.async_step_connection(
            visible(poll_profile="balanced")
        )
        self.assertEqual(updated["poll_profile"], "balanced")
        self.assertEqual(updated["mqtt_host"], "broker.local")
        self.assertFalse(updated.get("mqtt_password"))
        self.discover.assert_not_awaited()

    async def test_ignored_ha_entry_does_not_prevent_onboarding(self):
        setup = self.onboarding()
        ignored = SimpleNamespace(entry_id="ignored", data={}, options={})
        setup.hass.config_entries.async_entries = lambda _: [ignored]
        await setup.async_step_mqtt({})
        created = await setup.async_step_mqtt_device(visible(node_id=NODE))
        self.assertEqual(created["data"]["node_id"], NODE)

    async def test_invalid_profiles_broker_hosts_ports_and_credentials_do_not_connect(
        self,
    ):
        setup = self.onboarding()
        for bad in (
            {"poll_profile": "faster"},
            {"mqtt_host": "https://bad"},
            {"mqtt_password": "private-mqtt"},
            {"mqtt_port": 70000},
            {"mqtt_port": 0},
            {"mqtt_username": "x"},
            {"mqtt_tls": True},
            {**MANUAL, "mqtt_username": ""},
        ):
            result = await setup.async_step_mqtt(bad)
            self.assertIn(
                result["errors"]["base"],
                ("invalid_profile", "invalid_broker", "broker_credentials"),
            )
            self.assertNotIn("private-mqtt", repr(result))
        self.discover.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
