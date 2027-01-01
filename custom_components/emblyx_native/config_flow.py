"""Set up a paired Emblyx intercom over MQTT, RainMaker or the LAN API."""

from __future__ import annotations

import re

import voluptuous as vol
from homeassistant import config_entries
from homeassistant.const import CONF_PASSWORD, CONF_USERNAME
from homeassistant.core import callback
from homeassistant.helpers import selector
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from . import resolved_options
from .api import ApiError, AuthError, LocalClient, RainMakerClient, local_host
from .const import (
    CONF_ALLOW_INSECURE,
    CONF_CLEAR_LOCAL_PASSWORD,
    CONF_CLOUD_ENABLED,
    CONF_EMBEDDED_BIND,
    CONF_EMBEDDED_DEVICE_IP,
    CONF_EMBEDDED_ENABLED,
    CONF_EMBEDDED_PASSWORD,
    CONF_EMBEDDED_PORT,
    CONF_EMBEDDED_USER,
    CONF_INTERVAL,
    CONF_LOCAL_HOST,
    CONF_LOCAL_HTTPS,
    CONF_LOCAL_PASSWORD,
    CONF_LOCAL_USER,
    CONF_MODE,
    CONF_MQTT_ENABLED,
    CONF_MQTT_HOST,
    CONF_MQTT_PASSWORD,
    CONF_MQTT_PORT,
    CONF_MQTT_SERIAL,
    CONF_MQTT_TLS,
    CONF_MQTT_USER,
    CONF_NODE,
    CONF_PAUSE_CLOUD,
    CONF_PROFILE,
    CONF_REFRESH,
    DEFAULT_EMBEDDED_PORT,
    DEFAULT_PROFILE,
    DOMAIN,
    MODE_CLOUD,
    MODE_LOCAL,
    MODE_MQTT,
    PROFILES,
)
from .embedded_settings import validate_embedded
from .lan_defaults import async_suggest_bind
from .model import battery, is_emblyx, node_id, node_name
from .ui_fields import FIELDS, form_values

_CLEAR_BROKER = "clear_mqtt_broker"
_DISCOVER = "discover_mqtt"
_EDIT_EMBEDDED = "edit_embedded"
_CONFIRM_EMBEDDED = "confirm_embedded"
_EMBEDDED_FIELDS = (
    CONF_EMBEDDED_BIND,
    CONF_EMBEDDED_PORT,
    CONF_EMBEDDED_USER,
    CONF_EMBEDDED_PASSWORD,
    CONF_EMBEDDED_DEVICE_IP,
)
_EMBEDDED_ERRORS = {
    "embedded_address",
    "embedded_port",
    "embedded_username",
    "embedded_password",
    "embedded_device_ip",
}
_BROKER_FIELDS = (
    CONF_MQTT_HOST,
    CONF_MQTT_PORT,
    CONF_MQTT_TLS,
    CONF_MQTT_USER,
    CONF_MQTT_PASSWORD,
)
_BROKER_ERRORS = {
    "broker_unavailable",
    "authentication_failed",
    "tls_error",
    "subscription_error",
    "disconnected",
}


_BUILTIN = "built-in"
_EXTERNAL = "external"
_OFF = "off"


def _required(key, **kwargs):
    return vol.Required(FIELDS[key], **kwargs)


def _optional(key, **kwargs):
    return vol.Optional(FIELDS[key], **kwargs)


def _username():
    return selector.TextSelector(selector.TextSelectorConfig(autocomplete="off"))


def _current_mode(settings):
    if not settings.get(CONF_MQTT_ENABLED, True):
        return _OFF
    return _BUILTIN if settings.get(CONF_EMBEDDED_ENABLED) else _EXTERNAL


def secret(*, new=False):
    return selector.TextSelector(
        selector.TextSelectorConfig(
            type=selector.TextSelectorType.PASSWORD,
            autocomplete="new-password" if new else "current-password",
        )
    )


def _broker_schema(settings=None, *, options=False):
    """Blank host selects the Supervisor service. Never prefill a secret."""
    settings = settings or {}
    fields = {
        _optional(CONF_MQTT_HOST, default=settings.get(CONF_MQTT_HOST, "")): str,
        _optional(CONF_MQTT_PORT, default=settings.get(CONF_MQTT_PORT, 1883)): vol.All(
            vol.Coerce(int), vol.Range(min=1, max=65535)
        ),
        _optional(CONF_MQTT_TLS, default=settings.get(CONF_MQTT_TLS) is True): bool,
        _optional(
            CONF_MQTT_USER, default=settings.get(CONF_MQTT_USER, "")
        ): _username(),
        _optional(CONF_MQTT_PASSWORD, default=""): secret(new=True),
    }
    if options and settings.get(CONF_MQTT_HOST):
        fields[_optional(_CLEAR_BROKER, default=False)] = bool
    if options:
        fields[_optional(_DISCOVER, default=False)] = bool
    return fields


def _profile_schema(settings):
    return {
        _required(
            CONF_PROFILE, default=settings.get(CONF_PROFILE, DEFAULT_PROFILE)
        ): selector.SelectSelector(
            selector.SelectSelectorConfig(
                options=list(PROFILES),
                mode=selector.SelectSelectorMode.DROPDOWN,
                translation_key="poll_profile",
            )
        )
    }


def _embedded_form(flow, settings, *, initial=False, saved=False, error=None):
    """Keep the saved verifier and the typed password out of all form defaults."""
    fields = {}
    if initial:
        fields[_required(CONF_NODE, default=settings.get(CONF_NODE, ""))] = str
        fields.update(_profile_schema(settings))
    password_field = _optional if saved else _required
    fields.update(
        {
            _required(
                CONF_EMBEDDED_BIND, default=settings.get(CONF_EMBEDDED_BIND, "")
            ): str,
            _required(
                CONF_EMBEDDED_PORT,
                default=settings.get(CONF_EMBEDDED_PORT, DEFAULT_EMBEDDED_PORT),
            ): vol.Coerce(int),
            _required(
                CONF_EMBEDDED_USER, default=settings.get(CONF_EMBEDDED_USER, "emblyx")
            ): _username(),
            password_field(CONF_EMBEDDED_PASSWORD, default=""): secret(new=True),
            _optional(
                CONF_EMBEDDED_DEVICE_IP,
                default=settings.get(CONF_EMBEDDED_DEVICE_IP, ""),
            ): str,
        }
    )
    return flow.async_show_form(
        step_id="embedded",
        last_step=False,
        data_schema=vol.Schema(fields),
        errors={"base": error} if error else {},
    )


def _embedded_confirmation(flow, options, serial, *, error=False):
    """No listener exists for the new settings before this explicit confirmation."""
    return flow.async_show_form(
        step_id="confirm_embedded",
        last_step=True,
        data_schema=vol.Schema({_required(_CONFIRM_EMBEDDED, default=False): bool}),
        description_placeholders={
            "host": options[CONF_EMBEDDED_BIND],
            "port": str(options[CONF_EMBEDDED_PORT]),
            "username": options[CONF_EMBEDDED_USER],
            "serial_suffix": serial[-6:],
        },
        errors={"base": "embedded_confirm"} if error else {},
    )


def _endpoint_taken(hass, options, exclude=None):
    return any(
        item.entry_id != exclude
        and item.options.get(CONF_EMBEDDED_ENABLED) is True
        and item.options.get(CONF_MQTT_ENABLED, True)
        and item.options.get(CONF_EMBEDDED_BIND) == options[CONF_EMBEDDED_BIND]
        and item.options.get(CONF_EMBEDDED_PORT) == options[CONF_EMBEDDED_PORT]
        for item in hass.config_entries.async_entries(DOMAIN)
    )


async def _embedded_options(hass, data, previous, exclude=None):
    """Run password derivation in the executor and return only the verifier."""
    fields = {k: data[k] for k in _EMBEDDED_FIELDS if k in data}
    old = {k: previous[k] for k in _EMBEDDED_FIELDS if k in previous}
    try:
        verified = await hass.async_add_executor_job(validate_embedded, fields, old)
    except ValueError as err:
        key = str(err)
        raise LanInputError(
            key if key in _EMBEDDED_ERRORS else "embedded_settings"
        ) from None
    if _endpoint_taken(hass, verified, exclude):
        raise LanInputError("embedded_conflict")
    return {**verified, CONF_EMBEDDED_ENABLED: True}


def lan_schema(settings=None, *, required=False, fixed_host=False):
    """Offer LAN policy controls without disclosing a saved password."""
    options = settings is not None
    settings = settings or {}
    fields = {}
    if not fixed_host:
        host_key = _required if required else _optional
        default_host = settings.get(CONF_LOCAL_HOST, "")
        fields[host_key(CONF_LOCAL_HOST, default=default_host)] = str
    fields.update(
        {
            _optional(
                CONF_LOCAL_HTTPS, default=settings.get(CONF_LOCAL_HTTPS) is True
            ): bool,
            _optional(CONF_LOCAL_USER, default=settings.get(CONF_LOCAL_USER, "")): str,
            _optional(CONF_LOCAL_PASSWORD, default=""): secret(new=True),
        }
    )
    if options and (settings.get(CONF_LOCAL_USER) or settings.get(CONF_LOCAL_PASSWORD)):
        fields[_optional(CONF_CLEAR_LOCAL_PASSWORD, default=False)] = bool
    fields[
        _optional(
            CONF_ALLOW_INSECURE, default=settings.get(CONF_ALLOW_INSECURE) is True
        )
    ] = bool
    return fields


class LanInputError(ValueError):
    """A fixed translation key safe to return to the user."""


def _serial(value):
    """Canonicalize one 12-hex Emblyx ID, never an arbitrary MQTT topic."""
    if not isinstance(value, str):
        raise LanInputError("invalid_mqtt_serial")
    value = value.strip()
    if not value:
        return ""
    if not re.fullmatch(r"[a-fA-F0-9]{12}", value):
        raise LanInputError("invalid_mqtt_serial")
    return value.upper()


def mqtt_serial_for_entry(entry):
    """Fail closed if saved MQTT settings disagree with the paired node."""
    if entry.data.get(CONF_MODE) not in (MODE_LOCAL, MODE_CLOUD, MODE_MQTT):
        return ""
    try:
        explicit = _serial(entry.options.get(CONF_MQTT_SERIAL, ""))
        node = _serial(entry.data.get(CONF_NODE, ""))
        if entry.data[CONF_MODE] == MODE_LOCAL:
            if node and explicit and node != explicit:
                return ""
            return node or explicit
        unique = _serial(getattr(entry, "unique_id", None) or "")
    except LanInputError:
        return ""
    # Broker and cloud entries always keep the identity fixed at onboarding.
    paired = node or unique
    if (unique and unique != paired) or (explicit and explicit != paired):
        return ""
    return paired


def _broker_fields(settings):
    return {key: settings[key] for key in _BROKER_FIELDS if key in settings}


def _broker_identity(settings):
    return (
        settings.get(CONF_MQTT_HOST, "").strip().lower(),
        settings.get(CONF_MQTT_PORT, 1883),
        settings.get(CONF_MQTT_TLS, False),
        settings.get(CONF_MQTT_USER, ""),
    )


def _broker_options(data, previous):
    """Reuse a saved broker secret only for an identical endpoint and account."""
    password = data.get(CONF_MQTT_PASSWORD, "")
    if data.get(_CLEAR_BROKER):
        if password:
            raise LanInputError("broker_credentials")
        return {}
    host, port, tls, username = _broker_identity({**previous, **data})
    if type(port) is not int or not 1 <= port <= 65535 or type(tls) is not bool:
        raise LanInputError("invalid_broker")
    if not host:
        if username or password or previous.get(CONF_MQTT_HOST):
            raise LanInputError("broker_credentials")
        if port != 1883 or tls:
            raise LanInputError("invalid_broker")
        return {}
    from .broker import valid_host

    if not valid_host(host):
        raise LanInputError("invalid_broker")
    if (password and not username) or not username.isprintable() or "\x00" in password:
        raise LanInputError("broker_credentials")
    if previous.get(CONF_MQTT_PASSWORD) and not password:
        if (host, port, tls, username) != _broker_identity(previous):
            raise LanInputError("broker_credentials")
        password = previous[CONF_MQTT_PASSWORD]
    return {
        CONF_MQTT_HOST: host,
        CONF_MQTT_PORT: port,
        CONF_MQTT_TLS: tls,
        CONF_MQTT_USER: username,
        CONF_MQTT_PASSWORD: password,
    }


def _profile(data, previous):
    value = data.get(CONF_PROFILE, previous.get(CONF_PROFILE, DEFAULT_PROFILE))
    if value not in PROFILES:
        raise LanInputError("invalid_profile")
    return value


async def _discover(hass, options):
    """Only submit broker settings, never pass through HTTP or cloud secrets."""
    from .broker import BrokerError, async_discover

    try:
        devices = await async_discover(hass, _broker_fields(options), timeout=5)
    except BrokerError as err:
        code = err.code if err.code in _BROKER_ERRORS else "broker_unavailable"
        raise LanInputError(code) from None
    choices = {
        key: label
        for key, label in devices.items()
        if isinstance(key, str)
        and re.fullmatch(r"[A-F0-9]{12}", key)
        and isinstance(label, str)
        and label
        and label.isprintable()
    }
    if not choices:
        raise LanInputError("no_mqtt_devices")
    return choices


def _duplicate_serial(hass, serial, exclude=None):
    """Also check LAN-only entries with an MQTT serial in options."""
    return bool(serial) and any(
        item.entry_id != exclude and mqtt_serial_for_entry(item) == serial
        for item in hass.config_entries.async_entries(DOMAIN)
    )


def _transport_options(entry, data, settings, options):
    """Keep cloud credentials in entry data even when disabling cloud access."""
    options[CONF_MQTT_ENABLED] = (
        data.get(CONF_MQTT_ENABLED, settings.get(CONF_MQTT_ENABLED, True)) is True
    )
    if entry.data[CONF_MODE] == MODE_LOCAL:
        serial = _serial(data.get(CONF_MQTT_SERIAL, settings.get(CONF_MQTT_SERIAL, "")))
        node = _serial(entry.data.get(CONF_NODE, ""))
        if serial and node and serial != node:
            raise LanInputError("mqtt_serial_mismatch")
        options[CONF_MQTT_SERIAL] = serial
        return
    # Cloud and MQTT identities never appear as editable form fields.
    serial = _serial(data.get(CONF_MQTT_SERIAL, ""))
    if serial and serial != mqtt_serial_for_entry(entry):
        raise LanInputError("mqtt_serial_mismatch")
    if entry.data[CONF_MODE] == MODE_CLOUD:
        options[CONF_PAUSE_CLOUD] = (
            data.get(CONF_PAUSE_CLOUD, settings.get(CONF_PAUSE_CLOUD, False)) is True
        )
        options[CONF_CLOUD_ENABLED] = (
            data.get(CONF_CLOUD_ENABLED, settings.get(CONF_CLOUD_ENABLED, True)) is True
        )
    if not (
        options.get(CONF_CLOUD_ENABLED)
        or options[CONF_LOCAL_HOST]
        or options[CONF_MQTT_ENABLED]
        and mqtt_serial_for_entry(entry)
    ):
        raise LanInputError("no_transport")


def _identity(data):
    """A credential and an insecure transport approval belong to one endpoint."""
    try:
        host = local_host(data.get(CONF_LOCAL_HOST, ""))
    except ValueError:
        host = ""
    return (
        host,
        data.get(CONF_LOCAL_USER, "").strip(),
        data.get(CONF_LOCAL_HTTPS) is True,
    )


def validated_lan(data, previous=None):
    """Resolve the password only after normalizing and comparing both identities."""
    previous = previous or {}
    raw_host = data.get(CONF_LOCAL_HOST, "").strip()
    host = local_host(raw_host) if raw_host else ""
    username = data.get(CONF_LOCAL_USER, "").strip()
    password = data.get(CONF_LOCAL_PASSWORD, "")
    https = data.get(CONF_LOCAL_HTTPS) is True
    insecure = data.get(CONF_ALLOW_INSECURE) is True
    clear = data.get(CONF_CLEAR_LOCAL_PASSWORD) is True
    if clear:
        if password:
            raise LanInputError("clear_with_password")
        username = ""
    if not host:
        if username or password:
            raise LanInputError("missing_host")
        https = insecure = False

    same_identity = bool(host) and (host, username, https) == _identity(previous)
    reuse = not clear and same_identity and not password
    if reuse:
        password = previous.get(CONF_LOCAL_PASSWORD, "")
    if bool(username) != bool(password) or ":" in username:
        raise LanInputError("incomplete_credentials")
    if password and not https and not insecure and not reuse:
        raise LanInputError("insecure_credentials")
    return {
        CONF_LOCAL_HOST: host,
        CONF_LOCAL_USER: username,
        CONF_LOCAL_PASSWORD: password,
        CONF_LOCAL_HTTPS: https,
        # No reason to carry an old HTTP exception into authenticated HTTPS.
        CONF_ALLOW_INSECURE: insecure and not (https and bool(username)),
    }


def _check_duplicate(hass, host, exclude=None):
    for entry in hass.config_entries.async_entries(DOMAIN):
        if (
            entry.entry_id != exclude
            and entry.options.get(CONF_LOCAL_HOST, entry.data.get(CONF_LOCAL_HOST))
            == host
        ):
            raise LanInputError("duplicate_host")


async def validate_lan(hass, data):
    """Probe only the read-only battery endpoint using the selected scheme."""
    client = LocalClient(
        async_get_clientsession(hass),
        data[CONF_LOCAL_HOST],
        data[CONF_LOCAL_USER],
        data[CONF_LOCAL_PASSWORD],
        https=data[CONF_LOCAL_HTTPS],
        allow_insecure=data[CONF_ALLOW_INSECURE],
    )
    if all(v is None for v in battery(await client.call("battery"))):
        raise ApiError("Unrecognized battery response")


def _lan_error(err):
    if isinstance(err, LanInputError):
        return str(err)
    if isinstance(err, AuthError):
        return "invalid_local_auth"
    if isinstance(err, ApiError):
        return "cannot_connect_local"
    return "invalid_host"


class EmblyxFlow(config_entries.ConfigFlow, domain=DOMAIN):
    VERSION = 1

    def __init__(self):
        self._client = None
        self._nodes = {}
        self._selected = None
        self._reauth_entry = None
        self._mqtt_options = {}
        self._mqtt_choices = {}
        self._embedded_pending = None

    async def async_step_user(self, user_input=None):
        return self.async_show_menu(
            step_id="user", menu_options=["embedded", "mqtt", "cloud", "local"]
        )

    async def async_step_embedded(self, user_input=None):
        """Pair by explicit serial without resolving or contacting any other broker."""
        user_input = form_values(user_input)
        self._embedded_pending = None
        if user_input is None:
            return _embedded_form(
                self,
                {CONF_EMBEDDED_BIND: await async_suggest_bind(self.hass)},
                initial=True,
            )
        try:
            serial = _serial(user_input.get(CONF_NODE, ""))
            if not serial:
                raise LanInputError("invalid_mqtt_serial")
            if _duplicate_serial(self.hass, serial):
                return self.async_abort(reason="already_configured")
            profile = _profile(user_input, {})
            options = await _embedded_options(self.hass, user_input, {})
        except LanInputError as err:
            return _embedded_form(self, user_input, initial=True, error=str(err))
        options.update({CONF_MQTT_ENABLED: True, CONF_PROFILE: profile})
        self._embedded_pending = (serial, options)
        return await self.async_step_confirm_embedded()

    async def async_step_confirm_embedded(self, user_input=None):
        user_input = form_values(user_input)
        if not self._embedded_pending:
            return await self.async_step_embedded()
        serial, options = self._embedded_pending
        if not user_input or user_input.get(_CONFIRM_EMBEDDED) is not True:
            return _embedded_confirmation(
                self, options, serial, error=user_input is not None
            )
        self._embedded_pending = None
        if _endpoint_taken(self.hass, options):
            return _embedded_form(
                self,
                {**options, CONF_NODE: serial},
                initial=True,
                error="embedded_conflict",
            )
        if _duplicate_serial(self.hass, serial):
            return self.async_abort(reason="already_configured")
        await self.async_set_unique_id(serial)
        self._abort_if_unique_id_configured()
        # HA serializes initial options in the response. Entry setup moves the
        # salted verifier into options after onboarding.
        return self.async_create_entry(
            title=f"Emblyx Intercom ({serial[-6:]})",
            data={
                CONF_MODE: MODE_MQTT,
                CONF_NODE: serial,
                CONF_EMBEDDED_PASSWORD: options.pop(CONF_EMBEDDED_PASSWORD),
            },
            options=options,
        )

    async def async_step_mqtt(self, user_input=None):
        """Scan for Emblyx devices on the selected broker without sending commands."""
        user_input = form_values(user_input)
        errors = {}
        self._mqtt_choices = {}
        self._mqtt_options = {}
        if user_input is not None:
            try:
                options = _broker_options(user_input, {})
                options[CONF_PROFILE] = _profile(user_input, {})
                options[CONF_MQTT_ENABLED] = True
                self._mqtt_choices = await _discover(self.hass, options)
                self._mqtt_options = options
                return await self.async_step_mqtt_device()
            except LanInputError as err:
                errors["base"] = str(err)
        return self.async_show_form(
            step_id="mqtt",
            data_schema=vol.Schema(
                {**_broker_schema(user_input), **_profile_schema(user_input or {})}
            ),
            errors=errors,
        )

    async def async_step_mqtt_device(self, user_input=None):
        user_input = form_values(user_input)
        if not self._mqtt_choices:
            return await self.async_step_mqtt()
        if user_input is not None:
            serial = user_input[CONF_NODE]
            if serial not in self._mqtt_choices:
                return self.async_abort(reason="no_devices")
            if _duplicate_serial(self.hass, serial):
                return self.async_abort(reason="already_configured")
            await self.async_set_unique_id(serial)
            self._abort_if_unique_id_configured()
            # HA includes initial options in the creation response. The entry
            # setup moves the password into options before starting the broker.
            options, self._mqtt_options = self._mqtt_options, {}
            data = {CONF_MODE: MODE_MQTT, CONF_NODE: serial}
            if password := options.pop(CONF_MQTT_PASSWORD, ""):
                data[CONF_MQTT_PASSWORD] = password
            return self.async_create_entry(
                title=self._mqtt_choices[serial], data=data, options=options
            )
        return self.async_show_form(
            step_id="mqtt_device",
            data_schema=vol.Schema({_required(CONF_NODE): vol.In(self._mqtt_choices)}),
        )

    async def async_step_cloud(self, user_input=None):
        user_input = form_values(user_input)
        errors = {}
        if user_input is not None:
            try:
                self._client = RainMakerClient(
                    async_get_clientsession(self.hass),
                    user_input[CONF_USERNAME].strip(),
                )
                await self._client.login(user_input[CONF_PASSWORD])
                nodes = await self._client.nodes()
                self._nodes = {
                    node_id(n): n for n in nodes if node_id(n) and is_emblyx(n)
                }
                if self._reauth_entry:
                    if self._reauth_entry.data[CONF_NODE] not in self._nodes:
                        errors["base"] = "node_missing"
                    else:
                        return self.async_update_reload_and_abort(
                            self._reauth_entry,
                            data_updates={CONF_REFRESH: self._client.refresh_token},
                        )
                elif not self._nodes:
                    errors["base"] = "no_devices"
                else:
                    return await self.async_step_node()
            except AuthError:
                errors["base"] = "invalid_auth"
            except ApiError:
                errors["base"] = "cannot_connect"
        return self.async_show_form(
            step_id="cloud",
            errors=errors,
            data_schema=vol.Schema(
                {
                    _required(CONF_USERNAME): str,
                    _required(CONF_PASSWORD): secret(),
                }
            ),
        )

    async def async_step_node(self, user_input=None):
        user_input = form_values(user_input)
        if not self._client or not self._nodes:
            return self.async_abort(reason="no_devices")
        if user_input is not None:
            self._selected = user_input[CONF_NODE]
            if _duplicate_serial(self.hass, self._selected.upper()):
                return self.async_abort(reason="already_configured")
            await self.async_set_unique_id(self._selected)
            self._abort_if_unique_id_configured()
            return await self.async_step_hybrid()
        choices = {k: f"{node_name(v)} ({k[-6:]})" for k, v in self._nodes.items()}
        return self.async_show_form(
            step_id="node",
            data_schema=vol.Schema({_required(CONF_NODE): vol.In(choices)}),
        )

    async def async_step_hybrid(self, user_input=None):
        user_input = form_values(user_input)
        errors = {}
        if user_input is not None and self._client and self._selected:
            try:
                options = validated_lan(user_input)
                if host := options[CONF_LOCAL_HOST]:
                    _check_duplicate(self.hass, host)
                    await validate_lan(self.hass, options)
                # HA includes initial options in the creation response. Keep secrets
                # in data here and let entry setup consolidate LAN fields once.
                return self.async_create_entry(
                    title=node_name(self._nodes[self._selected]),
                    data={
                        CONF_MODE: MODE_CLOUD,
                        CONF_NODE: self._selected,
                        CONF_REFRESH: self._client.refresh_token,
                        **options,
                    },
                )
            except (ValueError, ApiError) as err:
                errors["base"] = _lan_error(err)
        return self.async_show_form(
            step_id="hybrid", data_schema=vol.Schema(lan_schema()), errors=errors
        )

    async def async_step_local(self, user_input=None):
        user_input = form_values(user_input)
        errors = {}
        if user_input is not None:
            try:
                options = validated_lan(user_input)
                host = options[CONF_LOCAL_HOST]
                if not host:
                    raise LanInputError("missing_host")
                await self.async_set_unique_id(f"lan:{host}")
                self._abort_if_unique_id_configured()
                _check_duplicate(self.hass, host)
                await validate_lan(self.hass, options)
                return self.async_create_entry(
                    title="Emblyx Intercom (LAN)",
                    data={CONF_MODE: MODE_LOCAL, **options},
                )
            except (ValueError, ApiError) as err:
                errors["base"] = _lan_error(err)
        return self.async_show_form(
            step_id="local",
            data_schema=vol.Schema(lan_schema(required=True)),
            errors=errors,
        )

    async def async_step_reauth(self, entry_data):
        self._reauth_entry = self._get_reauth_entry()
        return await self.async_step_cloud()

    @staticmethod
    @callback
    def async_get_options_flow(config_entry):
        return EmblyxOptions()


class EmblyxOptions(config_entries.OptionsFlowWithReload):
    """Keep local-only identity fixed. Never forward a saved secret across hosts."""

    _pending = None
    _mqtt_choices = None
    _embedded_draft = None
    _embedded_pending = None

    @property
    def _settings(self):
        # A legacy entry can be edited before its first successful b6 setup.
        # Never combine a partial host override with the previous host's password.
        data = self.config_entry.data
        return {CONF_MODE: data[CONF_MODE], **resolved_options(self.config_entry)}

    _draft = None
    _open_external = False
    _editing = None

    def _form(self, error=None):
        """Show only the active decision, keeping unrelated passwords off-screen."""
        settings = self._settings
        errors = {"base": error} if error else {}
        if self._editing == "local" and error in (
            "invalid_host",
            "cannot_connect_local",
            "incomplete_credentials",
            "duplicate_host",
            "invalid_local_auth",
            "missing_host",
            "clear_with_password",
            "insecure_credentials",
        ):
            return self._local_form(errors)
        if self._editing == "external" and error in (
            "broker_credentials",
            "invalid_broker",
            "no_mqtt_devices",
            "mqtt_serial_mismatch",
            *_BROKER_ERRORS,
        ):
            return self._external_form(errors)
        fields = {
            _required(
                "mqtt_mode", default=_current_mode(settings)
            ): selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=[_BUILTIN, _EXTERNAL, _OFF],
                    mode=selector.SelectSelectorMode.DROPDOWN,
                    translation_key="mqtt_mode",
                )
            ),
            **_profile_schema(settings),
        }
        if settings[CONF_MODE] == MODE_CLOUD:
            fields[
                _required(
                    CONF_CLOUD_ENABLED, default=settings.get(CONF_CLOUD_ENABLED, True)
                )
            ] = bool
            fields[
                _optional(
                    CONF_PAUSE_CLOUD, default=settings.get(CONF_PAUSE_CLOUD, False)
                )
            ] = bool
        if settings[CONF_MODE] == MODE_LOCAL:
            fields[
                _optional(CONF_MQTT_SERIAL, default=settings.get(CONF_MQTT_SERIAL, ""))
            ] = str
        if _current_mode(settings) != _OFF:
            fields[_optional("edit_mqtt", default=False)] = bool
        fields[_optional("edit_local", default=False)] = bool
        return self.async_show_form(
            step_id="connection", data_schema=vol.Schema(fields), errors=errors
        )

    async def async_step_init(self, user_input=None):
        return await self.async_step_connection(user_input)

    async def async_step_connection(self, user_input=None):
        self._draft = None
        self._editing = None
        self._pending = self._mqtt_choices = self._embedded_draft = (
            self._embedded_pending
        ) = None
        if user_input is None:
            return self._form()
        data = form_values(user_input)
        current = _current_mode(self._settings)
        mode = data.pop("mqtt_mode", current)
        if mode not in (_BUILTIN, _EXTERNAL, _OFF):
            return self._form("invalid_mqtt_mode")
        data[CONF_MQTT_ENABLED] = mode != _OFF
        data[CONF_EMBEDDED_ENABLED] = mode == _BUILTIN
        edit = data.pop("edit_mqtt", False) or mode != current
        data[_EDIT_EMBEDDED] = mode == _BUILTIN and edit
        self._open_external = mode == _EXTERNAL and edit
        self._draft = data
        if data.pop("edit_local", False):
            return await self.async_step_local()
        return await self._after_local()

    def _local_form(self, errors):
        settings = self._settings
        return self.async_show_form(
            step_id="local",
            data_schema=vol.Schema(
                lan_schema(settings, fixed_host=settings[CONF_MODE] == MODE_LOCAL)
            ),
            errors=errors,
        )

    async def async_step_local(self, user_input=None):
        if self._draft is None:
            return self._form()
        self._editing = "local"
        if user_input is None:
            return self._local_form({})
        local = form_values(user_input)
        settings = self._settings
        if settings[CONF_MODE] == MODE_LOCAL:
            local[CONF_LOCAL_HOST] = settings[CONF_LOCAL_HOST]
        try:
            validated_lan(local, settings)
        except ValueError as err:
            return self._local_form({"base": _lan_error(err)})
        self._draft.update(local)
        return await self._after_local()

    async def _after_local(self):
        if self._open_external:
            return await self.async_step_external()
        return await self._apply(self._draft)

    def _external_form(self, errors):
        return self.async_show_form(
            step_id="external",
            data_schema=vol.Schema(_broker_schema(self._settings, options=True)),
            errors=errors,
        )

    async def async_step_external(self, user_input=None):
        if self._draft is None or not self._open_external:
            return self._form()
        self._editing = "external"
        if user_input is None:
            return self._external_form({})
        return await self._apply({**self._draft, **form_values(user_input)})

    async def _apply(self, user_input):
        """Turn the completed screens into stored settings with the original keys."""
        self._pending = None
        self._mqtt_choices = None
        self._embedded_draft = None
        self._embedded_pending = None
        if user_input is None:
            return self._form()
        settings = self._settings
        if settings[CONF_MODE] == MODE_LOCAL:
            user_input = {**user_input, CONF_LOCAL_HOST: settings[CONF_LOCAL_HOST]}
        try:
            lan_defaults = {
                k: settings[k]
                for k in (
                    CONF_LOCAL_HOST,
                    CONF_LOCAL_HTTPS,
                    CONF_LOCAL_USER,
                    CONF_ALLOW_INSECURE,
                )
                if k in settings
            }
            options = validated_lan({**lan_defaults, **user_input}, settings)
            _transport_options(self.config_entry, user_input, settings, options)
            options[CONF_PROFILE] = _profile(user_input, settings)
            if CONF_INTERVAL in settings:
                options[CONF_INTERVAL] = settings[CONF_INTERVAL]
            lan_entry = settings[CONF_MODE] == MODE_LOCAL
            scan = user_input.get(_DISCOVER) is True
            serial = (
                options.get(CONF_MQTT_SERIAL)
                or _serial(self.config_entry.data.get(CONF_NODE, ""))
                if lan_entry
                else mqtt_serial_for_entry(self.config_entry)
            )
            previous = settings.get(CONF_EMBEDDED_ENABLED) is True
            enabled = user_input.get(CONF_EMBEDDED_ENABLED, previous) is True
            if enabled and not options[CONF_MQTT_ENABLED]:
                raise LanInputError("embedded_needs_mqtt")
            if enabled and scan:
                raise LanInputError("embedded_scan")
            if scan and not options[CONF_MQTT_ENABLED]:
                raise LanInputError("no_transport")
            # External fields may still be present due to browser autofill. Keep
            # the previous profile intact unless explicitly asked to clear it.
            if enabled and not user_input.get(_CLEAR_BROKER):
                options.update(_broker_fields(settings))
            else:
                options.update(_broker_options(user_input, settings))
            # Keep the inactive listener's settings for a later switch back,
            # but a verifier must never transfer to a different intercom.
            if not lan_entry or serial == mqtt_serial_for_entry(self.config_entry):
                options.update(
                    {k: settings[k] for k in _EMBEDDED_FIELDS if k in settings}
                )
            if enabled or CONF_EMBEDDED_ENABLED in settings:
                options[CONF_EMBEDDED_ENABLED] = enabled
            if enabled:
                if not serial:
                    raise LanInputError("invalid_mqtt_serial")
                if _duplicate_serial(self.hass, serial, self.config_entry.entry_id):
                    raise LanInputError("duplicate_mqtt_serial")
                if (
                    not previous
                    or user_input.get(_EDIT_EMBEDDED)
                    or not options.get(CONF_EMBEDDED_PASSWORD)
                ):
                    self._embedded_draft = serial, options
                    return await self.async_step_embedded()
                return await self._confirm(options)
            changed = _broker_identity(options) != _broker_identity(
                settings
            ) or options.get(CONF_MQTT_PASSWORD, "") != settings.get(
                CONF_MQTT_PASSWORD, ""
            )
            # Verify reachability before switching to MQTT as the only route.
            sole_mqtt = not (
                options.get(CONF_CLOUD_ENABLED) or options[CONF_LOCAL_HOST]
            )
            removing_fallback = sole_mqtt and (
                settings.get(CONF_LOCAL_HOST)
                or settings[CONF_MODE] == MODE_CLOUD
                and settings.get(CONF_CLOUD_ENABLED, True)
            )
            verify_changed = (
                changed and (options.get(CONF_MQTT_HOST) or sole_mqtt)
            ) or (previous and sole_mqtt)
            if scan or (
                options[CONF_MQTT_ENABLED] and (verify_changed or removing_fallback)
            ):
                choices = await _discover(self.hass, options)
                if scan and lan_entry:
                    self._pending = options
                    self._mqtt_choices = choices
                    return await self.async_step_mqtt_device()
                if (scan and not serial) or (serial and serial not in choices):
                    raise LanInputError("mqtt_serial_mismatch")
        except ValueError as err:
            return self._form(_lan_error(err))
        return await self._confirm(options)

    async def async_step_embedded(self, user_input=None):
        user_input = form_values(user_input)
        if not self._embedded_draft:
            return self._form()
        serial, options = self._embedded_draft
        saved = bool(options.get(CONF_EMBEDDED_PASSWORD))
        if user_input is None:
            defaults = dict(options)
            if not defaults.get(CONF_EMBEDDED_BIND):
                device_ip = defaults.get(CONF_EMBEDDED_DEVICE_IP) or defaults.get(
                    CONF_LOCAL_HOST, ""
                )
                defaults[CONF_EMBEDDED_BIND] = await async_suggest_bind(
                    self.hass, device_ip
                )
            return _embedded_form(self, defaults, saved=saved)
        try:
            verified = await _embedded_options(
                self.hass, user_input, options, self.config_entry.entry_id
            )
        except LanInputError as err:
            return _embedded_form(self, user_input, saved=saved, error=str(err))
        self._embedded_draft = None
        self._embedded_pending = serial, {**options, **verified}
        return await self.async_step_confirm_embedded()

    async def async_step_confirm_embedded(self, user_input=None):
        user_input = form_values(user_input)
        if not self._embedded_pending:
            return self._form()
        serial, options = self._embedded_pending
        if not user_input or user_input.get(_CONFIRM_EMBEDDED) is not True:
            return _embedded_confirmation(
                self, options, serial, error=user_input is not None
            )
        self._embedded_pending = None
        if _endpoint_taken(self.hass, options, self.config_entry.entry_id):
            return self._form("embedded_conflict")
        return await self._confirm(options)

    async def async_step_mqtt_device(self, user_input=None):
        user_input = form_values(user_input)
        if not self._pending or not self._mqtt_choices:
            return self._form()
        if user_input is None:
            return self.async_show_form(
                step_id="mqtt_device",
                data_schema=vol.Schema(
                    {_required(CONF_NODE): vol.In(self._mqtt_choices)}
                ),
            )
        options, self._pending = self._pending, None
        serial = user_input[CONF_NODE]
        if serial not in self._mqtt_choices:
            return self._form("mqtt_serial_mismatch")
        if (node := self.config_entry.data.get(CONF_NODE)) and node.upper() != serial:
            return self._form("mqtt_serial_mismatch")
        if serial != mqtt_serial_for_entry(self.config_entry):
            for key in _EMBEDDED_FIELDS:
                options.pop(key, None)
        options[CONF_MQTT_SERIAL] = serial
        return await self._confirm(options)

    async def _confirm(self, options):
        settings = self._settings
        if (
            options[CONF_ALLOW_INSECURE]
            and settings.get(CONF_ALLOW_INSECURE) is True
            and _identity(settings) != _identity(options)
        ):
            # An inherited checkmark cannot grant trust to another host or account.
            self._pending = options
            return await self.async_step_confirm_insecure()
        return await self._save(options)

    async def async_step_confirm_insecure(self, user_input=None):
        user_input = form_values(user_input)
        if not self._pending:
            return self._form()
        if user_input is None:
            return self.async_show_form(
                step_id="confirm_insecure",
                data_schema=vol.Schema(
                    {_required(CONF_ALLOW_INSECURE, default=False): bool}
                ),
                description_placeholders={"host": self._pending[CONF_LOCAL_HOST]},
            )
        options, self._pending = self._pending, None
        if user_input.get(CONF_ALLOW_INSECURE) is not True:
            return self._form()
        return await self._save(options)

    async def _save(self, options):
        settings = self._settings
        if host := options[CONF_LOCAL_HOST]:
            try:
                _check_duplicate(self.hass, host, self.config_entry.entry_id)
                # Revoke trust or clear credentials even if the device is asleep.
                # Never send saved HTTP credentials without explicit consent.
                blocked = options[CONF_LOCAL_PASSWORD] and not (
                    options[CONF_LOCAL_HTTPS] or options[CONF_ALLOW_INSECURE]
                )
                same_target = (host, options[CONF_LOCAL_HTTPS]) == (
                    settings.get(CONF_LOCAL_HOST),
                    settings.get(CONF_LOCAL_HTTPS, False),
                )
                clearing = (
                    same_target
                    and not options[CONF_LOCAL_USER]
                    and not options[CONF_ALLOW_INSECURE]
                )
                changed = (
                    _identity(options) != _identity(settings)
                    or options[CONF_LOCAL_PASSWORD]
                    != settings.get(CONF_LOCAL_PASSWORD, "")
                    or options[CONF_ALLOW_INSECURE]
                    != settings.get(CONF_ALLOW_INSECURE, False)
                )
                if changed and not blocked and not clearing:
                    await validate_lan(self.hass, options)
            except (ValueError, ApiError) as err:
                return self._form(_lan_error(err))
        if _duplicate_serial(
            self.hass, options.get(CONF_MQTT_SERIAL), self.config_entry.entry_id
        ):
            return self._form("duplicate_mqtt_serial")
        return self.async_create_entry(title="", data=options)
