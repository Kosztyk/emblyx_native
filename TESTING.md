# Testing Emblyx Native

The test suite uses synthetic devices, credentials and settings. MQTT traffic stays on loopback. Web API, Supervisor and RainMaker calls are simulated. Run in a disposable checkout, with no access to a production Home Assistant configuration.

## Local suite

The v0.2.1 reference environment uses Home Assistant Core 2026.12.4, Python 3.14 and Paho MQTT 2.1.0. The external broker runs in a separate Python 3.13 environment. From the repository root with uv and Node installed, run the following in Bash.

```bash
set -e
uv venv --python 3.14 .venv
uv pip install --python .venv/bin/python homeassistant==2026.12.4 paho-mqtt==2.1.0 aiohasupervisor==0.11.0
uv venv --python 3.13 .broker
uv pip install --python .broker/bin/python amqtt==0.11.4
node --check custom_components/emblyx_native/frontend/emblyx-device-buttons.js
.venv/bin/python -m unittest discover -s tests -p 'test_*.py'
for test in tests/*smoke.py; do
  case "$test" in
    *broker_smoke.py|*independent_smoke.py) .venv/bin/python "$test" "$PWD/.broker/bin/python" ;;
    *) .venv/bin/python "$test" ;;
  esac
done
```

These scenarios cover the embedded and external brokers, standalone and combined setups, real Home Assistant entity registration, setup forms, English and Romanian translations, polling, outage backoff, command deadlines, duplicate suppression and events during reconnection. Expected simulated connection failures can appear in the logs. Check each test's exit status.

### Standby and fallback

`ha_standby_smoke.py` runs Home Assistant with a loopback intercom and simulated RainMaker. It reproduces observed message timing using synthetic online reports at 7 minutes 7 seconds and 17 minutes 11 seconds. It holds the first cloud response open to detect availability gaps. A second session learns a 604-second interval, reaches the one-hour limit and checks the change from 300-second to 15-second cloud polling on loss of contact. The test rejects unexpected local reads and commands.

`test_standby.py` covers late, retained and unrelated messages, active signals, timer cancellation, delayed callbacks and fallback with and without cloud pause. `test_fallback_metadata.py` checks the boundary between read-only information and live controls.

## Upgrades

With a trusted prior installation archive containing `custom_components/emblyx_native`, use the commands below. Each test loads the old component in a temporary Home Assistant, then restarts against the same temporary configuration with this checkout. Only run these tests with code you trust.

```bash
.venv/bin/python tests/ha_upgrade.py /path/to/emblyx-native-v0.2.0-install.zip
.venv/bin/python tests/ha_embedded_upgrade.py /path/to/emblyx-native-v0.2.0-install.zip
```

The general test supports 0.1.0b9, 0.2.0b1 through b8 and 0.2.0. The embedded test covers 0.2.0b5 through b8 and 0.2.0. The 0.2.0 case checks all 42 registry identities, device links, a renamed entity, user visibility, saved options and an event listener for a hidden sensor. These historical archives are optional and are not part of the checkout.

## Physical verification

For a read-only check after installation, verify the expected serial and device assignment, check the battery timestamp and watch the MQTT and fallback counters. With Eco and cloud pause enabled, healthy MQTT should suspend scheduled cloud reads and routine local HTTP checks. A normal ring in Manual Unlock mode can confirm the event path after you check any associated automations.

The automated tests cannot establish mechanical door movement, support for an individual building's lighting circuit or battery life. Test physical actions only when you can safely observe and control the door.
