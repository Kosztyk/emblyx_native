# Changelog

## 0.2.1 · 2027-01-01

- Learn the interval between live MQTT standby messages. Allow normal sleep without changing the last full reading timestamp or sending extra requests.
- Limit standby readings to one hour. If MQTT stays responsive and RainMaker confirms standby, use the profile’s slower cloud schedule. Resume faster checks on loss of contact.
- Keep the last known firmware version, intercom configuration, door unlock configuration and ChatBot platform visible as read-only values. Show when the value comes from memory.
- Avoid brief unavailable states during a successful switch to RainMaker or the first local battery check. Command deadlines, unlock protection and live event handling remain independent of displayed readings.
- Add English and Romanian status labels. Existing settings and entity IDs carry over from 0.2.0.

## 0.2.0 · 2027-01-01

First stable release of Emblyx Native. Start with one connection or combine direct MQTT, ESP RainMaker and the local web API in one device.

- Receive intercom events and state through the built-in broker or an external MQTT server. No Home Assistant MQTT device is required.
- Prefer MQTT, then RainMaker, then authorized local HTTP or HTTPS. Eco mode can pause scheduled cloud polling and keep direct web checks idle while MQTT is healthy.
- Expose the 22 firmware 3.9.19 MQTT functions alongside connection diagnostics. Separate link status, fresh state and command readiness.
- Keep the 10-second command deadline, duplicate unlock protection and safeguards against replaying uncertain writes.
- Upgrade from 0.2.0b8 in place. The backend behavior and entity identifiers carry over. The frontend module now uses the release version for its cache and registration checks.

## 0.2.0b8

- Separate MQTT connectivity, fresh complete state, live events and outgoing command readiness. Deliver valid early rings during reconnection and continue rejecting retained events.
- Carry the original 10-second command deadline through cloud checks, credentials, queues, pacing and every transport. Preserve duplicate unlock protection and prevent automatic retries after uncertain writes.
- Restore fresh identical RainMaker snapshots, suppress stale offline state and honor disabled polling in schedules and diagnostics.
- Make cancelled probes return no fresh result. Cache IP reads for one hour during automatic HTTP backup, and reduce retry traffic during outages. Retain the three profiles and MQTT → RainMaker → authorized HTTP order.
- Update MQTT uptime and reading age locally. Add connection, fallback, command and light diagnostics to existing entities. Publish action results immediately and remove empty interval attributes from the unlock button.
- Include all nine b7 audit cases and test live event delivery, capped outage retries, command expiry, timer cleanup, translated labels and upgrade compatibility.

## 0.2.0b7

- Check RainMaker immediately after MQTT disconnects or goes silent for 12 minutes. Ignore retained replays and broker keepalives when deciding whether the intercom is responding.
- Start automatic local checks when MQTT and RainMaker are both unavailable. Use a five-minute interval in Eco, two minutes in Balanced and one minute in Performance. Resume the normal schedule on recovery.
- Limit RainMaker reads to 15 seconds and retire expired data. A cloud response reporting the intercom offline also activates local backup.
- Show the active backup schedule and omit inactive timer values on the Home Assistant device page in English and Romanian. Keep entity IDs, saved options and write permissions.
- Exercise all three profiles, overlapping reads, silent connections, cloud outages and recovery. No automatic check sends a command or retries a previous unlock.

## 0.2.0b6

- Add optional suspension of scheduled RainMaker polling while MQTT is healthy, with automatic recovery on disconnect. Keep the selected HTTP profile and the existing default behavior.
- Keep the existing entity IDs. Hide five duplicate read-only values while their controls are available and hide idle HTTP diagnostics in Eco. Respect user visibility overrides.
- Show the source of the intercom IP and use the MQTT dashboard IPv4 address when no current HTTP result exists.
- Add incoming MQTT, RainMaker request and local HTTP request counters, including start times and a diagnostics export.
- Add rate-limited embedded MQTT logs, connection and rejection totals, timestamps and failure reasons. Do not log credentials or payloads.
- Cover the b5 upgrade, visibility overrides, triggers on hidden entities, idle traffic and real Home Assistant timer recovery with isolated tests. Update the English and Romanian UI and instructions.

## 0.2.0b5

- Replace the two MQTT switches with one choice between the built-in server, an external broker and Off. Show web access and external logins only when needed.
- Explain each field in English and Romanian. Even when the browser lacks current translations, the form uses plain English field names. Keep the existing stored keys and entity identities.
- Suggest the Home Assistant IPv4 address when there is a single suitable address in its cached network information. Leave the optional intercom IP filter empty by default.
- Keep saved passwords out of forms, request a new MQTT password from the browser and show a guide for entering the settings on the intercom.
- Add language, setup, network selection and upgrade regression tests. MQTT handling, command priority and polling schedules remain unchanged.

## 0.2.0b4

- Add a dedicated embedded MQTT 3.1.1 broker with in-process state, discovery, events and command handling. Embedded mode runs independently of the Mosquitto add-on, the general Home Assistant MQTT integration and Supervisor.
- Add an explicit migration option for existing entries and a new standalone setup flow. Keep the saved external broker profile, Native device and entity IDs, MQTT → RainMaker → HTTP priority, and all three battery profiles.
- Restrict each listener to a private LAN address, one authenticated intercom, one paired serial and an optional source IP. Store a salted password verifier. Use bounded packets, rate limits and connection timeouts.
- Report listener state separately from device connectivity. Retry occupied ports, handle reconnects after Wi-Fi loss and require fresh state and a matching command subscription. Never queue door commands.
- Include English and Romanian setup text, upgrade instructions and isolated broker tests.

## 0.2.0b3

- Replace the dependency on Home Assistant MQTT with an independent clean-session Paho client. Discover the Supervisor broker or manage a manual broker, credentials and TLS in Native.
- Discover Emblyx from broker state alone or device metadata. Add MQTT-only onboarding, a paired-device rescan, and MQTT diagnostics. Never use another integration's MQTT device, entities, config entries or service calls.
- Prefer MQTT, then RainMaker, then authorized HTTP. Separate live push from retained state and prevent cross-transport replay after uncertain commands.
- Add Eco, Balanced and Performance profiles. Eco skips all scheduled LAN probes, including startup. Adapt cloud polling to live MQTT connectivity.
- Enable the 22 equivalent controls, readings and events by default. Preserve user-disabled entities, existing IDs and device links. Keep the phone number write-only and expose the uptime timestamp in the boot_time attribute.
- Update English and Romanian setup text, diagnostics and upgrade tests.

## 0.2.0b2

- Remove MQTT device and entity registry checks. Subscribe using the existing paired serial.
- Use protocol-defined choices for routine controls. Optional metadata supplies firmware, backups and supported administrative choices.
- Gate direct MQTT on a validated snapshot, online status and live traffic. Ignore retained events after reload.
- Add a Direct MQTT status sensor and a RainMaker fallback for reported unlock transitions, alongside ring polling.
- Preserve existing devices, credentials, IDs and action safeguards. Test with neither MQTT nor a manufacturer device, with discovery disabled, and after manufacturer discovery removal.

## 0.2.0b1

- Reuse the official Emblyx MQTT discovery device on Home Assistant. Pair by exact serial, support late discovery and reconnect after MQTT or Native reload.
- Add live ring and unlock reports, battery charging, device firmware, active mode, ChatBot selection, optional advanced settings and a preferred unlock route indicator.
- Prefer MQTT with HTTP and RainMaker fallback for supported commands. Keep independent health indicators and prior command safeguards. Prevent an uncertain publish from leading to another send.
- Preserve Native unique IDs, padded RainMaker select values, existing button presentation, saved local settings and refresh tokens. Add a RainMaker opt-out and an independent MQTT switch.
- Recognize the new standby status and keep MQTT state separate from WebAPI probe failures. Add MQTT readiness and route attributes to the existing unlock button.
- Add English and Romanian translations, anonymized discovery data, a b9 upgrade test and isolated broker tests on Home Assistant 2026.12.4.
