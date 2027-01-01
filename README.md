# Emblyx Native

[![HACS](https://github.com/Kosztyk/emblyx_native/actions/workflows/hacs.yml/badge.svg)](https://github.com/Kosztyk/emblyx_native/actions/workflows/hacs.yml)
[![Hassfest](https://github.com/Kosztyk/emblyx_native/actions/workflows/hassfest.yml/badge.svg)](https://github.com/Kosztyk/emblyx_native/actions/workflows/hassfest.yml)
[![Tests](https://github.com/Kosztyk/emblyx_native/actions/workflows/tests.yml/badge.svg)](https://github.com/Kosztyk/emblyx_native/actions/workflows/tests.yml)

Receive doorbell events, see the battery level and control your Emblyx Smart Intercom from one Home Assistant device. This community integration works with **MQTT alone**, **ESP RainMaker alone**, **the local web API alone**, or a combination of the three. The setup screens are available in English and Romanian.

**For local events without add-ons**, choose the built-in MQTT broker. It needs no Mosquitto, Home Assistant MQTT integration, separate MQTT device or cloud account in Native. The intercom itself must send MQTT messages. If you already run a broker, Native can use it directly.

[Install](#installation) · [Choose a connection](#choose-your-connections) · [Set up the intercom](#mqtt-on-the-intercom) · [Every field](#what-to-enter-in-each-home-assistant-field) · [Fallback and battery](#connection-priority-and-battery-use) · [Entities](#sensors-events-and-controls) · [Troubleshooting](#troubleshooting)

## Installation

You need a working, paired Emblyx Smart Intercom and Home Assistant. Set up and calibrate the intercom with its own tools first. The reference setup uses firmware **3.9.19** and Home Assistant Core **2026.12.4**. Other firmware may expose fewer functions. Local access requires Home Assistant and the intercom to be able to reach each other on your network.

### HACS

1. Open **HACS** in Home Assistant and search for **Emblyx Native**.
2. If the result is missing, open **HACS → ⋮ → Custom repositories**. Paste `https://github.com/Kosztyk/emblyx_native`, select **Integration** and choose **Add**. Search again.
3. Open **Emblyx Native**, choose **Download**, select the stable release and download it. Restart Home Assistant.
4. Go to **Settings → Devices & services → Add integration**. Search for **Emblyx Native** and [choose your starting connection](#choose-your-connections). There is no YAML configuration.

### Manual installation

1. Open [Releases](https://github.com/Kosztyk/emblyx_native/releases/latest) and download **Source code (zip)**. Extract the archive.
2. Open the extracted folder, then `custom_components`. Copy the entire `emblyx_native` folder into your Home Assistant configuration directory under `custom_components`. Create that parent directory if necessary.
3. Check that the manifest is at `/config/custom_components/emblyx_native/manifest.json`. The same folder must contain `brand`, `frontend` and `translations`. Avoid an extra repository or version folder between those directories.
4. Restart Home Assistant, then follow step 4 above.

### Upgrade an existing Native installation

Back up Home Assistant first. Update through HACS or replace the entire component folder manually, with the old copy stored outside `custom_components`. **Keep your existing integration entry.** Restart Core and refresh the browser or reopen the app. An existing 0.2.0 or b8 setup keeps its serial, broker, port, logins, profile and entity IDs. Wait for the intercom to reconnect. Use **Connect** on the intercom if necessary.

If you also have the manufacturer's entries under **MQTT**, they have separate entity IDs. Move any dashboard cards or automations that use those IDs to the corresponding Native entities before disabling the older device. Other devices may still need Mosquitto.

## Choose your connections

**Start with RainMaker if you might want cloud backup.** The cloud account is linked during initial setup only. You can add MQTT or local web access to that same entry later. Create just one Native entry per physical intercom.

| Desired setup | Choose when adding Emblyx Native | Next step |
| --- | --- | --- |
| MQTT only, no separate broker | **Built-in MQTT broker (no add-on)** | [Create the dedicated listener](#built-in-broker) first, then connect the intercom. |
| MQTT only, existing broker | **External MQTT broker (Mosquitto)** | [Connect the intercom first](#external-broker), then run discovery in Native. |
| Cloud only | **RainMaker cloud with optional local access** | Sign in, choose the intercom, skip local access, then open **Configure → MQTT connection → Off**. |
| Local web API only | **Intercom web dashboard** | Enter the intercom's web address and login. Leave the MQTT serial blank and set **MQTT connection → Off** in Configure. Local-only access supports battery checks and authorized commands. It provides no live ring events. |
| MQTT + local web API | Either MQTT option | After MQTT setup, select **Configure → Change the local web connection** and enter the intercom's web details. |
| Cloud + local web API | **RainMaker cloud with optional local access** | Fill out **Add local access**. In Configure, turn MQTT off. |
| MQTT + cloud, with or without local web API | **RainMaker cloud with optional local access** | Add or skip local access, then choose the broker in **Configure**. Follow the [combined setup](#combined-setup) below. |

### Built-in broker

1. Find the intercom's 12-character hexadecimal identifier. An existing MQTT topic such as `emblyx/A1B2C3D4E5F6/state` contains the ID between the first two slashes. If you already use RainMaker, starting with that account lets Native obtain the ID for you.
2. In Native, enter the serial if asked, select **Eco**, and enter Home Assistant's LAN IPv4 address. Use **1884** if free, keep the username **emblyx** and create a unique password. Save it for the next step. Leave **Allowed intercom IP** empty unless you reserved an address for the intercom.
3. Review the confirmation, check **Start the built-in broker on this private network** and submit. **Listening for intercom** means the server is ready for the intercom to sign in.
4. Complete [MQTT on the intercom](#mqtt-on-the-intercom) using the built-in column.

The listener serves one paired intercom per address and port. It implements the device's MQTT 3.1.1 messages, with no general message relay or persistent sessions. Use a different free port for another intercom. The LAN address must be available to the Home Assistant process. On Home Assistant Container, host networking simplifies this. Allow the chosen TCP port from the intercom on your LAN only.

### External broker

1. Prepare an MQTT 3.1.1 broker such as Mosquitto. Give the intercom its own broker login. Ensure both the intercom and Home Assistant can reach the same server.
2. Complete [MQTT on the intercom](#mqtt-on-the-intercom) using the external column. Wait for **Connected**.
3. In Native, choose automatic Supervisor detection or enter the broker's address and credentials. See [external broker fields](#external-mqtt-broker-mosquitto). Select your intercom from the scan results. If the scan is empty, press **Connect** on the intercom during the scan.
4. If Home Assistant also has its standard MQTT integration enabled, it may discover a second device. Native reads the messages itself and does not rely on that device.

<details>
<summary>Topic permissions for a restricted broker account</summary>

Native's five-second scan subscribes to `emblyx/+/state` and `homeassistant/device/+/config`. Normal operation reads `emblyx/<SERIAL>/status`, `emblyx/<SERIAL>/state`, `emblyx/<SERIAL>/event/ring`, `emblyx/<SERIAL>/event/door` and `homeassistant/device/emblyx_<SERIAL>/config`. Replace `<SERIAL>` with your own ID. Permit Native to publish the required `emblyx/<SERIAL>/<control>/set` commands. The device needs the corresponding publish and subscribe permissions in the opposite direction. Restrict command publishing to trusted accounts. A missing discovery announcement can leave calibration, restore and reset choices unavailable.

</details>

### Combined setup

1. Sign in to **RainMaker cloud with optional local access** with the RainMaker Classic account that owns or has access to the intercom. Choose the correct unit. For all three connections enter the intercom's web details on the next screen. For MQTT + cloud only, leave this screen blank.
2. Open **Settings → Devices & services → Emblyx Native → Configure**. Choose **Built-in broker (no add-on)** or **External broker (Mosquitto)**. If **External** is already selected, tick **Change settings for the current MQTT connection** to enter a manual server.
3. Keep **Use RainMaker cloud as a backup** on. For the fewest scheduled requests, choose **Eco** and tick **Pause cloud checks while MQTT is connected**. Finish the broker steps above. Native reuses the RainMaker device ID.
4. Check **Preferred unlock route** on the device. When MQTT is ready, the route should be **MQTT**, the cloud backup should be paused and the local API should be on demand in this setup.

Verify that the cloud entry, serial and web address all belong to **the same intercom**. A successful local setup checks a battery response. It cannot verify the identity of the door.

## MQTT on the intercom

Skip this section if you use cloud or local web access alone. Open the intercom's **Web Dashboard → Smart Home**. These are the fields shown in the [Emblyx Smart Intercom manual, section 6.6, pages 34–35](https://public.emblyx.com/products/intercom/manuals/user-manual.pdf#page=34). Use the settings for the broker you selected in Native.

| Intercom field | Built-in broker example | External broker example |
| --- | --- | --- |
| **Enable Home Assistant** | On | On |
| **MQTT Address** | Home Assistant's LAN IP, e.g. `192.168.1.10` | Broker IP or hostname, e.g. `192.168.1.30`. For a Mosquitto app on Home Assistant, use the Home Assistant LAN IP. |
| **MQTT Port** | `1884` by default in Native. Change the intercom's default `1883` to match. | Usually `1883`. Use the listener configured for the intercom. |
| **User Name** | The dedicated name you chose in Native, usually `emblyx` | The intercom's account on the external broker |
| **User Password** | The password you just created in Native | The password for the intercom's broker account |
| **Connect** | Press after saving Native's listener settings | Press before scanning in Native |
| **Status** | Wait for **Connected** | Wait for **Connected** |

Enter just the server address. The web interface port `8123` is for the Home Assistant UI. The MQTT port goes in its own box. Use a dedicated MQTT password, separate from the dashboard, Home Assistant and RainMaker logins.

**Verify without opening the door.** In Home Assistant, look for **Direct MQTT status → Connected directly**, a current battery reading and an increasing **MQTT messages received** counter. To check a normal ring event, use the intercom in **Manual Unlock** mode and observe **Doorbell** when someone rings. Check existing automations before testing.

## What to enter in each Home Assistant field

Follow the section for your chosen connection. The same field can appear during setup and later under **Settings → Devices & services → Emblyx Native → Configure**. Existing entries show your saved choices. The defaults below apply to new entries.

For the examples, Home Assistant runs at `192.168.1.10`, the intercom is at `192.168.1.20`, and a separate MQTT server runs at `192.168.1.30`. Replace these examples with your own addresses. You can find them in your router’s connected devices list. Reserve the addresses in your router if they might change.

### Built-in MQTT broker (no add-on)

Use this when you want Home Assistant to receive messages directly from the intercom. Create a dedicated login here and copy it to the intercom after saving.

| Field | What to enter |
| --- | --- |
| **Intercom serial number** | Required on first setup. Enter the 12 characters of the Emblyx serial, using digits and letters A–F without spaces or separators. For example, `A1B2C3D4E5F6`. When adding MQTT to an existing RainMaker entry, Native uses the paired serial automatically. |
| **Battery and updates** | Required on first setup. Keep **Eco** for the least frequent local checks. See the profile choices below. |
| **Home Assistant IP address** | Required. Enter the private IPv4 address Home Assistant can listen on and the intercom can reach. If you open Home Assistant at `http://192.168.1.10:8123`, enter only `192.168.1.10`. Check any suggested address, especially if your server has multiple network connections. |
| **MQTT port** | Required. Keep `1884` if free. Otherwise choose a free TCP port from `1024` to `65535`. Use a separate port for each intercom on the same address. Enter the same number on the intercom. |
| **MQTT username** | Required. Keep `emblyx` or create a name of 1–32 English letters, digits, dots, underscores or hyphens. This account is just for the built-in broker. |
| **MQTT password (12–64 chars)** | Required on first setup. Generate a unique password with 12–64 printable ASCII characters and no spaces. Save it in your password manager for the intercom. When editing, leave blank to keep it only if the paired serial, Home Assistant IP, port and username stay the same. |
| **Allowed intercom IP (optional)** | Leave blank if the intercom’s address may change. If it has a fixed private IPv4 address, enter that address, e.g. `192.168.1.20`, to reject connections from other addresses. |
| **Start the built-in broker on this private network** | Required on the confirmation screen. Check the last six serial characters, server address, port and username. Tick the box and save before pressing **Connect** on the intercom. |

The built-in connection uses unencrypted MQTT. Keep it on a trusted private network and never forward its port to the internet.

### External MQTT broker (Mosquitto)

Connect the intercom to the external broker **before** starting discovery. Native and the intercom must reach the same broker. They may use different broker accounts with the appropriate permissions.

**Automatic detection** works when Home Assistant Supervisor advertises a broker. Leave the address, username and password blank, keep port `1883` and leave encryption unchecked. Native uses the settings advertised by Supervisor and prefers the official Mosquitto app. For a separate server or a system without Supervisor, use manual setup.

| Field | What to enter |
| --- | --- |
| **External MQTT broker address** | Required for manual setup. Enter the broker IP or hostname, e.g. `192.168.1.30` or `mqtt.home.lan`. Omit the protocol, port and path. |
| **External MQTT broker port** | The broker’s listening port, from `1` to `65535`. The default is `1883`. If using TLS, enter the actual TLS port configured on the broker. |
| **Use an encrypted connection to the external broker** | Off by default. Enable when the broker accepts TLS on the selected port and Home Assistant trusts its certificate. Use the hostname or IP covered by that certificate. This controls the connection from Native to the broker. |
| **External broker username** | Enter the account the broker administrator created for Native if login is required. The account needs to read Emblyx messages and publish commands for your intercom. |
| **External broker password** | Enter the password for that broker account. A password requires a username. When editing, leave blank to reuse the saved password only if the address, port, encryption setting and username are unchanged. |
| **Battery and updates** | Required during initial setup. Defaults to **Eco**. |
| **Intercom serial number** | Required when a list appears. Select your intercom from the devices detected during the five-second scan. If it is missing, wake or reconnect the intercom and retry. |
| **Find the intercom on this external broker** | Optional in Configure, off by default. Run a fresh scan. A local web entry can choose a discovered serial. An MQTT or RainMaker entry checks for its existing serial. |
| **Forget this broker and use automatic detection** | Optional when a manual broker is saved. Tick to remove its saved address and login and switch to Supervisor detection. Leave the password blank. |

### RainMaker cloud with optional local access

Choose this starting option if you want RainMaker now or as a future backup. You can add MQTT and local access to a RainMaker entry. Entries created through MQTT or the web dashboard have no option to add a RainMaker account later.

| Field | What to enter |
| --- | --- |
| **RainMaker email address** | Required. Use the email address of the RainMaker Classic account that already lists your Emblyx intercom. |
| **RainMaker password** | Required. Enter that account’s password. Native saves a refresh token after login. If Home Assistant asks you to sign in again, use the same two fields with an account that still has access to this intercom. |
| **Intercom serial number** | Required during initial setup. Choose your intercom by name and the last six characters of its ID. Reauthentication keeps the original device. |

On **Add local access (optional)**, leave all fields blank and boxes unchecked to skip local access. For cloud alone, also select **MQTT connection → Off** in Configure. Otherwise Native can try to find an external broker automatically.

### Intercom web dashboard and local API

Use the details you enter when opening the intercom’s own dashboard in a browser. Native checks a battery reading during setup, so wake the intercom if it is asleep.

| Field | What to enter |
| --- | --- |
| **Intercom IP or hostname** | Required for local access. Enter the intercom’s private address, e.g. `192.168.1.20`, a unique local IPv6 address, or `emblyx-intercom.local` if Home Assistant can resolve it. Omit the protocol, port and path. For entries created through **Intercom web dashboard**, the address is fixed after setup. |
| **Use HTTPS for the intercom web dashboard** | Off by default, which selects HTTP. Enable only when the intercom serves HTTPS with a certificate Home Assistant trusts for this address. |
| **Dashboard username** | Enter the intercom’s web login if it requires one. Leave both login fields blank for a dashboard that needs no sign-in. |
| **Dashboard password** | Enter the password for that dashboard user. When editing, leave blank to keep it only if the address, HTTPS setting and username are unchanged. |
| **Remove saved dashboard login** | Optional in Configure when a login exists. Tick this and leave the password blank to erase both saved login fields. To remove optional local access entirely, also clear the intercom address and keep another connection enabled. |
| **Allow unencrypted or unauthenticated local access** | Off by default. Required to send credentials over HTTP or issue commands without authenticated HTTPS. Without this permission, a dashboard that allows anonymous access can still supply readings. HTTP can expose passwords and commands. Enable only on a trusted network. |

If **Confirm local access** appears after a change, verify the displayed address before ticking **Allow unencrypted or unauthenticated local access** again. Leaving it unchecked returns to the options screen.

### Configure an existing entry

| Field | What to choose |
| --- | --- |
| **MQTT connection** | Choose **Built-in broker (no add-on)**, **External broker (Mosquitto)** or **Off**. Switching brokers opens the relevant setup screen automatically. Keep at least one usable connection. |
| **Battery and updates** | **Eco** is the default. Local checks are on demand while MQTT or cloud is available. **Balanced** schedules them every 30 minutes and **Performance** every 2 minutes. When both higher-priority routes are unavailable, local backup intervals start at 5, 2 and 1 minute respectively, if local access is configured and permitted. |
| **Use RainMaker cloud as a backup** | Only for RainMaker entries, on by default. Leave on for cloud access. Turning it off keeps the saved login and requires another route. |
| **Pause cloud checks while MQTT is connected** | Only for RainMaker entries, off by default. Tick to stop scheduled cloud checks while MQTT is healthy. Native still makes an initial cloud check at startup and resumes checks if MQTT stops responding. |
| **Intercom serial number (MQTT)** | Only for entries created through the web dashboard. Enter the 12 hexadecimal characters of the same intercom to enable the built-in broker. For an external broker you can use the scan instead. Leave blank for local access alone and choose **Off** for MQTT. |
| **Change settings for the current MQTT connection** | Off by default. Tick to edit the current broker’s address, port or login. This appears when MQTT is enabled. |
| **Change the local web connection** | Off by default. Tick to add or edit the intercom’s dashboard connection. If both edits are selected, the web dashboard screen opens first. |

To change only the polling profile, leave both **Change** boxes unchecked. Saving reloads the entry, so the intercom may take a little time to reconnect.

## Connection priority and battery use

Native prefers **MQTT → RainMaker → local HTTP or HTTPS**. Disabled or unconfigured connections are skipped. A single connection works by itself, with only the features that connection provides.

1. **MQTT** pushes updates as they happen. Native checks the broker connection, device availability and freshness separately. A disconnect or offline report releases MQTT priority immediately. An active intercom needs a complete report at least every 12 minutes. An idle intercom can report less often, as described below.
2. **RainMaker** gets an immediate check when MQTT drops and normally polls every 15 seconds while acting as the backup. Cloud-only setups use this interval too. A failed, expired, offline or timed-out reading lets the local backup take over. Each complete cloud read has a 15-second timeout.
3. **Local API** checks the battery automatically if neither higher-priority connection works. The first automatic fallback allows a brief interruption of five seconds, up to 20 seconds at startup, and lets an in-progress cloud check finish. This also applies when local access is the only connection. A recent successful local check counts toward the interval. Automatic checks reuse IP readings for up to an hour. **Test local API** explicitly requests both readings.

Recovery restores the normal schedule. When MQTT returns, Native waits for valid current state and a usable command channel before restoring priority. On a built-in broker it can verify the unlock subscription. A live doorbell event can already arrive during that wait.

| Battery and updates | Cloud while MQTT is healthy, pause off | Cloud while MQTT is unavailable | Local while either works | Local backup interval |
| --- | --- | --- | --- | --- |
| Eco (default) | 5 min | 15 s | On demand | 5 min |
| Balanced | 1 min | 15 s | 30 min | 2 min |
| Performance | 15 s | 15 s | 2 min | 1 min |

**For the fewest routine requests with backup enabled**, use Eco and turn on **Pause cloud checks while MQTT is connected**. This stops scheduled RainMaker polling during healthy MQTT in every profile. An initial cloud read loads capabilities, and requests in progress can finish. Balanced and Performance also check the web API at startup. Check the three communications counters once connected. With Eco and cloud checks paused, MQTT messages can increase while both request totals hold steady. These counters measure traffic. Actual battery life also depends on firmware, signal, calls and the intercom's power settings.

Repeated failed backup reads gradually slow down. RainMaker waits 15, 30, 60, 120, 240 and then 300 seconds. Local backup doubles its interval up to 30 minutes. Successful checks reset the delay. Automatic checks respect Home Assistant polling preferences and local access permission.

### When the intercom is asleep

An intercom in standby may send a short online message about every ten minutes and send full readings much less often. Native starts with a 12-minute timeout. After two measured intervals it allows 25% extra time over the median of up to five recent intervals, within a 12–20 minute range. This happens automatically. See **Direct MQTT status** for the measured interval, current timeout, and last full reading.

Only a complete live standby report with charging, ring and door signals all off can start this policy. Only live online messages from the same intercom can extend it. A heartbeat never changes the reported battery value or the time of the last full reading. Saved messages, doorbell events and network keepalives cannot extend it. An expired or disconnected session needs a new full reading to restore MQTT priority.

After **one hour** without a full reading, Native switches to a backup even if the intercom is still sending heartbeats. If RainMaker also confirms quiet standby, cloud checks use the profile's slower rate (Eco every 5 minutes, Balanced every minute, Performance every 15 seconds). Missed heartbeats or a disconnect trigger an immediate check and restore normal fallback polling. If there is no backup, live readings can become unavailable until a new full report arrives.

During a change of connection, Home Assistant keeps shared readings on screen for up to three seconds while waiting for the first cloud response. The battery display can wait up to eight seconds for the first automatic local check. Connection indicators and routing react immediately. These short waits never grant permission to send a command.

### What happens when you press a button

The integration chooses a route that supports the command and checks permissions. Local web commands require authenticated HTTPS or explicit consent for less secure local access. A command has a single 10-second submission deadline covering connection, authentication, queueing and preflight checks. Native suppresses duplicate unlock requests, never retains an MQTT command and never replays an uncertain write over another route. A timely request can still receive a late response.

**Published** means the command was submitted. It does not confirm that the latch moved. Check the door before trying again. Restrict access to the unlock and configuration controls to trusted users.

## Sensors, events and controls

Open **Settings → Devices & services → Emblyx Native** and select your intercom. A device with all three connections and the built-in broker can expose **42 entities**, including hidden diagnostics. The exact list depends on your firmware, the features the intercom reports and the connections you enable. MQTT entities can appear after the first live message.

In the tables, **MQTT** covers both broker options, **Cloud** means ESP RainMaker and **Local** means the intercom's HTTP or HTTPS API. Home Assistant may add the device name to the labels below.

### Readings and events

| Entity | Source | What it tells you |
| --- | --- | --- |
| Battery level, Battery voltage | MQTT, Cloud, Local | Percentage and volts. Use these for dashboards and low-battery alerts. Check `stale` if an older value is being shown during a temporary outage. |
| Battery charging | MQTT | Whether the intercom reports that it is charging. |
| System status | MQTT, Cloud | The intercom's own operating or power-saving status. |
| System uptime | MQTT, Cloud | Time since the intercom restarted. With a fresh MQTT boot time, Home Assistant updates the duration locally each minute. Cloud updates use the reported duration. |
| Firmware version, Dashboard link | MQTT, Cloud | Installed firmware and the address of the intercom's web dashboard, when supplied. |
| Local IP address | MQTT, Local | The intercom's address. The `source` attribute identifies a current HTTP response, the MQTT dashboard address or a cached HTTP reading. Displaying it never changes the saved connection. |
| Ring status, Door signal | MQTT, Cloud | Current on/off signals reported by the intercom. A door signal cannot confirm the physical door position. |
| Doorbell, Door unlock event | MQTT, Cloud | The last reported ring or unlock. The event types are `ring` and `open`. The `source` attribute shows `mqtt` or `rainmaker_poll`. |

For a doorbell notification, use **Doorbell**. MQTT delivers live events and ignores retained replays. Cloud polling only detects a ring when one reading is off and the next is on. A brief ring can be missed. Pressing **Unlock door** does not generate a **Door unlock event** by itself. An event can show **Unknown** until the first report.

### Buttons and settings

| Entity | Connection | How to use it |
| --- | --- | --- |
| Unlock door | MQTT, Cloud, Local | Request one door release. Check the actual door if the result is uncertain. |
| Staircase light | MQTT, Cloud, Local | Request the light on systems that support it. If unavailable, check **Staircase light availability** under **Preferred unlock route**. |
| Emblyx restart | MQTT, Local | Restart the intercom. Expect a temporary disconnect. |
| Test local API | Local | Read the battery and IP address once. Check Home Assistant notifications for the result. |
| Operation mode | MQTT, Cloud, Local | Choose **Manual Unlock**, **Auto Unlock** or **Disabled** when available. Choose **Manual Unlock** if you want to decide when to release the door. |
| Alert level | MQTT, Cloud, Local | Choose **Disabled**, **Emblyx Only**, **Phone Only** or **Emblyx + Phone**. |
| Active mode | MQTT | Set the intercom's own power preference to **More Active**, **Balanced** or **More Battery**. Home Assistant's **Battery and updates** profile is a separate setting. |
| ChatBot platform | MQTT | Choose **Disabled**, **WhatsApp**, **Telegram** or **SMS**. |
| Set phone number | MQTT | Enter `+` followed by 7–15 digits, starting with the country code, without spaces. This field is write-only. Home Assistant cannot display the saved number. |
| Intercom configuration, Door unlock command | MQTT | Check whether calibration and the unlock command are configured. **Clear Data** erases the corresponding learned data. |
| Restore backup, Reset options | MQTT | Restore a backup advertised by the device or reset the selected data. These actions can replace settings, erase calibration or disconnect the device. |

Local-only setups can send **Operation mode** and **Alert level** changes. Reading the current selection requires MQTT or Cloud, so **Unknown** is expected with Local alone. Administrative choices depend on the intercom's MQTT discovery information. Only select a restore, clear or reset option when you intend to apply it.

### Connection diagnostics

| Entity | What to check |
| --- | --- |
| Preferred unlock route | The first available route for an unlock request. Expand its attributes to see **Active communication**, **Connection health**, **Last complete device update**, **Cloud backup**, **Local HTTP backup**, **Last fallback reason**, **Last command result** and **Staircase light availability**. The update time tracks full MQTT or Cloud readings. The last fallback reason remains visible after recovery. |
| Built-in MQTT broker | The listener is running. Check `device_authenticated` and `unlock_subscribed` to see whether the intercom has signed in and subscribed to unlock commands. Only present with the built-in broker. |
| Direct MQTT status | **Listening for intercom** means the built-in broker is waiting. **Connected directly** means the device is online and its data is current. Only the built-in broker can verify the intercom's command subscriptions. With the built-in broker, check the last rejection or disconnect reason if pairing fails. |
| MQTT connectivity | Shows the connection to the online intercom. Check **MQTT readings current** and **MQTT ready for commands** separately. A connection can remain open after the reading expires. Check **Direct MQTT status** for the timeout and standby behavior. |
| Cloud connectivity | RainMaker's report of the intercom's connection. While checks are paused, this shows the last known status. Check **Last successful cloud check** for its age. |
| Local API status, Local API connectivity | **On demand** means scheduled checks are idle. Connectivity can be **Unknown** until the next test. **Local checks** shows when automatic HTTP backup is active. |
| Local battery level, Local battery voltage | HTTP-only readings. They may be unavailable until a local check succeeds. Use the main battery sensors for normal monitoring. |
| MQTT messages received, RainMaker requests, Local HTTP requests | Each configured connection has its own counter and **Counting since** timestamp. MQTT counts incoming publications, including retained messages. Cloud and Local count request attempts, including retries. Totals restart when the integration reloads or Home Assistant restarts. |

**Last known values.** Firmware version, Intercom configuration, Door unlock configuration and ChatBot platform keep their last verified readings during fallback. Look for `last_known`, `stale` and `source` on these read-only sensors. The values stay in memory until the integration reloads or Home Assistant restarts. A cached value cannot enable a setting, unlock a door or trigger an event.

**Hidden entities.** Native hides five read-only sensors while equivalent controls are usable and visible — **ChatBot platform**, **Intercom configuration**, **Door unlock configuration**, **Restore backup status** and **Reset options status**. Idle local checks also hide the HTTP-only battery and connectivity diagnostics, and the IP sensor when it has no address. Existing entity IDs remain available to automations. To show a hidden sensor, go to **Settings → Devices & services → Entities**, include hidden entities in the filter and enable visibility in its settings.

## Troubleshooting

| What you see | What to check |
| --- | --- |
| Emblyx Native is missing after installation | Confirm the manifest path, restart Core and refresh the browser. Review **Settings → System → Logs** for `emblyx_native`. |
| Listening for intercom | Check **Enable Home Assistant** in Smart Home, compare the broker address, port and login, then press **Connect**. A Core restart or integration reload disconnects the built-in broker briefly. |
| Port in use or listener unavailable | Another service may own the port, or the IP may not be assigned to Home Assistant. Choose a free port on both sides. A busy listener retries every 30 seconds. |
| Intercom address rejected | Compare the optional allowed IP with the intercom's current DHCP reservation. |
| Login or TLS error | Use the correct broker account and port. For external TLS, check the certificate name and trust chain. |
| No intercom during external discovery | Check broker permissions and reconnect the intercom during the scan. Native waits for a valid state or metadata announcement. |
| Waiting for a live message or subscription | A stored announcement alone cannot confirm a live intercom. Check the serial and the device's connection. On the built-in broker check **Direct MQTT status** for authentication and subscription details. |
| MQTT readings have expired | Check the time of the last complete MQTT reading and the interval between messages. A new complete reading restores normal operation when the command channel is ready. |
| Cloud is connected but paused | The sensor shows the last known successful connection. Check its timestamp. This is expected with cloud pause enabled and fresh MQTT. |
| Local API on demand or hidden HTTP sensors unavailable | Use the main battery sensors. To verify the web address and login once, wake the intercom and press **Test local API**. This performs reads only. |
| Staircase light unavailable | Read **Staircase light availability**. The device may report the control offline, or the built-in broker may be waiting for a subscription. Check that the intercom system supports this function. |
| Duplicate devices | Home Assistant MQTT discovery and Native can coexist on an external broker. Choose the Native entities for new automations. Check dependencies before removing an old device. |

### Security, interface and support

The built-in broker accepts unencrypted MQTT on a private IPv4 address. It stores a salted password verifier. Use a unique password and keep the listener and web API off the public internet. Protect Home Assistant backups, which can contain tokens and saved external or web logins. Use an external broker with TLS where supported. The TLS setting in Native covers its own connection to that broker.

Native loads a small frontend module to style its four buttons on the standard Home Assistant device page. The module hooks Home Assistant's row and card update methods and limits styling to Emblyx controls. Home Assistant handles the actual button actions. Frontend changes can affect this appearance independently of connectivity.

For help, [open an issue](https://github.com/Kosztyk/emblyx_native/issues) with your Home Assistant version, firmware, connection type, profile and relevant log lines. Review diagnostics before sharing. Omit serials, addresses, tokens, passwords, phone numbers and raw MQTT payloads.

See the [changelog](CHANGELOG.md) and [test guide](TESTING.md). The integration code and documentation are available under the [MIT license](LICENSE). Product names and marks belong to their respective owners. This independent project is unaffiliated with Emblyx, Espressif or Home Assistant.
