/**
 * Emblyx Native 0.2.1 — icon buttons on the standard HA Devices page.
 *
 * Enhance the EXISTING ha-button; never replace its click handler or send an
 * action here. The original component owns availability, focus, confirmation
 * and button.press. Its Lit-managed label/comment nodes remain untouched.
 *
 * HA does not offer a public Devices-row customization API. This deliberately
 * small adapter uses the native row/card's Lit updated lifecycle, registry
 * metadata and ha-button's documented slots/CSS parts. An incompatible future
 * frontend falls back to its normal button instead of breaking device control.
 */
(() => {
  "use strict";

  const VERSION = "0.2.1";
  const KEY = Symbol.for("emblyx_native.device_buttons");
  const previous = globalThis[KEY];
  if (previous?.version === VERSION) return;
  previous?.dispose?.();

  const ROW = "hui-button-entity-row";
  const CARD = "ha-device-entities-card";
  const PAGE = "ha-config-device-page";
  const MARKER = "data-emblyx-device-action";
  const ACTIONS = Object.freeze({
    unlock: { icon: "mdi:lock-open-outline", en: "Unlock door", ro: "Deschide ușa" },
    restart: { icon: "mdi:power", en: "Restart Emblyx", ro: "Repornește Emblyx" },
    local_probe: { icon: "mdi:lan-connect", en: "Test local API", ro: "Testează API local" },
    light: { icon: "mdi:lightbulb", en: "Staircase light", ro: "Lumina scării" },
  });
  // Only while connected. The Lit controller removes a row on disconnect.
  const records = new Map();
  const waitedForButton = new WeakSet();
  const hooks = [];
  let active = true;
  let warned = false;

  const STYLE = `
    ha-button[${MARKER}] {
      display: inline-block;
      width: 44px;
      height: 44px;
      flex: 0 0 44px;
      margin: 0 !important;
      --ha-button-height: 44px;
      --ha-button-border-radius: 50%;
      --wa-form-control-padding-inline: 0px;
    }
    ha-button[${MARKER}]::part(base) {
      box-sizing: border-box;
      width: 44px;
      min-width: 44px;
      height: 44px;
      min-height: 44px;
      border-radius: 50%;
      padding: 0;
      gap: 0;
    }
    ha-button[${MARKER}]::part(label) { display: none; }
    ha-button[${MARKER}]::part(start) {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      margin: 0;
      padding: 0;
    }
    ha-button[${MARKER}] > ha-icon[data-emblyx-device-icon] {
      display: inline-flex;
      width: 24px;
      height: 24px;
      margin: 0;
      --mdc-icon-size: 24px;
    }
  `;

  // A URL check would also match dialogs. Require the actual Devices card/page
  // across their shadow roots, with the entity's real integration identity.
  function deviceContext(row) {
    let card;
    for (let node = row.parentNode; node; node = node.parentNode || node.host) {
      if (!card && node.localName === CARD) card = node;
      if (node.localName === PAGE) return card ? { card, page: node } : undefined;
    }
    return undefined;
  }

  function unavailableAction(entry, row) {
    // Older HA states may lack the action attribute during outages. Only use
    // registry information from the verified platform, never names or icons.
    if (entry.translation_key) return entry.translation_key;
    if (entry.unique_id?.endsWith("_restart")) return "restart";
    const last = records.get(row);
    if (last && entry.unique_id && last.uniqueId === entry.unique_id &&
        last.entityId === entry.entity_id && last.deviceId === entry.device_id &&
        last.configEntry === entry.config_entry_id) return last.action;
    return undefined;
  }

  function targetFor(row) {
    if (row.localName !== ROW || !row.isConnected || !row.addController || !row.removeController) return undefined;
    const context = deviceContext(row);
    if (!context) return undefined;
    const { card, page } = context;
    const entityId = row._config?.entity || row._stateObj?.entity_id;
    if (typeof entityId !== "string" || !entityId.startsWith("button.")) return undefined;
    const entry = card.entities?.find((item) => item.entity_id === entityId);
    if (entry?.platform !== "emblyx_native" || !entry.device_id) return undefined;
    if (page.deviceId && entry.device_id !== page.deviceId) return undefined;

    // Use the state this row rendered. The parent card can still hold an
    // earlier snapshot when a new row has just been inserted.
    const hass = row.hass || card.hass;
    const state = hass?.states?.[entityId] ||
      (row._stateObj?.entity_id === entityId ? row._stateObj : undefined);
    if (state?.entity_id !== entityId) return undefined;
    let action = state.attributes?.emblyx_native_action;
    if (action == null && state.state === "unavailable") {
      action = unavailableAction(entry, row);
    }
    if (typeof action !== "string" || !Object.hasOwn(ACTIONS, action)) return undefined;
    const definition = ACTIONS[action];
    const language = hass?.locale?.language || hass?.language || "en";
    const label = [state.attributes?.friendly_name, row._config?.name]
      .find((value) => typeof value === "string" && value.trim()) ||
      definition[language.startsWith("ro") ? "ro" : "en"];
    const button = row.shadowRoot?.querySelector("ha-button");
    if (!button || !compatibleButton(button, row)) return undefined;
    return { action, button, icon: definition.icon, label, entry };
  }

  function compatibleButton(button, row) {
    const root = button.shadowRoot;
    if ("accessibleLabel" in button &&
        root?.querySelector('button[part~="base"]') &&
        root.querySelector('[part~="label"]') &&
        root.querySelector('slot[name="start"]')) return true;
    // A row's first updated() can run before its child button renders. Wait
    // once, then keep the stock control if this HA version is incompatible.
    const ready = button.updateComplete;
    if (!waitedForButton.has(button) && ready?.then) {
      waitedForButton.add(button);
      ready.then(() => {
        if (active && row.isConnected) safelySync(row);
      }, () => { /* An error in the native button is not ours to retry. */ });
    }
    return false;
  }

  function setOwnedAttribute(record, name, value) {
    if (!record.original.has(name)) record.original.set(name, record.button.getAttribute(name));
    if (record.button.getAttribute(name) !== value) record.button.setAttribute(name, value);
    record.applied.set(name, value);
  }

  function restore(row) {
    const record = records.get(row);
    if (!record) return;
    records.delete(row);
    row.removeController(record.controller);
    record.icon.remove();
    record.style.remove();
    for (const [name, original] of record.original) {
      // Do not overwrite a newer attribute set independently by HA.
      if (record.button.getAttribute(name) !== record.applied.get(name)) continue;
      if (original === null) record.button.removeAttribute(name);
      else record.button.setAttribute(name, original);
    }
  }

  // Lit can reconnect a cached row without rendering it. Re-check the row
  // against the current module and its new ancestors after it reconnects.
  function disconnected(row) {
    restore(row);
    const once = {
      hostConnected() {
        queueMicrotask(() => {
          if (!row.isConnected || (globalThis[KEY] && !deviceContext(row))) return;
          row.removeController(once);
          globalThis[KEY]?.syncRow?.(row);
        });
      },
    };
    row.addController(once);
  }

  function syncRow(row) {
    const target = active && targetFor(row);
    let record = records.get(row);
    if (record && (!target || target.button !== record.button)) {
      restore(row);
      record = undefined;
    }
    if (!target) return;
    if (!record) {
      // A detached b5 row can escape the old module's document-wide disposal.
      // Clean only its own marked content before capturing the native attributes.
      if (target.button.hasAttribute(MARKER)) {
        row.shadowRoot.querySelectorAll("style[data-emblyx-device-style]").forEach(node => node.remove());
        target.button.querySelectorAll("ha-icon[data-emblyx-device-icon]").forEach(node => node.remove());
        target.button.removeAttribute(MARKER);
        if (target.button.getAttribute("appearance") === "filled") target.button.setAttribute("appearance", "plain");
        const label = target.button.getAttribute("accessible-label");
        for (const key of ["accessible-label", "aria-label", "title"]) {
          if (label && target.button.getAttribute(key) === label) target.button.removeAttribute(key);
        }
      }
      const style = document.createElement("style");
      style.setAttribute("data-emblyx-device-style", "");
      style.textContent = STYLE;
      const icon = document.createElement("ha-icon");
      icon.setAttribute("data-emblyx-device-icon", "");
      icon.setAttribute("slot", "start");
      icon.setAttribute("aria-hidden", "true");
      const controller = { hostDisconnected: () => disconnected(row) };
      record = { button: target.button, style, icon, controller, original: new Map(), applied: new Map() };
      records.set(row, record);
      row.addController(controller);
    }
    const { entry, action } = target;
    record.action = action;
    record.entityId = entry.entity_id;
    record.deviceId = entry.device_id;
    record.uniqueId = entry.unique_id;
    record.configEntry = entry.config_entry_id;
    // An HA re-render may recreate part of the DOM; only reinsert owned nodes.
    if (record.style.parentNode !== row.shadowRoot) row.shadowRoot.append(record.style);
    if (record.icon.parentNode !== target.button) target.button.append(record.icon);
    if (record.icon.getAttribute("icon") !== target.icon) record.icon.setAttribute("icon", target.icon);
    setOwnedAttribute(record, MARKER, target.action);
    setOwnedAttribute(record, "appearance", "filled");
    setOwnedAttribute(record, "accessible-label", target.label);
    setOwnedAttribute(record, "aria-label", target.label);
    setOwnedAttribute(record, "title", target.label);
  }

  function safelySync(row) {
    try {
      syncRow(row);
    } catch (error) {
      restore(row);
      if (!warned) {
        warned = true;
        console.warn("Emblyx: native Devices button enhancement unavailable; keeping standard controls.", error);
      }
    }
  }

  function scan(root) {
    if (!root?.querySelectorAll) return;
    for (const element of root.querySelectorAll("*")) {
      if (element.localName === CARD && !hasButtons(element.entities)) continue;
      if (element.localName === ROW) safelySync(element);
      else if (element.shadowRoot) scan(element.shadowRoot);
    }
  }

  function hasButtons(entries) {
    return Array.isArray(entries) && entries.some((entry) =>
      entry?.platform === "emblyx_native" &&
      typeof entry.entity_id === "string" && entry.entity_id.startsWith("button."));
  }

  // The row may skip an update when only the registry changes. Include
  // previously matching cards so a platform change restores native controls.
  function registryChanged(card, changed) {
    if (!changed?.has?.("entities")) return;
    if (hasButtons(card.entities) || hasButtons(changed.get("entities"))) scan(card.shadowRoot);
  }

  function installHook(tag, update) {
    return customElements.whenDefined(tag).then(() => {
      if (!active) return;
      const prototype = customElements.get(tag).prototype;
      const original = prototype.updated;
      const owned = Object.hasOwn(prototype, "updated");
      function updated(changed) {
        const result = original?.call(this, changed);
        if (active) update(this, changed);
        return result;
      }
      prototype.updated = updated;
      hooks.push({ prototype, original, owned, updated });
    });
  }

  globalThis[KEY] = {
    version: VERSION,
    syncRow: safelySync,
    refresh: () => scan(document),
    dispose: () => {
      if (!active) return;
      active = false;
      for (const row of records.keys()) restore(row);
      for (const hook of hooks) {
        if (hook.prototype.updated !== hook.updated) continue;
        if (hook.owned) hook.prototype.updated = hook.original;
        else delete hook.prototype.updated;
      }
      if (globalThis[KEY]?.version === VERSION) delete globalThis[KEY];
    },
  };
  // One initial pass if a device page was already rendered before module load.
  // Navigation and subsequent state changes go through the scoped hooks.
  Promise.all([installHook(ROW, safelySync), installHook(CARD, registryChanged)]).then(() => {
    if (active && customElements.get(PAGE) && location.pathname.includes("/config/devices/")) {
      scan(document);
    }
  });
})();
