// Desktop notifications on and off, from the command menu or Settings: on
// asks the browser (or macOS) for permission first.

import type { ToastFn } from "../ds/index.ts";
import { isDesktop } from "../lib/desktop.ts";
import { setPref, state } from "../lib/store.ts";
import { enableNotifications } from "./tabSignal.ts";

export async function toggleNotifications(toast: ToastFn) {
  if (state.prefs.notify) {
    setPref("notify", false);
    toast("Notifications off", "info");
    return;
  }
  const granted = await enableNotifications();
  setPref("notify", granted);
  toast(granted
    ? `Notifications on: new critical alerts and a lost connection, while ${isDesktop ? "monte" : "this tab"} is not in front`
    : "The browser blocked notifications for this page; allow them in its site settings", granted ? "ok" : "error");
}
