// Soft press and release sounds for the console's controls, and a few cues
// for moments that matter (arming click trading, an order sent). Off in
// Settings. The sounds ship with the console (public/sounds), so nothing is
// fetched from elsewhere and the desktop app works offline.

import ButtonSounds from "button-sounds";
import { state } from "./store.ts";

/** The sounds the console uses; each is a file in public/sounds. */
export type SoundName = "uhk-soft" | "tonal-on" | "tonal-off" | "lock-open" | "lock-closed";
const NAMES: SoundName[] = ["uhk-soft", "tonal-on", "tonal-off", "lock-open", "lock-closed"];

const VOLUME = 0.32;
/** A little pitch spread, so repeated presses do not sound mechanical. */
const PITCH = 0.04;

/** What sounds when pressed: buttons, tabs, switches, boxes and navigation links. */
const PRESSABLE = [
  "button:not(:disabled)",
  "[role='tab']",
  "[role='switch']",
  "[role='menuitem']",
  "[role='option']",
  "input[type='checkbox']:not(:disabled)",
  "input[type='radio']:not(:disabled)",
  "a.sidenav__link",
].join(",");

function rate(): number {
  return 1 - PITCH + Math.random() * PITCH * 2;
}

export function soundsOn(): boolean {
  return state.prefs.sounds;
}

/** Plays a cue now, if sounds are on. */
export function cue(name: SoundName): void {
  if (!soundsOn()) return;
  ButtonSounds.press(name, { volume: VOLUME, playbackRate: rate() });
}

/** A switch or box being pressed: the sound of the state it is about to take. */
function toggleSound(el: Element): SoundName | null {
  if (el instanceof HTMLInputElement && (el.type === "checkbox" || el.type === "radio")) return el.checked ? "tonal-off" : "tonal-on";
  if (el.getAttribute("role") === "switch") return el.getAttribute("aria-checked") === "true" ? "tonal-off" : "tonal-on";
  return null;
}

let loaded = false;
/** Fetches the sounds ahead of the first press (when sounds are turned on). */
export function preloadSounds() {
  if (loaded) return;
  loaded = true;
  for (const name of NAMES) ButtonSounds.load(name);
}

/** Wires the sounds to the whole document, once. Returns how to unwire them. */
export function initSounds(base = `${import.meta.env?.BASE_URL ?? "/"}sounds/`): () => void {
  ButtonSounds.setPath(base);
  if (soundsOn()) preloadSounds();
  let held: SoundName | null = null;
  const down = (event: PointerEvent) => {
    if (!soundsOn() || event.button !== 0) return;
    const el = (event.target as Element | null)?.closest?.(PRESSABLE);
    if (!el || el.closest("[data-silent]")) return;
    const toggle = toggleSound(el);
    if (toggle) {
      cue(toggle);
      return;
    }
    held = "uhk-soft";
    ButtonSounds.press(held, { volume: VOLUME, playbackRate: rate() });
  };
  const up = () => {
    if (!held) return;
    ButtonSounds.release(held, { volume: VOLUME * 0.8, playbackRate: rate() });
    held = null;
  };
  document.addEventListener("pointerdown", down, true);
  document.addEventListener("pointerup", up, true);
  document.addEventListener("pointercancel", up, true);
  return () => {
    document.removeEventListener("pointerdown", down, true);
    document.removeEventListener("pointerup", up, true);
    document.removeEventListener("pointercancel", up, true);
  };
}
