// Numbers on screen that move to a new value instead of jumping to it.

import { useEffect, useRef, useState } from "react";
import { reducedMotion } from "./motion.ts";

/**
 * A number that moves to each new value instead of jumping there: a
 * critically damped spring, so it settles quickly and never overshoots a
 * limit it is being compared with. The first value is shown as is.
 */
export function useGlide(target: number | null): number | null {
  const [shown, setShown] = useState(target);
  const motion = useRef({ value: target, speed: 0, frame: 0 });
  useEffect(() => {
    const m = motion.current;
    cancelAnimationFrame(m.frame);
    if (target == null || m.value == null || reducedMotion()) {
      m.value = target;
      m.speed = 0;
      setShown(target);
      return;
    }
    const stiffness = 170;
    const damping = 2 * Math.sqrt(stiffness);
    let last = performance.now();
    const step = (now: number) => {
      const dt = Math.min(now - last, 32) / 1000;
      last = now;
      const value = m.value as number;
      m.speed += (stiffness * (target - value) - damping * m.speed) * dt;
      m.value = value + m.speed * dt;
      if (Math.abs(target - m.value) < Math.abs(target) * 1e-4 + 1e-6 && Math.abs(m.speed) < 1e-3) {
        m.value = target;
        m.speed = 0;
        setShown(target);
        return;
      }
      setShown(m.value);
      m.frame = requestAnimationFrame(step);
    };
    m.frame = requestAnimationFrame(step);
    return () => cancelAnimationFrame(m.frame);
  }, [target]);
  return shown;
}
