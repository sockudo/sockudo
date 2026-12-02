import { onFirstIntersection, onUnmount } from '../lifecycle';

export function hasWebGL2() {
  try {
    return !!document.createElement('canvas').getContext('webgl2');
  } catch {
    return false;
  }
}

export function loadScene<T>(
  target: Element,
  signal: AbortSignal,
  load: () => Promise<T>,
  mount: (module: T) => (() => void) | undefined,
  rootMargin?: string,
) {
  const start = async () => {
    try {
      const module = await load();
      if (signal.aborted || !target.isConnected) return;

      const cleanup = mount(module);
      if (cleanup) onUnmount(signal, cleanup);
    } catch (error) {
      console.warn('3d scene failed to load', error);
    }
  };

  if (rootMargin) onFirstIntersection(target, signal, () => void start(), { rootMargin });
  else void start();
}
