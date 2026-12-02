export function onUnmount(signal: AbortSignal, cleanup: () => void) {
  if (signal.aborted) cleanup();
  else signal.addEventListener('abort', cleanup, { once: true });
}

export function observeIntersection(
  element: Element,
  signal: AbortSignal,
  onChange: (intersecting: boolean) => void,
  options?: IntersectionObserverInit,
) {
  const observer = new IntersectionObserver(([entry]) => {
    if (entry && !signal.aborted) onChange(entry.isIntersecting);
  }, options);
  const stop = () => {
    observer.disconnect();
    observer.takeRecords();
    signal.removeEventListener('abort', stop);
  };
  observer.observe(element);
  onUnmount(signal, stop);
  return stop;
}

export function onFirstIntersection(
  element: Element,
  signal: AbortSignal,
  run: () => void,
  options?: IntersectionObserverInit,
) {
  const stop = observeIntersection(
    element,
    signal,
    (intersecting) => {
      if (!intersecting) return;
      stop();
      run();
    },
    options,
  );
}
