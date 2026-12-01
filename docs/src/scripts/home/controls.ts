const COPY_FEEDBACK_MS = 1600;

export function mountHomeControls(root: HTMLElement) {
  const controller = new AbortController();
  const { signal } = controller;
  const installBox = root.querySelector<HTMLElement>('[data-install]');
  if (installBox) mountInstallBox(installBox, signal);
  root.querySelectorAll<HTMLElement>('[data-tabs]').forEach((group) => mountTabs(group, signal));
  return () => controller.abort();
}

function mountInstallBox(box: HTMLElement, signal: AbortSignal) {
  const tabs = [...box.querySelectorAll<HTMLButtonElement>('[data-install-tab]')];
  const commands = [...box.querySelectorAll<HTMLElement>('[data-install-cmd]')];
  for (const tab of tabs) {
    tab.addEventListener(
      'click',
      () => {
        tabs.forEach((item) => item.setAttribute('aria-selected', String(item === tab)));
        commands.forEach((command) => (command.hidden = command.dataset.installCmd !== tab.dataset.installTab));
      },
      { signal },
    );
  }

  const copy = box.querySelector<HTMLButtonElement>('[data-install-copy]');
  if (!copy) return;
  let feedbackTimer = 0;
  signal.addEventListener('abort', () => clearTimeout(feedbackTimer), { once: true });
  copy.addEventListener(
    'click',
    async () => {
      const command = commands.find((item) => !item.hidden)?.textContent?.trim() ?? '';
      try {
        await navigator.clipboard.writeText(command);
        if (signal.aborted) return;
        copy.setAttribute('data-copied', '');
        clearTimeout(feedbackTimer);
        feedbackTimer = window.setTimeout(() => copy.removeAttribute('data-copied'), COPY_FEEDBACK_MS);
      } catch {
        // Keep the command selectable if the browser blocks clipboard access.
      }
    },
    { signal },
  );
}

function mountTabs(group: HTMLElement, signal: AbortSignal) {
  const tabs = [...group.querySelectorAll<HTMLButtonElement>('[data-tab]')];
  const panels = [...group.querySelectorAll<HTMLElement>('[data-panel]')];
  const ink = group.querySelector<HTMLElement>('.tab-ink');
  const placeInk = (tab: HTMLElement) => {
    if (!ink) return;
    ink.style.width = `${tab.offsetWidth}px`;
    ink.style.transform = `translateX(${tab.offsetLeft}px)`;
  };

  const selectedTab = tabs.find((tab) => tab.getAttribute('aria-selected') === 'true') ?? tabs[0];
  if (selectedTab) {
    requestAnimationFrame(() => {
      if (!signal.aborted) placeInk(selectedTab);
    });
  }

  for (const tab of tabs) {
    tab.addEventListener(
      'click',
      () => {
        tabs.forEach((item) => item.setAttribute('aria-selected', String(item === tab)));
        panels.forEach((panel) => (panel.hidden = panel.dataset.panel !== tab.dataset.tab));
        placeInk(tab);
      },
      { signal },
    );
  }
}
