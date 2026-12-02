import { onUnmount } from '../lifecycle';

const COPY_FEEDBACK_MS = 1600;
const TAB_SELECTOR = 'button[role="tab"][aria-controls]';

export function mountHomeControls(root: HTMLElement, signal: AbortSignal) {
  root.querySelectorAll<HTMLElement>('[data-tabs]').forEach((group) => mountTabs(group, signal));
}

function mountTabs(group: HTMLElement, signal: AbortSignal) {
  const panelFor = (tab: HTMLButtonElement) => {
    const panel = document.getElementById(tab.getAttribute('aria-controls') ?? '');
    return panel && group.contains(panel) ? panel : null;
  };
  let selectedTab = group.querySelector<HTMLButtonElement>(`${TAB_SELECTOR}[aria-selected="true"]`);
  let selectedPanel = selectedTab && panelFor(selectedTab);

  const ink = group.querySelector<HTMLElement>('.tab-ink');
  const placeInk = () => {
    if (!ink || !selectedTab) return;
    ink.style.width = `${selectedTab.offsetWidth}px`;
    ink.style.transform = `translateX(${selectedTab.offsetLeft}px)`;
  };
  if (ink) {
    const frame = requestAnimationFrame(placeInk);
    onUnmount(signal, () => cancelAnimationFrame(frame));
  }

  group.addEventListener(
    'click',
    (event) => {
      if (!(event.target instanceof Element)) return;
      const tab = event.target.closest<HTMLButtonElement>(TAB_SELECTOR);
      if (!tab || tab === selectedTab || tab.closest('[data-tabs]') !== group) return;
      const panel = panelFor(tab);
      if (!panel) return;

      selectedTab?.setAttribute('aria-selected', 'false');
      if (selectedPanel) selectedPanel.hidden = true;
      tab.setAttribute('aria-selected', 'true');
      panel.hidden = false;
      selectedTab = tab;
      selectedPanel = panel;
      placeInk();
    },
    { signal },
  );

  const copy = group.querySelector<HTMLButtonElement>('[data-install-copy]');
  if (copy) mountCopyButton(copy, () => selectedPanel?.textContent?.trim() ?? '', signal);
}

function mountCopyButton(button: HTMLButtonElement, getText: () => string, signal: AbortSignal) {
  let feedbackTimer = 0;
  onUnmount(signal, () => clearTimeout(feedbackTimer));
  button.addEventListener(
    'click',
    async () => {
      try {
        await navigator.clipboard.writeText(getText());
      } catch {
        return;
      }
      if (signal.aborted) return;
      button.setAttribute('data-copied', '');
      clearTimeout(feedbackTimer);
      feedbackTimer = window.setTimeout(() => button.removeAttribute('data-copied'), COPY_FEEDBACK_MS);
    },
    { signal },
  );
}
