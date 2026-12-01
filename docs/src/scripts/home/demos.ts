import { prefersReducedMotion } from './motion';

const ANSWER =
  'The nightly sync hit the partner API rate limit at 02:14 and retried with the same idempotency key, so no duplicate orders were created. 3 orders are still pending — I can re-run just those now if you like.';
const TOKENS = ANSWER.match(/\S+\s*/g) ?? [];
const CHAT_TIMING = {
  reconnectAtToken: 11,
  hideReplayAtToken: 16,
  reconnectDelayMs: 1600,
  restartDelayMs: 4000,
  appendDelayMs: 70,
  appendDelayJitterMs: 90,
  maxTokensPerAppend: 3,
  averageTokensPerRollup: 2.2,
};
const TICKER_INTERVAL_MS = 1400;
const TICKER_FLASH_MS = 600;

export function mountHomeDemos(root: HTMLElement) {
  const chat = root.querySelector<HTMLElement>('[data-chat]');
  const stopChat = chat ? mountChatDemo(chat) : undefined;
  const stopTickers = mountTickers(root);
  return () => {
    stopChat?.();
    stopTickers?.();
  };
}

function mountChatDemo(chat: HTMLElement) {
  const text = chat.querySelector<HTMLElement>('[data-chat-text]')!;
  const state = chat.querySelector<HTMLElement>('[data-chat-state]')!;
  const drop = chat.querySelector<HTMLElement>('[data-chat-drop]')!;
  const version = chat.querySelector<HTMLElement>('[data-chat-version]')!;
  const appendCount = chat.querySelector<HTMLElement>('[data-chat-appends]')!;
  const ratio = chat.querySelector<HTMLElement>('[data-chat-ratio]')!;
  let tokenIndex = 0;
  let timer = 0;

  const tick = () => {
    if (tokenIndex === CHAT_TIMING.reconnectAtToken && !drop.hasAttribute('data-show')) {
      drop.setAttribute('data-show', '');
      state.textContent = 'reconnecting…';
      state.style.color = '#fb7185';
      timer = window.setTimeout(() => {
        state.textContent = 'resumed · streaming…';
        state.style.color = '';
        tick();
      }, CHAT_TIMING.reconnectDelayMs);
      return;
    }

    if (tokenIndex === CHAT_TIMING.hideReplayAtToken) drop.removeAttribute('data-show');
    if (tokenIndex >= TOKENS.length) {
      state.textContent = 'run complete';
      version.textContent = `v${tokenIndex + 1}`;
      timer = window.setTimeout(reset, CHAT_TIMING.restartDelayMs);
      return;
    }

    const burst = 1 + Math.floor(Math.random() * CHAT_TIMING.maxTokensPerAppend);
    text.textContent += TOKENS.slice(tokenIndex, tokenIndex + burst).join('');
    tokenIndex += burst;
    appendCount.textContent = String(tokenIndex);
    const rollups = Math.max(1, Math.ceil(tokenIndex / CHAT_TIMING.averageTokensPerRollup));
    ratio.textContent = (tokenIndex / rollups).toFixed(1);
    version.textContent = `v${tokenIndex + 1}`;
    timer = window.setTimeout(tick, CHAT_TIMING.appendDelayMs + Math.random() * CHAT_TIMING.appendDelayJitterMs);
  };

  const reset = () => {
    tokenIndex = 0;
    text.textContent = '';
    state.textContent = 'streaming…';
    drop.removeAttribute('data-show');
    tick();
  };

  const observer = new IntersectionObserver(([entry]) => {
    if (!entry.isIntersecting) return;
    observer.disconnect();
    if (prefersReducedMotion()) text.textContent = ANSWER;
    else reset();
  });
  observer.observe(chat);
  return () => {
    observer.disconnect();
    clearTimeout(timer);
  };
}

function mountTickers(root: HTMLElement) {
  const tickers = [...root.querySelectorAll<HTMLElement>('[data-ticker]')];
  if (!tickers.length || prefersReducedMotion()) return;
  const interval = setInterval(() => {
    for (const ticker of tickers) {
      ticker.textContent = String(Number(ticker.textContent) + 1);
      ticker.animate([{ color: '#fff', textShadow: '0 0 8px #fbbf24' }, {}], { duration: TICKER_FLASH_MS });
    }
  }, TICKER_INTERVAL_MS);
  return () => clearInterval(interval);
}
