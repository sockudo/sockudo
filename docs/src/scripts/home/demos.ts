import { onFirstIntersection, onUnmount } from '../lifecycle';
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

export function mountChatDemo(root: HTMLElement, signal: AbortSignal) {
  const chat = root.querySelector<HTMLElement>('[data-chat]');
  if (!chat) return;

  const { text, state, drop, version, appends, ratio }: Partial<Record<string, HTMLElement>> = Object.fromEntries(
    Array.from(chat.querySelectorAll<HTMLElement>('[data-chat-part]'), (part) => [part.dataset.chatPart, part]),
  );
  if (!text || !state || !drop || !version || !appends || !ratio) return;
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
    appends.textContent = String(tokenIndex);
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

  onFirstIntersection(chat, signal, () => {
    if (prefersReducedMotion()) text.textContent = ANSWER;
    else reset();
  });
  onUnmount(signal, () => clearTimeout(timer));
}

export function mountTickers(root: HTMLElement, signal: AbortSignal) {
  if (prefersReducedMotion()) return;
  const tickers = root.querySelectorAll<HTMLElement>('[data-ticker]');
  if (!tickers.length) return;
  const interval = setInterval(() => {
    for (const ticker of tickers) {
      ticker.textContent = String(Number(ticker.textContent) + 1);
      ticker.animate([{ color: '#fff', textShadow: '0 0 8px #fbbf24' }, {}], { duration: TICKER_FLASH_MS });
    }
  }, TICKER_INTERVAL_MS);
  onUnmount(signal, () => clearInterval(interval));
}
