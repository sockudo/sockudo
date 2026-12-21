import { gsap } from 'gsap';
import { observeIntersection, onUnmount } from '../lifecycle';

export function mountLiveObjects(root: HTMLElement, signal: AbortSignal) {
  const section = root.querySelector<HTMLElement>('[data-objects]');
  if (!section) return;

  const board = section.querySelector<HTMLElement>('[data-scoreboard]')!;
  const play = board.querySelector<HTMLButtonElement>('[data-play]')!;
  const reset = board.querySelector<HTMLButtonElement>('[data-reset]')!;
  const last = board.querySelector<HTMLElement>('[data-last]')!;
  const result = board.querySelector<HTMLElement>('[data-result]')!;
  const key = section.querySelector<HTMLElement>('[data-key]')!;
  const name = section.querySelector<HTMLElement>('[data-name]')!;
  const pulses = [...board.querySelectorAll<SVGPathElement>('[data-pulse]')];
  const teams = [...board.querySelectorAll<HTMLButtonElement>('[data-point]')].map((button, index) => {
    const team = button.dataset.point!;
    const total = board.querySelector<HTMLElement>(`[data-total="${team}"]`)!;
    return {
      team, button, total, pulse: pulses[index],
      copies: [...board.querySelectorAll<HTMLElement>(`[data-copy="${team}"]`)],
      initial: Number(total.textContent),
    };
  });

  const motion = matchMedia('(prefers-reduced-motion: reduce)');
  const sequence = [1, 0, 1, 1, 0, 0];
  let playing = !motion.matches;
  let visible = false;
  let timer = 0;
  let turn = 0;
  let animation: gsap.core.Timeline | undefined;

  function setScorer(team: string) {
    last.textContent = team;
    name.textContent = JSON.stringify(team);
    key.textContent = JSON.stringify(team.toLowerCase());
  }

  function score(index: number, manual = false) {
    // Finish the previous point first, even when both buttons are clicked rapidly.
    animation?.progress(1);
    const { team, button, total, copies, pulse } = teams[index];
    const value = String(Number(total.textContent) + 1);
    const tint = getComputedStyle(button).color;
    board.style.setProperty('--signal', tint);
    const commit = () => {
      last.style.color = tint;
      total.textContent = value;
      setScorer(team);
    };
    const sync = () => {
      for (const copy of copies) copy.textContent = value;
      if (manual) result.textContent = teams.map((t) => `${t.team} ${t.total.textContent}`).join(', ');
    };
    if (motion.matches) {
      commit();
      sync();
      return;
    }

    animation = gsap.timeline()
      .fromTo(button, { scale: .94, boxShadow: `0 0 22px ${tint}` }, { scale: 1, boxShadow: '0 0 0 transparent', duration: .48 }, 0)
      .fromTo(pulse, { strokeDashoffset: .2, opacity: 1 }, { strokeDashoffset: -1, duration: .36, ease: 'power1.inOut' }, 0)
      .call(commit, [], .36)
      .fromTo(total, { y: 7, scale: 1.24, color: tint }, { y: 0, scale: 1, color: '#f5f1ff', duration: .55, ease: 'back.out(2)', immediateRender: false }, .36)
      .fromTo(pulses, { strokeDashoffset: -1, opacity: 1 }, { strokeDashoffset: .2, duration: .42, ease: 'power1.inOut', immediateRender: false }, .42)
      .set(pulses, { opacity: 0 }, .84)
      .call(sync, [], .84)
      .fromTo(copies, { y: 4, scale: 1.2, color: tint }, { y: 0, scale: 1, color: '#f5f1ff', duration: .42, ease: 'back.out(2)', immediateRender: false }, .84);
  }

  function schedule() {
    clearTimeout(timer);
    play.toggleAttribute('data-playing', playing);
    play.title = playing ? 'Pause automatic scoring' : 'Start automatic scoring';
    play.setAttribute('aria-label', play.title);
    if (!playing || !visible || document.hidden) return;
    timer = window.setTimeout(() => {
      score(sequence[turn++ % sequence.length]);
      schedule();
    }, turn ? 2600 : 850);
  }

  for (const [index, { button }] of teams.entries()) {
    button.hidden = false;
    button.addEventListener('click', () => {
      playing = false;
      schedule();
      score(index, true);
    }, { signal });
  }
  play.hidden = reset.hidden = false;
  play.addEventListener('click', () => {
    playing = !playing;
    animation?.progress(1);
    schedule();
  }, { signal });
  reset.addEventListener('click', () => {
    animation?.progress(1);
    for (const { total, copies, initial } of teams) {
      for (const el of [total, ...copies]) el.textContent = String(initial);
    }
    setScorer(teams[0].team);
    last.style.color = '';
    result.textContent = 'Scoreboard reset';
    turn = 0;
    playing = false;
    schedule();
  }, { signal });

  motion.addEventListener('change', () => {
    if (motion.matches) {
      animation?.progress(1);
      playing = false;
      schedule();
    }
  }, { signal });
  document.addEventListener('visibilitychange', schedule, { signal });
  observeIntersection(board, signal, (inView) => {
    visible = inView;
    if (!visible) animation?.progress(1);
    schedule();
  });
  onUnmount(signal, () => {
    clearTimeout(timer);
    animation?.kill();
  });
}
