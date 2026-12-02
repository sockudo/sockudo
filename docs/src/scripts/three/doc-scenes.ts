import { onUnmount } from '../lifecycle';
import { hasWebGL2, loadScene } from './load-scene';

const SCENE_PREFETCH_MARGIN = '300px 0px';
const STEP_INTERVAL_MS = 5500;
const MANUAL_STEP_HOLD_MS = 15000;

export function mountDocScenes(reducedMotion: boolean) {
  const miniHeroes = document.querySelectorAll<HTMLCanvasElement>('[data-mini-hero]');
  const diagrams = document.querySelectorAll<HTMLElement>('[data-diagram3d]');
  if ((!miniHeroes.length && !diagrams.length) || !hasWebGL2()) return;

  const lifecycle = new AbortController();
  const { signal } = lifecycle;
  for (const canvas of miniHeroes) {
    loadScene(canvas, signal, () => import('./hero'), ({ mountHero }) => mountHero(canvas, { scrollLinked: false }), SCENE_PREFETCH_MARGIN);
  }
  for (const diagram of diagrams) {
    loadScene(
      diagram,
      signal,
      () => import('./fanout'),
      ({ mountFanout }) => {
        const canvas = diagram.querySelector('canvas');
        const labels = diagram.querySelector<HTMLElement>('[data-fanout-labels]');
        if (!canvas || !labels) return;

        const scene = mountFanout(canvas, labels);
        mountDiagramSteps(diagram, scene.setStep, reducedMotion, signal);
        return scene.dispose;
      },
      SCENE_PREFETCH_MARGIN,
    );
  }
  return () => lifecycle.abort();
}

function mountDiagramSteps(
  diagram: HTMLElement,
  setStep: (step: number) => void,
  reducedMotion: boolean,
  signal: AbortSignal,
) {
  const buttons = [...diagram.querySelectorAll<HTMLButtonElement>('[data-d3-step]')];
  let step = Number(diagram.dataset.start) || 0;
  let pausedUntil = 0;
  const show = (next: number) => {
    step = next;
    setStep(next);
    buttons.forEach((button, index) => button.setAttribute('aria-selected', String(index === next)));
  };
  buttons.forEach((button, index) => {
    button.addEventListener(
      'click',
      () => {
        pausedUntil = Date.now() + MANUAL_STEP_HOLD_MS;
        show(index);
      },
      { signal },
    );
  });
  show(step);
  if (reducedMotion || !buttons.length) return;
  const interval = setInterval(() => {
    if (Date.now() > pausedUntil) show((step + 1) % buttons.length);
  }, STEP_INTERVAL_MS);
  onUnmount(signal, () => clearInterval(interval));
}
