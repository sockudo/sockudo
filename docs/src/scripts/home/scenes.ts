import { ScrollTrigger } from 'gsap/ScrollTrigger';
import { hasWebGL2, loadScene } from '../three/load-scene';
import { prefersReducedMotion } from './motion';

const SCENE_PREFETCH_MARGIN = '800px 0px';
const FANOUT_STEP_SCROLL_WINDOW = { start: 'top 60%', end: 'bottom 40%' };

export function mountHomeScenes(root: HTMLElement, signal: AbortSignal) {
  if (!hasWebGL2()) return;

  const hero = root.querySelector<HTMLCanvasElement>('[data-hero-canvas]');
  if (hero && !prefersReducedMotion()) {
    loadScene(hero, signal, () => import('../three/hero'), ({ mountHero }) => {
      if (!prefersReducedMotion()) return mountHero(hero);
    });
  }

  const fanout = root.querySelector<HTMLElement>('[data-fanout]');
  if (fanout) {
    loadScene(
      fanout,
      signal,
      () => import('../three/fanout'),
      ({ mountFanout }) => {
        const canvas = fanout.querySelector<HTMLCanvasElement>('[data-fanout-canvas]');
        const labels = fanout.querySelector<HTMLElement>('[data-fanout-labels]');
        if (!canvas || !labels) return;

        const scene = mountFanout(canvas, labels);
        const stopSteps = mountFanoutSteps(fanout, scene.setStep);
        return () => {
          stopSteps();
          scene.dispose();
        };
      },
      SCENE_PREFETCH_MARGIN,
    );
  }

  const globe = root.querySelector<HTMLCanvasElement>('[data-globe-canvas]');
  if (globe) {
    loadScene(globe, signal, () => import('../three/globe'), ({ mountGlobe }) => mountGlobe(globe), SCENE_PREFETCH_MARGIN);
  }
}

function mountFanoutSteps(section: HTMLElement, setStep: (index: number) => void) {
  const steps = [...section.querySelectorAll<HTMLElement>('.step')];
  steps[0]?.classList.add('active');
  const triggers = steps.map((step, index) =>
    ScrollTrigger.create({
      trigger: step,
      ...FANOUT_STEP_SCROLL_WINDOW,
      onToggle: (trigger) => {
        if (!trigger.isActive) return;
        steps.forEach((item, i) => item.classList.toggle('active', i === index));
        setStep(index);
      },
    }),
  );
  return () => triggers.forEach((trigger) => trigger.kill());
}
