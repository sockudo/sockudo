import { ScrollTrigger } from 'gsap/ScrollTrigger';
import { prefersReducedMotion } from './motion';

const SCENE_PREFETCH_MARGIN = '800px 0px';
const FANOUT_STEP_SCROLL_WINDOW = { start: 'top 60%', end: 'bottom 40%' };

export function mountHomeScenes(root: HTMLElement) {
  if (!hasWebGL2()) return;

  const cleanups: (() => void)[] = [];
  let disposed = false;

  const hero = root.querySelector<HTMLCanvasElement>('[data-hero-canvas]');
  if (hero && !prefersReducedMotion()) {
    import('../three/hero')
      .then(({ mountHero }) => {
        if (!disposed && hero.isConnected && !prefersReducedMotion()) cleanups.push(mountHero(hero));
      })
      .catch(reportSceneError);
  }

  const fanout = root.querySelector<HTMLElement>('[data-fanout]');
  if (fanout) {
    cleanups.push(
      loadWhenNear(fanout, async () => {
        const { mountFanout } = await import('../three/fanout');
        if (disposed || !fanout.isConnected) return;
        const canvas = fanout.querySelector<HTMLCanvasElement>('[data-fanout-canvas]');
        const labels = fanout.querySelector<HTMLElement>('[data-fanout-labels]');
        if (!canvas || !labels) return;

        const scene = mountFanout(canvas, labels);
        const stopSteps = mountFanoutSteps(fanout, scene.setStep);
        cleanups.push(() => {
          stopSteps();
          scene.dispose();
        });
      }),
    );
  }

  const globe = root.querySelector<HTMLCanvasElement>('[data-globe-canvas]');
  if (globe) {
    cleanups.push(
      loadWhenNear(globe, async () => {
        const { mountGlobe } = await import('../three/globe');
        if (!disposed && globe.isConnected) cleanups.push(mountGlobe(globe));
      }),
    );
  }

  return () => {
    disposed = true;
    cleanups.forEach((cleanup) => cleanup());
  };
}

function hasWebGL2() {
  try {
    return !!document.createElement('canvas').getContext('webgl2');
  } catch {
    return false;
  }
}

function loadWhenNear(element: Element, load: () => Promise<void>) {
  const observer = new IntersectionObserver(
    ([entry]) => {
      if (!entry.isIntersecting) return;
      observer.disconnect();
      void load().catch(reportSceneError);
    },
    { rootMargin: SCENE_PREFETCH_MARGIN },
  );
  observer.observe(element);
  return () => observer.disconnect();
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

function reportSceneError(error: unknown) {
  console.warn('homepage scene failed to load', error);
}
