import { gsap } from 'gsap';
import { ScrollTrigger } from 'gsap/ScrollTrigger';
import { mountHomeControls } from './home/controls';
import { mountHomeDemos } from './home/demos';
import { mountAmbientMotion, mountCardTilt, mountHeroMotion } from './home/motion';
import { mountHomeScenes } from './home/scenes';

gsap.registerPlugin(ScrollTrigger);

export function initHome() {
  const root = document.querySelector<HTMLElement>('main.home');
  if (!root) return;

  const cleanups = [
    mountHeroMotion(root),
    mountHomeControls(root),
    mountCardTilt(root),
    mountHomeDemos(root),
    mountAmbientMotion(root),
    mountHomeScenes(root),
  ];

  document.addEventListener(
    'astro:before-swap',
    () => {
      cleanups.forEach((cleanup) => cleanup?.());
    },
    { once: true },
  );
}
