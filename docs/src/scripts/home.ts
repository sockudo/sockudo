import { gsap } from 'gsap';
import { ScrollTrigger } from 'gsap/ScrollTrigger';
import { mountHomeControls } from './home/controls';
import { mountLiveObjects } from './home/live-objects';
import { mountChatDemo, mountTickers } from './home/demos';
import { mountCardTilt, mountHeroMotion, mountStarCount, pauseOffscreenCssAnimations } from './home/motion';
import { mountHomeScenes } from './home/scenes';

gsap.registerPlugin(ScrollTrigger);

export function initHome() {
  const root = document.querySelector<HTMLElement>('main.home');
  if (!root) return;

  const lifecycle = new AbortController();
  const { signal } = lifecycle;
  document.addEventListener('astro:before-swap', () => lifecycle.abort(), { once: true, signal });

  mountHeroMotion(root, signal);
  mountHomeControls(root, signal);
  mountCardTilt(root, signal);
  mountLiveObjects(root, signal);
  mountChatDemo(root, signal);
  mountTickers(root, signal);
  mountStarCount(root, signal);
  pauseOffscreenCssAnimations(root, signal);
  mountHomeScenes(root, signal);
}
