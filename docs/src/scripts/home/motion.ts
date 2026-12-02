import { gsap } from 'gsap';
import { observeIntersection, onFirstIntersection, onUnmount } from '../lifecycle';

const HERO_INTRO_CUE_SECONDS = { title: 0.1, content: 0.35, cards: 0.7 };
const FLOATING_CARDS = {
  rootMargin: '120px 0px',
  pointerEase: 0.06,
  baseDepthPx: 14,
  depthStepPx: 10,
  bobAmplitudePx: 6,
  bobMsPerRadian: 900,
  bobPhaseStepRadians: 1.7,
  pitchScaleDeg: 8,
  yawScaleDeg: 10,
};
const CARD_TILT = { perspectivePx: 1000, pitchScaleDeg: 6, yawScaleDeg: 8, liftPx: 4 };
const CSS_ANIMATION_ROOT_MARGIN = '25% 0px';

export const prefersReducedMotion = () => matchMedia('(prefers-reduced-motion: reduce)').matches;

export function mountHeroMotion(root: HTMLElement, signal: AbortSignal) {
  if (prefersReducedMotion()) return;

  const intro = gsap.context(() => {
    const timeline = gsap.timeline({ defaults: { ease: 'expo.out' } });
    timeline
      .from('[data-hero-line] > span', { yPercent: 110, rotate: 4, duration: 1.3, stagger: 0.09 }, HERO_INTRO_CUE_SECONDS.title)
      .from('[data-hero-in]', { y: 24, opacity: 0, filter: 'blur(8px)', duration: 1.1, stagger: 0.08 }, HERO_INTRO_CUE_SECONDS.content)
      .from('.fcard', { y: 40, opacity: 0, scale: 0.92, duration: 1.4, stagger: 0.15 }, HERO_INTRO_CUE_SECONDS.cards);

    gsap.to('.hero-copy', {
      yPercent: -12,
      opacity: 0.2,
      ease: 'none',
      scrollTrigger: { trigger: '.hero', start: 'top top', end: 'bottom top', scrub: true },
    });

    root.querySelectorAll<HTMLElement>('.sec-title').forEach((heading) =>
      gsap.from(heading, {
        backgroundPositionX: '100%',
        scrollTrigger: { trigger: heading, start: 'top 85%' },
      }),
    );
  }, root);

  mountFloatingCards(root, signal);
  onUnmount(signal, () => intro.revert());
}

function mountFloatingCards(root: HTMLElement, signal: AbortSignal) {
  const cards = root.querySelectorAll<HTMLElement>('[data-float]');
  if (!cards.length) return;
  let raf = 0;
  let targetX = 0;
  let targetY = 0;
  let x = 0;
  let y = 0;

  const onMove = (event: PointerEvent) => {
    targetX = event.clientX / innerWidth - 0.5;
    targetY = event.clientY / innerHeight - 0.5;
  };

  const animate = (time: number) => {
    x += (targetX - x) * FLOATING_CARDS.pointerEase;
    y += (targetY - y) * FLOATING_CARDS.pointerEase;
    cards.forEach((card, index) => {
      const depth = FLOATING_CARDS.baseDepthPx + index * FLOATING_CARDS.depthStepPx;
      const phase = time / FLOATING_CARDS.bobMsPerRadian + index * FLOATING_CARDS.bobPhaseStepRadians;
      const bob = Math.sin(phase) * FLOATING_CARDS.bobAmplitudePx;
      const pitch = -y * FLOATING_CARDS.pitchScaleDeg;
      const yaw = x * FLOATING_CARDS.yawScaleDeg;
      card.style.transform = `translate3d(${x * depth}px, ${y * depth + bob}px, 0) rotateX(${pitch}deg) rotateY(${yaw}deg)`;
    });
    raf = requestAnimationFrame(animate);
  };

  const stop = () => {
    cancelAnimationFrame(raf);
    raf = 0;
  };

  observeIntersection(
    cards[0].closest('.hero') ?? cards[0],
    signal,
    (intersecting) => {
      if (!intersecting) stop();
      else if (!raf) raf = requestAnimationFrame(animate);
    },
    { rootMargin: FLOATING_CARDS.rootMargin },
  );
  addEventListener('pointermove', onMove, { passive: true, signal });
  onUnmount(signal, stop);
}

export function mountCardTilt(root: HTMLElement, signal: AbortSignal) {
  if (prefersReducedMotion() || matchMedia('(hover: none)').matches) return;
  root.querySelectorAll<HTMLElement>('[data-tilt]').forEach((card) => {
    card.addEventListener(
      'pointermove',
      (event) => {
        const bounds = card.getBoundingClientRect();
        const x = (event.clientX - bounds.left) / bounds.width - 0.5;
        const y = (event.clientY - bounds.top) / bounds.height - 0.5;
        const pitch = -y * CARD_TILT.pitchScaleDeg;
        const yaw = x * CARD_TILT.yawScaleDeg;
        card.style.transform = `perspective(${CARD_TILT.perspectivePx}px) rotateX(${pitch}deg) rotateY(${yaw}deg) translateY(-${CARD_TILT.liftPx}px)`;
      },
      { signal },
    );
    card.addEventListener('pointerleave', () => (card.style.transform = ''), { signal });
  });
}

export function mountStarCount(root: HTMLElement, signal: AbortSignal) {
  const count = root.querySelector<HTMLElement>('[data-stars-full]');
  if (!count) return;
  onFirstIntersection(count, signal, () => {
    if (prefersReducedMotion()) return;
    const value = { v: 0 };
    const tween = gsap.to(value, {
      v: Number(count.dataset.target) || 0,
      duration: 2.2,
      ease: 'expo.out',
      onUpdate: () => (count.textContent = Math.round(value.v).toLocaleString('en-US')),
    });
    onUnmount(signal, () => tween.kill());
  });
}

export function pauseOffscreenCssAnimations(root: HTMLElement, signal: AbortSignal) {
  if (!root.getAnimations || typeof CSSAnimation === 'undefined') return;

  const animated = new Map<Element, { style: CSSStyleDeclaration; playState: string }>();
  for (const animation of root.getAnimations({ subtree: true })) {
    const effect = animation.effect;
    if (!(animation instanceof CSSAnimation) || !(effect instanceof KeyframeEffect)) continue;
    if (effect.pseudoElement || effect.getTiming().iterations !== Infinity) continue;

    const target = effect.target;
    if (target instanceof HTMLElement || target instanceof SVGElement) {
      animated.set(target, { style: target.style, playState: target.style.animationPlayState });
    }
  }
  if (!animated.size) return;

  const observer = new IntersectionObserver(
    (entries) => {
      if (signal.aborted) return;
      for (const { target, isIntersecting } of entries) {
        const animation = animated.get(target);
        if (animation) animation.style.animationPlayState = isIntersecting ? animation.playState : 'paused';
      }
    },
    { rootMargin: CSS_ANIMATION_ROOT_MARGIN },
  );
  for (const element of animated.keys()) observer.observe(element);
  onUnmount(signal, () => {
    observer.disconnect();
    for (const { style, playState } of animated.values()) style.animationPlayState = playState;
  });
}
