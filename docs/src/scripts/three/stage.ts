import * as THREE from 'three';
import { EffectComposer } from 'three/examples/jsm/postprocessing/EffectComposer.js';
import { RenderPass } from 'three/examples/jsm/postprocessing/RenderPass.js';
import { UnrealBloomPass } from 'three/examples/jsm/postprocessing/UnrealBloomPass.js';
import { OutputPass } from 'three/examples/jsm/postprocessing/OutputPass.js';
import { observeIntersection } from '../lifecycle';

export const reduceMotion = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
export const isSmall = () => matchMedia('(max-width: 760px)').matches;
const MAX_RENDER_PIXEL_RATIO = 1.5;
const MAX_FRAME_DELTA_SECONDS = 0.05;
const STILL_FRAME_SECONDS = 2.5;
const BLOOM_THRESHOLD = 0.12;
const INITIAL_BLOOM_SIZE = 256;
const scenePixelRatio = () => Math.min(devicePixelRatio, MAX_RENDER_PIXEL_RATIO);

export const PALETTE = {
  violet: new THREE.Color('#8b4dff'),
  violetLight: new THREE.Color('#c4a5ff'),
  fuchsia: new THREE.Color('#e879f9'),
  cyan: new THREE.Color('#67e8f9'),
  white: new THREE.Color('#ffffff'),
  deep: new THREE.Color('#2e1065'),
};

let glowTex: THREE.Texture | undefined;
/** Soft radial sprite used for every glowing point. */
function glowTexture() {
  if (glowTex) return glowTex;
  const c = document.createElement('canvas');
  c.width = c.height = 128;
  const g = c.getContext('2d')!;
  const grd = g.createRadialGradient(64, 64, 0, 64, 64, 64);
  grd.addColorStop(0, 'rgba(255,255,255,1)');
  grd.addColorStop(0.18, 'rgba(255,255,255,0.85)');
  grd.addColorStop(0.42, 'rgba(255,255,255,0.22)');
  grd.addColorStop(1, 'rgba(255,255,255,0)');
  g.fillStyle = grd;
  g.fillRect(0, 0, 128, 128);
  glowTex = new THREE.CanvasTexture(c);
  glowTex.colorSpace = THREE.SRGBColorSpace;
  return glowTex;
}

interface StageOptions {
  fov: number;
  bloomStrength?: number;
  bloomRadius?: number;
}

export function createStage(canvas: HTMLCanvasElement, { fov, bloomStrength = 0.6, bloomRadius = 0.5 }: StageOptions) {
  const lifecycle = new AbortController();
  const { signal } = lifecycle;
  const parent = canvas.parentElement!;
  const renderer = new THREE.WebGLRenderer({ canvas, antialias: true, alpha: true, powerPreference: 'high-performance' });
  renderer.setPixelRatio(scenePixelRatio());
  renderer.setClearColor(0x000000, 0);
  renderer.outputColorSpace = THREE.SRGBColorSpace;

  const scene = new THREE.Scene();
  const camera = new THREE.PerspectiveCamera(fov, 1, 0.1, 200);

  const composer = new EffectComposer(renderer);
  composer.addPass(new RenderPass(scene, camera));
  composer.addPass(new UnrealBloomPass(new THREE.Vector2(INITIAL_BLOOM_SIZE, INITIAL_BLOOM_SIZE), bloomStrength, bloomRadius, BLOOM_THRESHOLD));
  composer.addPass(new OutputPass());

  const frameFns: ((t: number, dt: number) => void)[] = [];
  const resizeFns: ((w: number, h: number) => void)[] = [];
  const size = { w: 1, h: 1 };
  const render = (time: number, delta: number) => {
    frameFns.forEach((update) => update(time, delta));
    composer.render();
  };

  const resize = () => {
    const w = Math.max(1, parent.clientWidth);
    const h = Math.max(1, parent.clientHeight);
    if (w === size.w && h === size.h) return;
    size.w = w;
    size.h = h;
    renderer.setSize(w, h, false);
    composer.setSize(w, h);
    camera.aspect = w / h;
    camera.updateProjectionMatrix();
    resizeFns.forEach((f) => f(w, h));
  };
  const ro = new ResizeObserver(resize);
  ro.observe(parent);
  resize();

  let visible = false;
  let raf = 0;
  let last = performance.now();
  let elapsed = 0;
  const loop = (now: number) => {
    raf = requestAnimationFrame(loop);
    const dt = Math.min(MAX_FRAME_DELTA_SECONDS, (now - last) / 1000);
    last = now;
    elapsed += dt;
    render(elapsed, dt);
  };
  const start = () => {
    if (raf || reduceMotion()) return;
    last = performance.now();
    raf = requestAnimationFrame(loop);
  };
  const stop = () => {
    cancelAnimationFrame(raf);
    raf = 0;
  };
  const syncPlayback = () => (visible && !document.hidden ? start() : stop());
  observeIntersection(canvas, signal, (intersecting) => {
    visible = intersecting;
    syncPlayback();
  });
  document.addEventListener('visibilitychange', syncPlayback, { signal });

  return {
    scene,
    camera,
    signal,
    size,
    onFrame: (fn: (time: number, delta: number) => void) => frameFns.push(fn),
    onResize: (fn: (width: number, height: number) => void) => resizeFns.push(fn),
    renderOnce: () => render(STILL_FRAME_SECONDS, 0),
    dispose: () => {
      stop();
      lifecycle.abort();
      ro.disconnect();
      scene.traverse((o) => {
        const m = o as THREE.Mesh;
        m.geometry?.dispose();
        const mat = m.material as THREE.Material | THREE.Material[] | undefined;
        (Array.isArray(mat) ? mat : mat ? [mat] : []).forEach((x) => x.dispose());
      });
      composer.passes.forEach((pass) => pass.dispose());
      composer.dispose();
      renderer.dispose();
    },
  };
}

/** Point cloud of glowing sprites with per-point color and size. */
export function glowPoints(count: number, opts: { size?: number; opacity?: number } = {}) {
  const geo = new THREE.BufferGeometry();
  geo.setAttribute('position', new THREE.BufferAttribute(new Float32Array(count * 3), 3));
  geo.setAttribute('color', new THREE.BufferAttribute(new Float32Array(count * 3), 3));
  geo.setAttribute('size', new THREE.BufferAttribute(new Float32Array(count).fill(1), 1));
  const mat = new THREE.ShaderMaterial({
    uniforms: { map: { value: glowTexture() }, baseSize: { value: opts.size ?? 0.3 }, opacity: { value: opts.opacity ?? 1 }, pr: { value: scenePixelRatio() } },
    vertexShader: /* glsl */ `
      attribute float size;
      attribute vec3 color;
      varying vec3 vColor;
      uniform float baseSize;
      uniform float pr;
      void main() {
        vColor = color;
        vec4 mv = modelViewMatrix * vec4(position, 1.0);
        gl_PointSize = baseSize * size * pr * (300.0 / -mv.z);
        gl_Position = projectionMatrix * mv;
      }`,
    fragmentShader: /* glsl */ `
      uniform sampler2D map;
      uniform float opacity;
      varying vec3 vColor;
      void main() {
        vec4 t = texture2D(map, gl_PointCoord);
        gl_FragColor = vec4(vColor * t.rgb, t.a * opacity);
      }`,
    transparent: true,
    depthWrite: false,
    blending: THREE.AdditiveBlending,
  });
  const points = new THREE.Points(geo, mat);
  points.frustumCulled = false;
  return {
    points,
    pos: geo.attributes.position as THREE.BufferAttribute,
    col: geo.attributes.color as THREE.BufferAttribute,
    size: geo.attributes.size as THREE.BufferAttribute,
    material: mat,
  };
}

/** Fresnel-lit glass shell for the "server" cores. */
export function fresnelMaterial(color: THREE.Color, power = 2.2, intensity = 1.4) {
  return new THREE.ShaderMaterial({
    uniforms: { color: { value: color }, power: { value: power }, intensity: { value: intensity } },
    vertexShader: /* glsl */ `
      varying vec3 vN;
      varying vec3 vV;
      void main() {
        vec4 mv = modelViewMatrix * vec4(position, 1.0);
        vN = normalize(normalMatrix * normal);
        vV = normalize(-mv.xyz);
        gl_Position = projectionMatrix * mv;
      }`,
    fragmentShader: /* glsl */ `
      uniform vec3 color;
      uniform float power;
      uniform float intensity;
      varying vec3 vN;
      varying vec3 vV;
      void main() {
        float f = pow(1.0 - abs(dot(vN, vV)), power);
        gl_FragColor = vec4(color * f * intensity, f);
      }`,
    transparent: true,
    depthWrite: false,
    blending: THREE.AdditiveBlending,
  });
}
