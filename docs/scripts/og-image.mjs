// Regenerates the social preview card used for og:image / twitter:image:
//   node scripts/og-image.mjs
// Writes public/og-image.png at 1200x630, the 1.91:1 size X, Discord, Slack and LinkedIn show
// uncropped. The brand logo is dark-on-light, so the card uses the site's light background.
// Text renders with the system's Inter font through fontconfig; install Inter before regenerating.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import sharp from 'sharp';

const W = 1200;
const H = 630;
const LOGO_W = 760;
const pub = (p) => fileURLToPath(new URL(`../public/${p}`, import.meta.url));

const background = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}">
  <defs>
    <radialGradient id="g1" cx="12%" cy="0%" r="70%">
      <stop offset="0" stop-color="#7c3aed" stop-opacity="0.20"/>
      <stop offset="1" stop-color="#7c3aed" stop-opacity="0"/>
    </radialGradient>
    <radialGradient id="g2" cx="95%" cy="100%" r="60%">
      <stop offset="0" stop-color="#a978ff" stop-opacity="0.18"/>
      <stop offset="1" stop-color="#a978ff" stop-opacity="0"/>
    </radialGradient>
  </defs>
  <rect width="${W}" height="${H}" fill="#fbfaff"/>
  <rect width="${W}" height="${H}" fill="url(#g1)"/>
  <rect width="${W}" height="${H}" fill="url(#g2)"/>
  <rect x="0" y="${H - 10}" width="${W}" height="10" fill="#7938d3"/>
  <text x="${W / 2}" y="432" text-anchor="middle" font-family="Inter" font-weight="600" font-size="50"
    letter-spacing="-1" fill="#0a131a">Realtime infrastructure you own.</text>
  <text x="${W / 2}" y="492" text-anchor="middle" font-family="Inter" font-weight="400" font-size="28"
    fill="#5b5670">Self-hosted WebSocket server in Rust · Pusher-compatible</text>
  <text x="${W / 2}" y="574" text-anchor="middle" font-family="Inter" font-weight="600" font-size="24"
    fill="#7938d3">sockudo.io</text>
</svg>`;

const logo = await sharp(readFileSync(pub('sockudo-logo/sockudo-logo-color.svg')), { density: 300 })
  .resize({ width: LOGO_W })
  .png()
  .toBuffer();
const { height: logoH } = await sharp(logo).metadata();

await sharp(Buffer.from(background))
  .composite([{ input: logo, left: Math.round((W - LOGO_W) / 2), top: Math.round(300 - logoH) }])
  .png({ compressionLevel: 9 })
  .toFile(pub('og-image.png'));

console.log(`wrote public/og-image.png (${W}x${H})`);
