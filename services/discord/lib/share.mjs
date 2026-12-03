// ═══════════════════════════════════════════════════════════════════════════
// Linkvorschau fuer geteilte Portfolios  (03.12.2026, Wunsch Jonas)
//
//   GET /p/<manager>            HTML mit eigenen Open-Graph-Tags, leitet Menschen
//                               sofort auf sorion.pro/portfolio.html?manager=... weiter
//   GET /p/<manager>/card.jpg   1200 x 630 Bild: wertvollste Karten aufgefaechert + Name
//
// Warum hier und nicht auf GitHub Pages: Discord, WhatsApp und X fuehren kein
// JavaScript aus. Ein Bild je Manager muss deshalb ein Server erzeugen.
//
// Sichtbarkeit (HANDOFF 21.10.2026): Sammlung oeffentlich, Geldwerte nicht. Das Bild
// zeigt nur Name, Kartenzahl und Karten. Daten aus public.share_card_for (FMV nur
// fuer die Reihenfolge, verlaesst die Datenbank nicht).
//
// ENV (optional): SHARE_BASE_URL (z. B. https://share.sorion.pro), SUPABASE_URL,
// SUPABASE_ANON_KEY. Ohne Angaben gelten Host der Anfrage und die oeffentlichen
// Werte der Website (der Publishable Key steht ohnehin im Seitenquelltext).
// ═══════════════════════════════════════════════════════════════════════════
import { Resvg } from '@resvg/resvg-js';
import jpeg from 'jpeg-js';
import { readdirSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { createHash } from 'node:crypto';

const SB_URL  = process.env.SUPABASE_URL ?? 'https://jxhdlcpdupmkpsoytzes.supabase.co';
const SB_KEY  = process.env.SUPABASE_ANON_KEY ?? 'sb_publishable_cplVdUDlMw1S5IcjlwxPTA_Mx8G7016';
const SITE    = 'https://sorion.pro';
const DEFAULT_IMG = `${SITE}/og-image.png?v=2`;
const TTL_MS  = 6 * 3600 * 1000;      // Bild/Daten je Manager 6 h im Speicher
const MAX_ENTRIES = 300;

const FONT_DIR = fileURLToPath(new URL('../static/fonts/', import.meta.url));
const FONT_FILES = readdirSync(FONT_DIR).filter(f => f.endsWith('.ttf')).map(f => FONT_DIR + f);

const RARITY = {
  limited:    { color: '#ffb830', label: 'LIMITED' },
  rare:       { color: '#ff5555', label: 'RARE' },
  super_rare: { color: '#7090ff', label: 'SUPER RARE' },
  unique:     { color: '#e8e8ff', label: 'UNIQUE' },
};

export const validSlug = s => /^[a-z0-9][a-z0-9-]{0,99}$/i.test(s);
const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

// ── kleiner Zwischenspeicher ────────────────────────────────────────────────
const cache = new Map();   // key -> { at, value: Promise }
function cached(key, fn) {
  const hit = cache.get(key);
  if (hit && Date.now() - hit.at < TTL_MS) return hit.value;
  const value = fn().catch(e => { cache.delete(key); throw e; });
  cache.set(key, { at: Date.now(), value });
  if (cache.size > MAX_ENTRIES) cache.delete(cache.keys().next().value);
  return value;
}

// ── Daten ───────────────────────────────────────────────────────────────────
export function loadShare(slug) {
  return cached('d:' + slug.toLowerCase(), async () => {
    const res = await fetch(`${SB_URL}/rest/v1/rpc/share_card_for`, {
      method: 'POST',
      headers: { apikey: SB_KEY, Authorization: 'Bearer ' + SB_KEY, 'Content-Type': 'application/json' },
      body: JSON.stringify({ p_slug: slug }),
      signal: AbortSignal.timeout(6000),
    });
    if (!res.ok) throw new Error('share_card_for HTTP ' + res.status);
    return await res.json();          // null, wenn der Manager unbekannt ist
  });
}

// Version fuer die Bild-URL: aendern sich Name oder Top-Karten, holt Discord neu
const versionOf = d => createHash('sha1')
  .update(JSON.stringify([d.nickname, d.card_count, (d.cards ?? []).map(c => c.picture)]))
  .digest('hex').slice(0, 10);

async function imageData(url) {
  const res = await fetch(url, { signal: AbortSignal.timeout(8000) });
  if (!res.ok) throw new Error('Kartenbild HTTP ' + res.status);
  const type = res.headers.get('content-type') ?? 'image/png';
  return `data:${type};base64,${Buffer.from(await res.arrayBuffer()).toString('base64')}`;
}

// ── Bild ────────────────────────────────────────────────────────────────────
const W = 1200, H = 630;
const CARD_H = 372, CARD_W = Math.round(CARD_H * 771 / 1248);   // Sorare-Format
const FAN_X = 846, CARD_CY = 300, PIVOT_Y = 1350;

// Platz im Faecher: die wertvollste Karte in der Mitte und oben, dann abwechselnd
// rechts/links nach aussen. Gezeichnet wird von aussen nach innen.
function fanSlots(n) {
  const step = n >= 5 ? 5.9 : n === 4 ? 7 : 8;
  const order = [0];
  for (let k = 1; order.length < n; k++) { order.push(k); if (order.length < n) order.push(-k); }
  return order.map((pos, rank) => ({ rank, angle: pos * step, depth: Math.abs(pos) }))
              .sort((a, b) => b.depth - a.depth || b.rank - a.rank);
}

function nameSize(name) {
  // Orbitron 900: Grossbuchstaben ~0.86 em breit; verfuegbare Breite 440 px
  const len = [...name].length;
  return Math.max(30, Math.min(66, Math.floor(440 / (len * 0.86))));
}

function buildSvg(d, pics) {
  const name = d.nickname ?? d.slug;
  const fs = nameSize(name);
  const chipY = 340 + fs;
  const count = Number(d.card_count ?? 0);
  const n = pics.length;
  const glow = [...new Set((d.cards ?? []).map(c => c.rarity))];

  const cards = fanSlots(n).map(({ rank, angle }) => {
    const c = d.cards[rank], col = (RARITY[c.rarity] ?? RARITY.limited).color;
    const x = FAN_X - CARD_W / 2, y = CARD_CY - CARD_H / 2;
    return `<g transform="rotate(${angle.toFixed(2)} ${FAN_X} ${PIVOT_Y})">
      <image href="${pics[rank]}" x="${x}" y="${y}" width="${CARD_W}" height="${CARD_H}"
             preserveAspectRatio="xMidYMid meet" filter="url(#sh-${c.rarity in RARITY ? c.rarity : 'limited'})"/>
    </g>`;
  }).join('\n');

  const filters = Object.entries(RARITY).filter(([k]) => glow.includes(k)).map(([k, r]) => `
    <filter id="sh-${k}" x="-30%" y="-20%" width="160%" height="150%">
      <feDropShadow dx="0" dy="18" stdDeviation="16" flood-color="#000" flood-opacity=".75"/>
      <feDropShadow dx="0" dy="0" stdDeviation="10" flood-color="${r.color}" flood-opacity=".28"/>
    </filter>`).join('');

  const rarityLine = glow.filter(k => RARITY[k]).map(k => RARITY[k]);
  let chipX = 64;
  const chips = rarityLine.map(r => {
    const w = 22 + r.label.length * 9.6;
    const out = `<rect x="${chipX}" y="${chipY}" width="${w}" height="30" rx="6" fill="${r.color}" fill-opacity=".12" stroke="${r.color}" stroke-opacity=".55"/>
      <text x="${chipX + w / 2}" y="${chipY + 20}" text-anchor="middle" font-family="Share Tech Mono" font-size="15" letter-spacing="1" fill="${r.color}">${r.label}</text>`;
    chipX += w + 10; return out;
  }).join('');

  return `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}">
  <defs>
    <radialGradient id="g1" cx="12%" cy="-12%" r="75%"><stop offset="0" stop-color="#b060ff" stop-opacity=".30"/><stop offset=".62" stop-color="#b060ff" stop-opacity="0"/></radialGradient>
    <radialGradient id="g2" cx="100%" cy="112%" r="70%"><stop offset="0" stop-color="#7090ff" stop-opacity=".20"/><stop offset=".6" stop-color="#7090ff" stop-opacity="0"/></radialGradient>
    <radialGradient id="spot" cx="${FAN_X}" cy="${CARD_CY + 40}" r="360" gradientUnits="userSpaceOnUse"><stop offset="0" stop-color="#b060ff" stop-opacity=".22"/><stop offset="1" stop-color="#b060ff" stop-opacity="0"/></radialGradient>
    <pattern id="grid" width="40" height="40" patternUnits="userSpaceOnUse"><path d="M40 0H0V40" fill="none" stroke="#fff" stroke-opacity=".04"/></pattern>
    ${filters}
  </defs>
  <rect width="${W}" height="${H}" fill="#0d0d1a"/>
  <rect width="${W}" height="${H}" fill="url(#g1)"/>
  <rect width="${W}" height="${H}" fill="url(#g2)"/>
  <rect width="640" height="${H}" fill="url(#grid)" opacity=".8"/>
  <circle cx="${FAN_X}" cy="${CARD_CY + 40}" r="360" fill="url(#spot)"/>

  <text x="64" y="80" font-family="Orbitron" font-weight="900" font-size="34" letter-spacing="2" fill="#e8e8ff">SORION<tspan fill="#b060ff">_</tspan></text>
  <text x="64" y="106" font-family="Share Tech Mono" font-size="14" letter-spacing="3.4" fill="#9090c0">SORARE MARKET INTELLIGENCE</text>

  <text x="64" y="212" font-family="Share Tech Mono" font-size="17" letter-spacing="3.4" fill="#b060ff">// SORARE PORTFOLIO</text>
  <text x="64" y="${226 + fs}" font-family="Orbitron" font-weight="900" font-size="${fs}" fill="#e8e8ff">${esc(name)}</text>
  <text x="64" y="${280 + fs}" font-family="Exo 2" font-size="26" fill="#c6c6ea"><tspan font-weight="600" fill="#e8e8ff">${count.toLocaleString('en-US')}</tspan> cards in the collection</text>
  <text x="64" y="${318 + fs}" font-family="Exo 2" font-size="21" fill="#9090c0">Top ${n} by fair market value</text>
  ${chips}

  ${cards}

  <rect x="0" y="${H - 62}" width="${W}" height="62" fill="#090914" fill-opacity=".85"/>
  <line x1="0" y1="${H - 62}" x2="${W}" y2="${H - 62}" stroke="#2a2a45"/>
  <text x="64" y="${H - 24}" font-family="Share Tech Mono" font-size="16" letter-spacing="1.4" fill="#9090c0">Live values for every card <tspan fill="#b060ff">&#183;</tspan> fair prices from real sales <tspan fill="#b060ff">&#183;</tspan> <tspan fill="#e8e8ff">free</tspan> to use</text>
  <text x="${W - 64}" y="${H - 24}" text-anchor="end" font-family="Share Tech Mono" font-size="18" letter-spacing="1" fill="#00f5a0">sorion.pro</text>
</svg>`;
}

export function renderShare(d) {
  return cached('i:' + d.slug + ':' + versionOf(d), async () => {
    const cards = (d.cards ?? []).slice(0, 5);
    const pics = (await Promise.allSettled(cards.map(c => imageData(c.picture))));
    // Karten, deren Bild nicht ladbar war, fallen raus (Reihenfolge bleibt)
    const ok = cards.map((c, i) => [c, pics[i]]).filter(([, p]) => p.status === 'fulfilled');
    const dd = { ...d, cards: ok.map(([c]) => c) };
    const svg = buildSvg(dd, ok.map(([, p]) => p.value));
    const img = new Resvg(svg, {
      fitTo: { mode: 'width', value: W },
      font: { fontFiles: FONT_FILES, loadSystemFonts: false, defaultFontFamily: 'Exo 2' },
    }).render();
    // JPEG statt PNG: als PNG ~680 KB, WhatsApp laesst Vorschaubilder ueber ~300 KB weg
    return jpeg.encode({ data: img.pixels, width: img.width, height: img.height }, 86).data;
  });
}

// ── HTML-Seite fuer Crawler ─────────────────────────────────────────────────
export function shareHtml(slug, d, base) {
  const target = `${SITE}/portfolio.html?manager=${encodeURIComponent(slug)}`;
  const known = d && d.slug;
  const name = known ? (d.nickname ?? d.slug) : slug;
  const count = known ? Number(d.card_count ?? 0).toLocaleString('en-US') : null;
  // Unbekannter Manager: kein Name im Titel (Slugs wie name-<UUID> sehen roh aus)
  const title = known ? `${name}'s Sorare Portfolio on SORION` : 'Sorare Portfolio on SORION';
  const desc = known
    ? `${count} cards. See ${name}'s most valuable Sorare cards with live fair market values from real sales on SORION.`
    : 'Live fair market values for every Sorare card, from real sales. Free to use.';
  const img = known && d.cards?.length
    ? `${base}/p/${encodeURIComponent(d.slug)}/card.jpg?v=${versionOf(d)}`
    : DEFAULT_IMG;
  const alt = known && d.cards?.length
    ? `${name}'s top Sorare cards: ${d.cards.slice(0, 5).map(c => c.player).join(', ')}`
    : 'SORION: know what your Sorare cards are really worth.';
  return `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>${esc(title)}</title>
<meta name="description" content="${esc(desc)}">
<meta name="theme-color" content="#b060ff">
<meta name="robots" content="noindex">
<link rel="canonical" href="${esc(target)}">
<meta property="og:type" content="profile">
<meta property="og:site_name" content="SORION &#8226; Sorare Market Intelligence">
<meta property="og:title" content="${esc(title)}">
<meta property="og:description" content="${esc(desc)}">
<meta property="og:url" content="${esc(target)}">
<meta property="og:image" content="${esc(img)}">
<meta property="og:image:type" content="${img === DEFAULT_IMG ? 'image/png' : 'image/jpeg'}">
<meta property="og:image:width" content="1200">
<meta property="og:image:height" content="630">
<meta property="og:image:alt" content="${esc(alt)}">
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="${esc(title)}">
<meta name="twitter:description" content="${esc(desc)}">
<meta name="twitter:image" content="${esc(img)}">
<meta name="twitter:image:alt" content="${esc(alt)}">
<meta http-equiv="refresh" content="0;url=${esc(target)}">
<script>location.replace(${JSON.stringify(target)})</script>
</head><body style="background:#0d0d1a;color:#e8e8ff;font-family:sans-serif">
<p><a href="${esc(target)}" style="color:#b060ff">Open ${esc(name)}'s portfolio on SORION</a></p>
</body></html>`;
}

export const _test = { buildSvg, versionOf };
