// Auswertung der Vollerhebung (leiter-erhebung.mjs): Chance je Leiter-Stufe nach Teamkosten, je Liga.
//   railway run -s "Updater Limited" node prototypes/leiter-auswertung.mjs [--json|--free|--db] [> docs/....md]
//   --json  alles als JSON (enthaelt Pro-Werte, NIE oeffentlich ablegen)
//   --free  nur die freien Teile als JSON (ohne steps[].median und bands[].n/cells), darf oeffentlich liegen
//   --db    schreibt je Seltenheit eine Zeile in public.ladder_stats (Seite liest ueber RPC ladder_data, Pro-Gate im Server)
// Rechnet je Seltenheit getrennt: Limited (daten/leiter/) und Rare (daten/leiter-rare/), sofern Daten da sind.
// Die Leiter nimmt Limited und Rare (auch gemischt), Super Rare nicht. Gemischte Teams kann der Proxy nicht abbilden.
// Genauigkeit:
//  - jede Elf der Saison zaehlt einzeln, keine Gewichtung, keine Stichprobe
//  - Leiter-Punkte = Leaderboard-Punkte MINUS eingewechselte Karten (die Leiter hat keine Bank;
//    ein Ersatz kommt nur, wenn der Starter nicht spielte, der Starter haette also 0 geholt)
//  - Kosten = heutige FMV der 5 Karten, fehlt sie: Floor (Anzahl wird ausgewiesen); ohne beides faellt die Elf raus
//  - je Zelle die Zahl der Teams und der 95-%-Bereich (Wilson); unter MIN Teams keine Angabe
import { readdirSync, readFileSync, existsSync } from 'fs';
const { SUPABASE_URL: U, SUPABASE_SERVICE_KEY: K } = process.env;
const MIN = 100;
// Limited-Tabelle: Rare-Karten zaehlen wie Limited (Ansage Jonas 22.12.; Rare bringt auf der Leiter keinen Zusatzbonus).
// Darum fliessen die Rare-Leaderboard-Teams mit ein, ihre Karten zu LIMITED-Preisen derselben Spieler bewertet.
// Die Rare-Tabelle bleibt rein (nur Rare-Teams, Rare-Preise), gedacht fuer die Europa-Rare-Leitern.
const RARS = { limited: { dir: './daten/leiter/', extra: ['./daten/leiter-rare/'], name: 'Limited', B: [0, 10, 25, 50, 100, 200, Infinity] }, rare: { dir: './daten/leiter-rare/', name: 'Rare', B: [0, 50, 100, 200, 400, 800, Infinity] } };
const Z = { england: [320, 360, 380, 400, 430, 450, 550], germany: [320, 360, 380, 420, 440, 470, 550], spain: [320, 360, 380, 420, 440, 470, 550], france: [320, 360, 380, 410, 440, 460, 550],
  portugal: [320, 360, 380, 410, 440, 460], netherlands: [320, 360, 380, 410, 440, 460], jupiler: [320, 360, 380, 410, 440, 460], england_second: [310, 350, 370, 400, 430, 450], scotland: [310, 350, 370, 400, 430, 450], contenders: [320, 360, 380, 420, 440, 470], japan: [320, 360, 380, 400, 430, 450] };
const N = { england: 'England (Premier League)', germany: 'Bundesliga', spain: 'LaLiga', france: 'Ligue 1', portugal: 'Liga Portugal', netherlands: 'Eredivisie', jupiler: 'Jupiler Pro League', england_second: 'England 2. Liga', scotland: 'Schottland', contenders: 'Contender', japan: 'Japan (J1)' };
const ESS = n => n + ' essence', R = {
  england: [ESS(500), '$5', '$10', '$50', '$400', '$2,000', '$10,000'], germany: [ESS(500), '$5', '$10', '$50', '$300', '$1,500', '$8,000'], spain: [ESS(500), '$5', '$10', '$50', '$300', '$1,500', '$8,000'], france: [ESS(500), '$5', '$10', '$50', '$300', '$1,500', '$8,000'],
  portugal: [ESS(500), '$3', '$5', '$25', '$100', '$1,000'], netherlands: [ESS(500), '$3', '$5', '$25', '$100', '$1,000'], jupiler: [ESS(500), '$3', '$5', '$25', '$100', '$1,000'],
  england_second: [ESS(1500), ESS(3000), '$6', '$30', '$150', '$1,500'], scotland: [ESS(1500), ESS(3000), '$6', '$30', '$150', '$1,500'], japan: [ESS(500), ESS(1000), '$2', '$10', '$50', '$500'], contenders: [ESS(500), ESS(1000), '$2', '$10', '$50', '$500'] };
const NE = { england: 'Premier League', germany: 'Bundesliga', spain: 'LaLiga', france: 'Ligue 1', portugal: 'Liga Portugal', netherlands: 'Eredivisie', jupiler: 'Jupiler Pro League', england_second: 'EFL Championship', scotland: 'SPFL', contenders: 'Contender', japan: 'J1 League' };
const JSONAUS = process.argv.includes('--json'), J = { rarities: {} }, aus = [`# Pro-Leiter: Chance je Stufe nach Teamkosten`, ``, `Stand ${new Date().toISOString().slice(0, 10)}. Geschaetzt aus den Teams der Liga-Leaderboards (PvP), Vollerhebung aller In-Season-Leaderboards der Saison 26/27 (ab 31.07.2026) der 11 Leiter-Ligen, getrennt nach Seltenheit.`, ``];
for (const [RAR, cfg] of Object.entries(RARS)) {
const DIR = new URL(cfg.dir, import.meta.url); if (!existsSync(DIR)) continue;
const B = cfg.B, BL = B.slice(0, -1).map((v, i) => i === 0 ? `unter ${B[1]} €` : B[i + 1] === Infinity ? `über ${v} €` : `${v} bis ${B[i + 1]} €`), NB = B.length - 1;
const JR = J.rarities[RAR] = { leagues: [] };
const lies = D => readdirSync(D).filter(f => f.endsWith('.json')).map(f => JSON.parse(readFileSync(new URL(f, D), 'utf8')));
const dateien = lies(DIR), ausRare = (cfg.extra ?? []).map(p => new URL(p, import.meta.url)).filter(existsSync).flatMap(D => lies(D).map(x => ({ ...x, alsLimited: true })));
const rareElfen = ausRare.reduce((s, x) => s + x.elfen.length, 0); dateien.push(...ausRare);
const slugs = [...new Set(dateien.flatMap(d => d.elfen.flatMap(e => e[3].map(k => k[0]))).filter(Boolean))];
const P = new Map(); let mitFloor = 0;
for (let i = 0; i < slugs.length; i += 150) {
  const r = await fetch(`${U}/rest/v1/card_prices?select=player_slug,eligibility,fmv,floor_price&scarcity=eq.${RAR}&player_slug=in.(${slugs.slice(i, i + 150).map(s => `"${s}"`).join(',')})`, { headers: { apikey: K, Authorization: `Bearer ${K}` } });
  if (!r.ok) throw new Error('card_prices HTTP ' + r.status);
  for (const p of await r.json()) { const v = p.fmv ?? p.floor_price; if (v != null) P.set(`${p.player_slug}|${p.eligibility}`, [Number(v), p.fmv == null]); }
}
var wilson = (k, n) => { const z = 1.96, p = k / n, d = 1 + z * z / n, m = (p + z * z / (2 * n)) / d, h = z * Math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d; return [Math.max(0, m - h), Math.min(1, m + h)]; };
var pz = x => { const v = 100 * x; return v === 0 ? '0 %' : v < 1 ? v.toFixed(1).replace('.', ',') + ' %' : Math.round(v) + ' %'; };
var med = a => { const s = [...a].sort((x, y) => x - y); return s.length ? s[Math.floor((s.length - 1) / 2)] : null; };
let gesamt = 0, raus = 0, floorElfen = 0, mitBank = 0;
const teil = [];
for (const l of Object.keys(Z)) {
  const d = dateien.filter(x => x.liga === l); if (!d.length) continue;
  const teams = [];
  for (const f of d) for (const [rang, score, sub, karten] of f.elfen) {
    gesamt++; if (karten.length !== 5) { raus++; continue; }
    let eur = 0, fl = false, ok = true;
    for (const [s, , ins] of karten) { const p = P.get(`${s}|${ins ? 'in_season' : 'classic'}`); if (!p) { ok = false; break; } eur += p[0]; fl ||= p[1]; }
    if (!ok) { raus++; continue; } if (fl) floorElfen++; if (sub > 0) mitBank++;
    teams.push({ eur, pkt: score - sub, gw: f.fixture });
  }
  const gws = new Set(teams.map(t => t.gw)).size;
  JR.leagues.push({ key: l, name: NE[l], teams: teams.length, gws, last: d.map(x => x.start).sort().at(-1),
    steps: Z[l].map((z, i) => { const t = teams.filter(x => x.pkt >= z); return { target: z, reward: R[l][i], made: t.length, median: t.length >= MIN ? Math.round(med(t.map(x => x.eur))) : null }; }),
    bands: [...Array(NB).keys()].map(b => { const t = teams.filter(x => x.eur >= B[b] && x.eur < B[b + 1]); return { from: B[b], to: B[b + 1] === Infinity ? null : B[b + 1], n: t.length,
      cells: Z[l].map(z => { if (t.length < MIN) return null; const k = t.filter(x => x.pkt >= z).length, [lo, hi] = wilson(k, t.length); return { k, p: k / t.length, lo, hi }; }) }; }).filter(b => b.n > 0) });
  teil.push(`## ${cfg.name}: ${N[l]}`, ``, `${teams.length.toLocaleString('de-DE')} Teams aus ${gws} Spieltagen.`, ``);
  teil.push(`| Stufe | Ziel | Chance aller Teams | Kosten der Teams, die es schafften (Median) |`, `|---|---|---|---|`);
  Z[l].forEach((z, i) => { const t = teams.filter(x => x.pkt >= z); teil.push(`| ${i + 1} | ${z} | ${pz(t.length / teams.length)} (${t.length.toLocaleString('de-DE')}) | ${t.length >= MIN ? Math.round(med(t.map(x => x.eur))) + ' €' : '·'} |`); });
  teil.push(``, `| Teamkosten | Teams | ${Z[l].join(' | ')} |`, `|---|---|${Z[l].map(() => '---|').join('')}`);
  for (let b = 0; b < NB; b++) { const t = teams.filter(x => x.eur >= B[b] && x.eur < B[b + 1]); if (!t.length) continue;
    teil.push(`| ${BL[b]} | ${t.length.toLocaleString('de-DE')} | ${Z[l].map(z => { if (t.length < MIN) return '·'; const k = t.filter(x => x.pkt >= z).length, [lo, hi] = wilson(k, t.length); return `${pz(k / t.length)} <sub>(${pz(lo).replace(" %", "")} bis ${pz(hi)})</sub>`; }).join(' | ')} |`); }
  teil.push(``);
}
aus.push(`# ${cfg.name}`, ``, `Elfen gelesen: ${gesamt.toLocaleString('de-DE')}. Ausgewertet: ${(gesamt - raus).toLocaleString('de-DE')} (${(100 * (gesamt - raus) / gesamt).toFixed(1).replace('.', ',')} %), der Rest hat eine Karte ohne FMV und ohne Floor. Mit mindestens einer Karte zum Floor statt FMV bepreist: ${floorElfen.toLocaleString('de-DE')}. Mit Einwechslung (Punkte der Ersatzkarte abgezogen, die Leiter hat keine Bank): ${mitBank.toLocaleString('de-DE')}.`, ``,
  `Lesart: Anteil der Teams einer Preisklasse, die das Ziel ohne Ersatzbank erreicht haetten. Klein dahinter der 95-%-Bereich. Unter ${MIN} Teams keine Angabe (·). Kosten = heutige Preise der 5 Karten. ${cfg.extra ? `Enthaelt ${rareElfen.toLocaleString('de-DE')} Teams aus den Rare-Leaderboards, zu Limited-Preisen bewertet (Rare bringt auf der Leiter keinen Zusatzbonus).` : 'Nur reine Rare-Teams zu Rare-Preisen.'}`, ``, ...teil);
Object.assign(JR, { fromRare: rareElfen, read: gesamt, used: gesamt - raus, floor: floorElfen, subbed: mitBank, bands: B.slice(0, -1).map((v, i) => [v, B[i + 1] === Infinity ? null : B[i + 1]]) });
}
const FREI = process.argv.includes('--free'), DB = process.argv.includes('--db'), heute = new Date().toISOString().slice(0, 10);
for (const r of Object.values(J.rarities)) r.min = MIN;
if (DB) {
  for (const [rarity, data] of Object.entries(J.rarities)) {
    const w = await fetch(`${U}/rest/v1/ladder_stats?on_conflict=rarity`, { method: 'POST', headers: { apikey: K, Authorization: `Bearer ${K}`, 'Content-Type': 'application/json', Prefer: 'resolution=merge-duplicates,return=minimal' },
      body: JSON.stringify({ rarity, data, as_of: heute, updated_at: new Date().toISOString() }) });
    if (!w.ok) throw new Error(`ladder_stats ${rarity}: HTTP ${w.status} ${await w.text()}`);
    console.log(`ladder_stats ${rarity}: ${data.leagues.length} Ligen, ${data.used} Teams geschrieben`);
  }
} else if (FREI) {
  for (const r of Object.values(J.rarities)) r.leagues = r.leagues.map(l => ({ ...l, steps: l.steps.map(({ median, ...x }) => x), bands: l.bands.map(b => ({ from: b.from, to: b.to })) }));
  console.log(JSON.stringify({ pro: false, asOf: heute, rarities: J.rarities }));
} else if (JSONAUS) { J.asOf = heute; J.min = MIN; J.pro = true; console.log(JSON.stringify(J)); }
else console.log(aus.join('\n'));
