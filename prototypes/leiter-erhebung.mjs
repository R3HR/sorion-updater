// VOLLERHEBUNG fuer die Leiter-Chancen (21.12.2026, Wunsch Jonas: "so genau wie moeglich").
// Liest JEDE Elf der In-Season-Leaderboards (Limited, mit --rare die Rare-Leaderboards) der 11 Leiter-Ligen, ganze Saison (ab 31.07.2026).
// Nur lesend. Speichert je Leaderboard-Woche eine Datei in prototypes/daten/leiter/ und ueberspringt
// fertige Dateien: nach Abbruch oder Standby einfach neu starten.
//   railway run -s "Updater Limited" node prototypes/leiter-erhebung.mjs [--rare]
// Limited landet in daten/leiter/, Rare in daten/leiter-rare/ (die Leiter nimmt beides, Super Rare nicht).
// Je Elf: Punkte, Punkte der eingewechselten Karten (auf der Leiter gibt es keine Bank) und die 5 Karten.
// Drosselung: ein Aufruf nach dem anderen, mind. 700 ms Abstand (200/min gelten fuer alle Dienste zusammen).
import { writeFileSync, existsSync, mkdirSync, renameSync } from 'fs';
const { SUPABASE_URL: U, SUPABASE_SERVICE_KEY: K, SORARE_APIKEY: A } = process.env;
if (!U || !K || !A) { console.error('SUPABASE_URL / SUPABASE_SERVICE_KEY / SORARE_APIKEY fehlen'); process.exit(1); }
const RAR = process.argv.includes('--rare') ? 'rare' : 'limited';
const DIR = new URL(RAR === 'rare' ? './daten/leiter-rare/' : './daten/leiter/', import.meta.url); mkdirSync(DIR, { recursive: true });
const LIGEN = ['england', 'germany', 'spain', 'france', 'portugal', 'netherlands', 'jupiler', 'england_second', 'scotland', 'contenders', 'japan'];
const PS = 50, ABSTAND = 700, sleep = ms => new Promise(r => setTimeout(r, ms));
let letzter = 0, aufrufe = 0;
async function gql(query) {
  for (let v = 0; v < 6; v++) {
    const warte = letzter + ABSTAND - Date.now(); if (warte > 0) await sleep(warte); letzter = Date.now(); aufrufe++;
    try {
      const r = await fetch('https://api.sorare.com/graphql', { method: 'POST', headers: { 'Content-Type': 'application/json', APIKEY: A }, body: JSON.stringify({ query }) });
      if (r.status === 429) { await sleep(30000 * (v + 1)); continue; }
      if (!r.ok) { await sleep(5000 * (v + 1)); continue; }
      const j = await r.json(); if (j.errors) { console.warn('  GraphQL:', j.errors[0].message.slice(0, 120)); await sleep(3000); continue; }
      return j.data;
    } catch (e) { await sleep(5000 * (v + 1)); }
  }
  throw new Error('Sorare antwortet nicht');
}
const r = await fetch(`${U}/rest/v1/reward_thresholds?select=fixture_slug,leaderboard_slug,lineups,start_date,fixture_state&rarity=eq.${RAR}&start_date=gte.2026-07-31&order=start_date.desc&limit=2000`, { headers: { apikey: K, Authorization: `Bearer ${K}` } });
const lbs = (await r.json()).filter(x => x.fixture_state === 'closed').map(x => ({ ...x, liga: LIGEN.find(l => new RegExp(`-seasonal-${l}-in_season_${l}_${RAR}(_pvp)?$`).test(x.leaderboard_slug)) })).filter(x => x.liga);
// neueste Spieltage zuerst, Ligen abwechselnd: so ist auch ein Teilstand ausgewogen
const offen = lbs.filter(x => !existsSync(new URL(`${x.leaderboard_slug}.json`, DIR)));
console.log(`[${new Date().toISOString()}] ${RAR}: ${lbs.length} Leaderboard-Wochen, davon offen ${offen.length}, ca. ${offen.reduce((s, x) => s + Math.ceil(x.lineups / PS), 0)} Seiten`);
const t0 = Date.now(); let fertig = 0;
for (const lb of offen) {
  const elfen = [];
  for (let p = 0; ; p++) {
    const d = await gql(`{ so5 { so5Leaderboard(slug: "${lb.leaderboard_slug}") { so5RankingsPaginated(page: ${p}, pageSize: ${PS}) { nodes { ranking score so5Lineup { so5Appearances { captain substitutionState score anyPlayer { slug } anyCard { rarityTyped inSeasonEligible } } } } } } } }`);
    const n = d?.so5?.so5Leaderboard?.so5RankingsPaginated?.nodes ?? [];
    for (const x of n) { const a = x.so5Lineup?.so5Appearances ?? [];
      elfen.push([x.ranking, x.score, Math.round(a.filter(q => q.substitutionState === 'SUBBED_IN').reduce((s, q) => s + q.score, 0) * 100) / 100,
        a.map(q => [q.anyPlayer?.slug, q.anyCard?.rarityTyped, q.anyCard?.inSeasonEligible ? 1 : 0, q.captain ? 1 : 0])]); }
    if (n.length < PS) break;
  }
  const ziel = new URL(`${lb.leaderboard_slug}.json`, DIR), tmp = new URL(`${lb.leaderboard_slug}.tmp`, DIR);
  writeFileSync(tmp, JSON.stringify({ liga: lb.liga, fixture: lb.fixture_slug, start: lb.start_date, erwartet: lb.lineups, elfen })); renameSync(tmp, ziel);
  fertig++; const min = (Date.now() - t0) / 60000;
  console.log(`[${new Date().toISOString().slice(11, 19)}] ${fertig}/${offen.length} ${lb.liga} ${lb.fixture_slug}: ${elfen.length}/${lb.lineups} Elfen, ${aufrufe} Aufrufe, ${min.toFixed(1)} min`);
}
console.log('FERTIG');
