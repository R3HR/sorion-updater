// Kartenbestand je Zeile (player_slug x scarcity x eligibility) aus Sorares
// anyPlayer.cardSupply. Eigene Datei, damit die Regel testbar ist, ohne den
// Updater zu starten (tools/analysen/2026-12-11_supply-test.mjs).
//
// Regel:
// - In-Season = Karten der AKTUELLEN Saison. Das ist die neueste Saison des
//   Spielers, aber nur, wenn sie nicht aelter ist als die laufende Saison
//   (currentSeasonStartYear). Ein Spieler, dessen letzte Karten von 2021 sind,
//   hat KEINE In-Season-Karten; vorher landeten seine 2021er hier (BUG-066).
// - Classic = alle uebrigen Saisons zusammen.
//
// Kalenderjahr-Ligen (MLS, J-League) bekommen ihre neue Saison im Fruehjahr. Weil
// die Grenze "nicht aelter als", nicht "gleich" ist, zaehlen deren 2027er Karten
// im Maerz 2027 korrekt als In-Season, waehrend die europaeische Saison noch 2026 ist.

// Startjahr der laufenden europaeischen Saison. Neue In-Season-Karten gibt es ab
// Juli; davor gilt noch die Saison, die im Vorjahr begann.
export const SEASON_FLIP_MONTH = 7; // Juli, 1-basiert

export function currentSeasonStartYear(now = new Date()) {
  const y = now.getUTCFullYear();
  return now.getUTCMonth() + 1 >= SEASON_FLIP_MONTH ? y : y - 1;
}

const FIELD = { limited: 'limited', rare: 'rare', super_rare: 'superRare', unique: 'unique' };

// Liefert { supply, supplySeason } oder { supply: null, supplySeason: null },
// wenn Sorare keinen Bestand meldet. supplySeason ist die neueste Saison des
// Spielers (unabhaengig von der Eligibility), wie bisher in card_prices.supply_season.
export function supplyFor(cardSupply, scarcity, eligibility, now = new Date()) {
  const field = FIELD[scarcity];
  if (!field) throw new Error(`supplyFor: unbekannte Scarcity ${scarcity}`);
  if (eligibility !== 'in_season' && eligibility !== 'classic') {
    throw new Error(`supplyFor: unbekannte Eligibility ${eligibility}`);
  }
  const rows = (cardSupply ?? []).filter(r => Number.isFinite(r?.season?.startYear));
  if (!rows.length) return { supply: null, supplySeason: null };

  const latest = Math.max(...rows.map(r => r.season.startYear));
  const inSeasonYear = latest >= currentSeasonStartYear(now) ? latest : null;
  const count = r => r[field] ?? 0;

  const supply = eligibility === 'in_season'
    ? rows.filter(r => r.season.startYear === inSeasonYear).reduce((s, r) => s + count(r), 0)
    : rows.filter(r => r.season.startYear !== inSeasonYear).reduce((s, r) => s + count(r), 0);
  return { supply, supplySeason: latest };
}

// Anteilswerte aus Umgebungsvariablen: akzeptiert "0.8" UND "0,8". parseFloat("0,8")
// ergibt 0, genau das hat Super Rare In-Season seit September stillgelegt (BUG-067).
export function parseShare(raw, fallback) {
  if (raw == null || String(raw).trim() === '') return fallback;
  const v = Number(String(raw).trim().replace(',', '.'));
  if (!Number.isFinite(v)) {
    console.warn(`Anteilswert "${raw}" ist keine Zahl, nehme ${fallback}`);
    return fallback;
  }
  return Math.min(1, Math.max(0, v));
}
