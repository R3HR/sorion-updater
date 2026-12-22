// Prueft lib/supply.mjs ohne DB und ohne API. Aufruf: node tools/analysen/2026-12-11_supply-test.mjs
// Referenz: Lamine Yamals cardSupply vom 11.12.2026 und die Zahlen, die SorareTerminal
// am 10.12. fuer ihn veroeffentlicht hat (Rare Classic 281, Super Rare Classic 29).
import assert from 'node:assert/strict';
import { supplyFor, parseShare, currentSeasonStartYear } from '../../lib/supply.mjs';

const s = (startYear, limited, rare, superRare, unique) => ({ season: { startYear }, limited, rare, superRare, unique });
const DEC_2026 = new Date('2026-12-11T12:00:00Z');

const yamal = [s(2023, 569, 95, 10, 1), s(2024, 772, 88, 10, 1), s(2025, 978, 98, 9, 1), s(2026, 592, 65, 9, 1)];
const t = (rows, sc, el, now = DEC_2026) => supplyFor(rows, sc, el, now).supply;

// Laufende Saison
assert.equal(currentSeasonStartYear(DEC_2026), 2026);
assert.equal(currentSeasonStartYear(new Date('2027-03-01T00:00:00Z')), 2026);
assert.equal(currentSeasonStartYear(new Date('2027-07-01T00:00:00Z')), 2027);

// Aktiver Spieler: In-Season = 2026, Classic = Summe der Vorjahre (vorher: auch 592, BUG-066)
assert.equal(t(yamal, 'limited', 'in_season'), 592);
assert.equal(t(yamal, 'limited', 'classic'), 569 + 772 + 978);
assert.equal(t(yamal, 'rare', 'classic'), 281);
assert.equal(t(yamal, 'super_rare', 'classic'), 29);
assert.equal(t(yamal, 'super_rare', 'in_season'), 9);
assert.equal(t(yamal, 'unique', 'classic'), 3);
assert.equal(supplyFor(yamal, 'limited', 'classic', DEC_2026).supplySeason, 2026);

// Spieler ohne aktuelle Karten (letzte Saison 2021): alles Classic
const retired = [s(2020, 300, 30, 3, 1), s(2021, 400, 40, 4, 1)];
assert.equal(t(retired, 'limited', 'in_season'), 0);
assert.equal(t(retired, 'limited', 'classic'), 700);

// Kalenderjahr-Liga im Maerz 2027: 2027er Karten sind In-Season, 2026er Classic
const mls = [s(2025, 100, 10, 1, 1), s(2026, 120, 12, 1, 1), s(2027, 50, 5, 1, 1)];
const MAR_2027 = new Date('2027-03-15T00:00:00Z');
assert.equal(t(mls, 'limited', 'in_season', MAR_2027), 50);
assert.equal(t(mls, 'limited', 'classic', MAR_2027), 220);

// Kein Bestand gemeldet
assert.deepEqual(supplyFor([], 'limited', 'classic', DEC_2026), { supply: null, supplySeason: null });
assert.deepEqual(supplyFor(null, 'rare', 'in_season', DEC_2026), { supply: null, supplySeason: null });

// Fehlendes Feld zaehlt als 0
assert.equal(t([s(2026, 10, undefined, 1, 1)], 'rare', 'in_season'), 0);

// parseShare: Komma und Punkt, Grenzen, Unsinn
assert.equal(parseShare('0,8', 0.75), 0.8);   // BUG-067
assert.equal(parseShare('0.80', 0.75), 0.8);
assert.equal(parseShare(undefined, 0.75), 0.75);
assert.equal(parseShare('', 0.75), 0.75);
assert.equal(parseShare('1,5', 0.75), 1);
assert.equal(parseShare('-1', 0.75), 0);
assert.equal(parseShare('abc', 0.75), 0.75);

console.log('supply-test: alle Pruefungen bestanden');
