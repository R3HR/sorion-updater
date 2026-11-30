// Schaltpult fuer die Squad-Benachrichtigungen (Auftrag Jonas 30.11.2026).
//
// Jeder Kanal des Bots laesst sich hier einzeln abschalten: dauerhaft, bis
// Mitternacht oder nur fuer die laufende Runde. Der Bot liest die Schalter bei
// jedem Lauf aus `squad_notify_switches`, es ist also kein Deploy noetig.
//
// Besonderheit "Spieltag": Faellt eine Runde aus, schaltet der Punkt "Spieltag"
// auf NEIN. Der Bot schreibt dann EINE @everyone-Ansage in den Lineup-Kanal und
// haelt Cap-, Lineup- und Erinnerungsmeldungen zurueck, bis die Runde vorbei ist.
//
// Aufruf (interaktiv):
//   railway run -s "Updater Limited" node tools/squad-notify.mjs
// Ohne Rueckfragen:
//   ... tools/squad-notify.mjs --list
//   ... tools/squad-notify.mjs --aus cap --runde --grund "nur 1 Spiel"
//   ... tools/squad-notify.mjs --an cap
import { createClient } from '@supabase/supabase-js';
import readline from 'node:readline/promises';
import { stdin as input, stdout as output } from 'node:process';

const URL = process.env.SUPABASE_URL, KEY = process.env.SUPABASE_SERVICE_KEY;
if (!URL || !KEY) { console.error('SUPABASE_URL / SUPABASE_SERVICE_KEY fehlen: mit "railway run" starten'); process.exit(1); }
const db = createClient(URL, KEY);

// Beide Schreibweisen: --aus=cap und --aus cap. Steht kein Wert dahinter,
// ist es ein Schalter (true), z. B. --runde.
const arg = (k) => {
  const i = process.argv.findIndex(x => x === `--${k}` || x.startsWith(`--${k}=`));
  if (i < 0) return null;
  const a = process.argv[i];
  if (a.includes('=')) return a.split('=').slice(1).join('=');
  const next = process.argv[i + 1];
  return (next && !next.startsWith('--')) ? next : true;
};

// Reihenfolge und Klartext. Die Tabelle kennt nur Schluessel, hier steht,
// was der Captain tatsaechlich an- und ausschaltet.
const KANAELE = [
  { key: 'cap',      name: 'Cap-Meldungen',            info: 'Tauschanweisungen, "4/4 belegt", Claim-Fristen' },
  { key: 'cap_gk',   name: 'Cap fuer Torhueter',       info: 'aus = Torhueter zaehlen nicht gegen den Cap' },
  { key: 'lineup',   name: 'Aufstellungs-Meldungen',   info: '"X has set their line-up"' },
  { key: 'reminder', name: 'Abend-Erinnerung',         info: '30 Minuten vor Claim-Schluss, mit @everyone' },
  { key: 'ticker',   name: 'Live-Ticker',              info: 'Punkte und Ereignisse waehrend der Spiele' },
  { key: 'target',   name: 'Ziel erreicht/verpasst',   info: 'Meldung am Rundenende' },
];
const SPIELTAG = { key: 'no_lineups_today', name: 'Spieltag findet statt',
  info: 'NEIN = @everyone-Ansage "keine Aufstellungen heute", alles andere still' };

const berlinMitternacht = () => {
  const jetzt = new Date();
  const tag = jetzt.toLocaleDateString('en-CA', { timeZone: 'Europe/Berlin' });
  // 23:00 UTC trifft Mitternacht Berliner Zeit im Winter, 22:00 im Sommer.
  const sommer = new Intl.DateTimeFormat('en', { timeZone: 'Europe/Berlin', timeZoneName: 'short' })
    .format(jetzt).includes('GMT+2');
  return new Date(`${tag}T${sommer ? '22' : '23'}:00:00Z`).toISOString();
};

async function laufendeRunde() {
  const { data } = await db.from('squad_step_scores')
    .select('step_id, step_state, target, updated_at')
    .in('step_state', ['LINEUP_SET', 'LIVE']).order('updated_at', { ascending: false }).limit(1);
  return data?.[0] ?? null;
}

async function schalter() {
  const { data, error } = await db.from('squad_notify_switches').select('*');
  if (error) { console.error('Tabelle fehlt? Migration 2026-11-30_squad_notify_switches.sql einspielen.'); throw error; }
  return Object.fromEntries((data ?? []).map(r => [r.channel, r]));
}

const abgelaufen = (r) => r?.until && Date.parse(r.until) <= Date.now();
const istAus = (r) => r && r.enabled === false && !abgelaufen(r);

function geltung(r) {
  if (!istAus(r)) return '';
  if (r.step_id) return 'nur diese Runde';
  if (r.until) return 'bis ' + new Date(r.until).toLocaleString('de-DE', { timeZone: 'Europe/Berlin', dateStyle: 'short', timeStyle: 'short' });
  return 'dauerhaft';
}

async function zeigen(runde) {
  const s = await schalter();
  console.log(`\n  SQUAD-BENACHRICHTIGUNGEN`);
  console.log(`  Laufende Runde: ${runde ? `${runde.step_id.slice(0, 20)}… (${runde.step_state}, Ziel ${runde.target})` : 'keine offen'}`);
  console.log('  ' + '-'.repeat(74));
  const zeile = (i, k) => {
    const r = s[k.key];
    const aus = istAus(r);
    // Der Spieltag-Punkt ist umgekehrt gemeint: "aus" heisst, es wird gespielt.
    const janein = k.key === SPIELTAG.key ? (aus ? 'NEIN' : 'JA  ') : (aus ? 'AUS' : 'AN ');
    const g = geltung(r);
    console.log(`  ${String(i).padStart(2)}  ${janein}  ${k.name.padEnd(26)} ${g.padEnd(22)} ${k.info}`);
    if (aus && r.note) console.log(`         ${' '.repeat(26)} Grund: ${r.note}`);
  };
  KANAELE.forEach((k, i) => zeile(i + 1, k));
  console.log('  ' + '-'.repeat(74));
  zeile(KANAELE.length + 1, SPIELTAG);
  console.log('');
  return s;
}

async function setzen(key, an, { step_id = null, until = null, note = null } = {}) {
  const { error } = await db.from('squad_notify_switches').upsert({
    channel: key, enabled: an, step_id: an ? null : step_id, until: an ? null : until,
    note: an ? null : note, updated_at: new Date().toISOString(),
  }, { onConflict: 'channel' });
  if (error) throw error;
}

const alle = [...KANAELE, SPIELTAG];

// ── Ohne Rueckfragen: --list / --an <kanal> / --aus <kanal> ────────────────
const runde = await laufendeRunde();
if (arg('list') || arg('liste')) { await zeigen(runde); process.exit(0); }

const aus = arg('aus'), an = arg('an');
if (aus || an) {
  const key = String(aus || an);
  if (!alle.some(k => k.key === key)) {
    console.error(`Unbekannter Kanal "${key}". Moeglich: ${alle.map(k => k.key).join(', ')}`);
    process.exit(1);
  }
  if (an) await setzen(key, true);
  else {
    const nurRunde = !!arg('runde'), nurHeute = !!arg('heute');
    if (nurRunde && !runde) { console.error('Keine offene Runde: --runde geht gerade nicht.'); process.exit(1); }
    await setzen(key, false, {
      step_id: nurRunde ? runde.step_id : null,
      until: nurHeute ? berlinMitternacht() : null,
      note: typeof arg('grund') === 'string' ? arg('grund') : null,
    });
  }
  await zeigen(runde);
  process.exit(0);
}

// ── Interaktiv ────────────────────────────────────────────────────────────
const rl = readline.createInterface({ input, output });
for (;;) {
  const s = await zeigen(runde);
  const w = (await rl.question('  Nummer umschalten, [q] Schluss: ')).trim().toLowerCase();
  if (w === 'q' || w === '') break;
  const i = Number(w);
  if (!Number.isInteger(i) || i < 1 || i > alle.length) { console.log('  Bitte eine Nummer aus der Liste.'); continue; }
  const k = alle[i - 1];
  const r = s[k.key];

  if (istAus(r)) {
    await setzen(k.key, true);
    console.log(`\n  ${k.name}: wieder ${k.key === SPIELTAG.key ? 'JA (Spieltag findet statt)' : 'AN'}.`);
    continue;
  }

  console.log(`\n  ${k.name} abschalten. Wie lange?`);
  console.log('    1  nur die laufende Runde' + (runde ? '' : '   (keine offene Runde)'));
  console.log('    2  bis Mitternacht');
  console.log('    3  dauerhaft, bis ich es zuruecknehme');
  const d = (await rl.question('  [1/2/3, Enter = abbrechen]: ')).trim();
  if (!['1', '2', '3'].includes(d)) { console.log('  Abgebrochen.'); continue; }
  if (d === '1' && !runde) { console.log('  Keine offene Runde, bitte 2 oder 3 waehlen.'); continue; }
  const grund = (await rl.question('  Grund (steht in der Ansage, Enter = keiner): ')).trim();

  await setzen(k.key, false, {
    step_id: d === '1' ? runde.step_id : null,
    until: d === '2' ? berlinMitternacht() : null,
    note: grund || null,
  });
  if (k.key === SPIELTAG.key)
    console.log('\n  Gesetzt. Der Bot schreibt beim naechsten Lauf EINE @everyone-Ansage\n'
      + '  in den Lineup-Kanal und haelt danach Cap-, Lineup- und Erinnerungsmeldungen zurueck.');
  else console.log(`\n  ${k.name}: abgeschaltet.`);
}
rl.close();
console.log('  Fertig.\n');
