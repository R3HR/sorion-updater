// Schaltpult im Browser, LOKAL auf Jonas' Rechner (Ansage 03.12.2026:
// "du solltest das lokal auf meinem Laptop und nicht global auf sorion hosten").
//
// Warum ein kleiner Server und keine blosse HTML-Datei: Die Schaltertabelle ist
// nicht oeffentlich lesbar, und ein Schluessel in einer Seite waere ein Leck.
// Hier haelt der Prozess den Service-Key aus der Umgebung (railway run), die
// Seite selbst kennt ihn nie und spricht nur mit 127.0.0.1.
//
// Der Server lauscht ausschliesslich auf 127.0.0.1: aus dem Netz nicht erreichbar,
// auch nicht aus dem eigenen WLAN.
//
// Start:  railway run -s "Updater Limited" node tools/squad-console.mjs
//         (oeffnet den Browser; --no-open laesst das sein, --port=7788 waehlt den Port)
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { spawn } from 'node:child_process';

const arg = (k) => {
  const i = process.argv.findIndex(x => x === `--${k}` || x.startsWith(`--${k}=`));
  if (i < 0) return null;
  const a = process.argv[i];
  if (a.includes('=')) return a.split('=').slice(1).join('=');
  const next = process.argv[i + 1];
  return (next && !next.startsWith('--')) ? next : true;
};

const URL_ = process.env.SUPABASE_URL, KEY = process.env.SUPABASE_SERVICE_KEY;
if (!URL_ || !KEY) {
  console.error('SUPABASE_URL / SUPABASE_SERVICE_KEY fehlen.');
  console.error('Start mit:  railway run -s "Updater Limited" node tools/squad-console.mjs');
  process.exit(1);
}
const PORT = Number(arg('port') || 7788);
const HTML = join(dirname(fileURLToPath(import.meta.url)), 'squad-console.html');

const db = (pfad, init = {}) => fetch(`${URL_}/rest/v1/${pfad}`, {
  ...init,
  headers: { apikey: KEY, Authorization: 'Bearer ' + KEY, 'Content-Type': 'application/json',
             ...(init.headers ?? {}) },
});

const KANAELE = ['cap', 'cap_gk', 'lineup', 'reminder', 'ticker', 'target', 'no_lineups_today'];

async function offeneRunde() {
  const r = await db('squad_step_scores?select=step_id,step_state,target,updated_at'
    + '&step_state=in.(LINEUP_SET,LIVE)&order=updated_at.desc&limit=1');
  const rows = await r.json();
  return Array.isArray(rows) ? (rows[0] ?? null) : null;
}

// Mitternacht Berliner Zeit als UTC-Zeitpunkt.
function berlinMitternacht() {
  const jetzt = new Date();
  const tag = jetzt.toLocaleDateString('en-CA', { timeZone: 'Europe/Berlin' });
  const sommer = new Intl.DateTimeFormat('en', { timeZone: 'Europe/Berlin', timeZoneName: 'short' })
    .format(jetzt).includes('GMT+2');
  return new Date(`${tag}T${sommer ? '22' : '23'}:00:00Z`).toISOString();
}

const json = (res, code, obj) => {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8',
                        'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
};

const server = createServer(async (req, res) => {
  try {
    if (req.method === 'GET' && (req.url === '/' || req.url.startsWith('/?'))) {
      const html = await readFile(HTML);
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      return res.end(html);
    }

    if (req.method === 'GET' && req.url.startsWith('/api/switches')) {
      const [r, runde] = await Promise.all([db('squad_notify_switches?select=*&order=channel'), offeneRunde()]);
      const rows = await r.json();
      if (!Array.isArray(rows)) return json(res, 500, { error: rows?.message ?? 'Tabelle nicht lesbar' });
      return json(res, 200, { switches: rows, runde });
    }

    if (req.method === 'POST' && req.url === '/api/switch') {
      let roh = '';
      for await (const stueck of req) { roh += stueck; if (roh.length > 4000) return json(res, 413, { error: 'zu gross' }); }
      const b = JSON.parse(roh || '{}');
      const channel = String(b.channel ?? '');
      if (!KANAELE.includes(channel)) return json(res, 400, { error: 'unbekannter Kanal' });
      const an = b.enabled === true;
      let step_id = null, until = null;
      if (!an) {
        if (b.scope === 'runde') {
          const runde = await offeneRunde();
          if (!runde) return json(res, 409, { error: 'Gerade laeuft keine Runde.' });
          step_id = runde.step_id;
        } else if (b.scope === 'heute') {
          until = berlinMitternacht();
        }
      }
      const up = await db('squad_notify_switches?on_conflict=channel', {
        method: 'POST',
        headers: { Prefer: 'resolution=merge-duplicates,return=representation' },
        body: JSON.stringify({
          channel, enabled: an, step_id, until,
          note: an ? null : (String(b.note ?? '').trim() || null),
          updated_at: new Date().toISOString(),
        }),
      });
      const out = await up.json();
      if (!up.ok) return json(res, 500, { error: out?.message ?? 'Speichern fehlgeschlagen' });
      return json(res, 200, { ok: true, row: Array.isArray(out) ? out[0] : out });
    }

    json(res, 404, { error: 'not found' });
  } catch (e) {
    json(res, 500, { error: String(e?.message ?? e) });
  }
});

server.listen(PORT, '127.0.0.1', () => {
  const adresse = `http://127.0.0.1:${PORT}/`;
  console.log(`\n  Squad Control laeuft auf ${adresse}`);
  console.log('  Nur auf diesem Rechner erreichbar. Beenden mit Strg+C.\n');
  if (arg('no-open')) return;
  // Browser oeffnen, plattformneutral genug fuer Windows.
  try { spawn('cmd', ['/c', 'start', '', adresse], { detached: true, stdio: 'ignore' }).unref(); } catch {}
});
