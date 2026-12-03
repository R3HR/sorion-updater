-- Rueckbau: Das Schaltpult laeuft lokal, nicht auf sorion.pro (Ansage Jonas 03.12.2026).
--
-- Die RPCs vom selben Tag waren fuer eine oeffentliche Seite gedacht, die ihre Daten
-- mit dem Login des Captains holt. Die Seite ist wieder weg: Sie liegt jetzt als
-- `tools/squad-console.html` auf dem Rechner und spricht mit `tools/squad-console.mjs`,
-- das den Service-Key aus der Umgebung haelt.
--
-- Damit haben die RPCs keinen Aufrufer mehr. Weg damit: Jede oeffentlich aufrufbare
-- Funktion ist Angriffsflaeche, auch eine gegatete.

drop function if exists public.squad_switch_set(text, boolean, text, text);
drop function if exists public.squad_switches();
drop function if exists public.squad_is_admin();

-- ── Verifikation ──────────────────────────────────────────────────────────
select count(*) as sollte_null_sein
from pg_proc p join pg_namespace n on n.oid = p.pronamespace
where n.nspname = 'public' and p.proname in ('squad_switches', 'squad_switch_set', 'squad_is_admin');
