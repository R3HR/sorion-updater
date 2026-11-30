-- Schalter fuer einzelne Squad-Benachrichtigungen (Auftrag Jonas 30.11.2026)
--
-- WARUM: Bisher liessen sich Meldungen nur ueber Umwege abstellen (Cap per
-- squad_overrides, alles andere gar nicht). An Tagen mit duennem Slate erzeugt
-- der Bot dann Laerm ueber Regeln, die der Captain bewusst aussetzt.
--
-- MODELL: Ein Schalter je Kanal. `enabled=false` schaltet ihn ab, wahlweise
-- dauerhaft, bis zu einem Zeitpunkt (`until`) oder nur fuer einen Spieltag
-- (`step_id`). Fehlt ein Schalter, ist der Kanal AN: Die Voreinstellung bleibt
-- "der Bot meldet", damit ein vergessener Eintrag nicht still alles stummschaltet.

create table if not exists public.squad_notify_switches (
  channel     text primary key,
  enabled     boolean     not null default true,
  step_id     text,                        -- nur fuer diesen Spieltag, sonst global
  until       timestamptz,                 -- laeuft automatisch ab
  note        text,
  updated_at  timestamptz not null default now()
);

comment on table public.squad_notify_switches is
  'Ein/Aus je Benachrichtigungskanal des Squad-Bots. Fehlender Eintrag = an.';
comment on column public.squad_notify_switches.channel is
  'cap | cap_gk | lineup | reminder | ticker | target | no_lineups_today';
comment on column public.squad_notify_switches.step_id is
  'Gilt nur fuer diesen BoardStep. NULL = fuer alle.';
comment on column public.squad_notify_switches.until is
  'Schalter verfaellt zu diesem Zeitpunkt. NULL = bis er geaendert wird.';

-- Die bekannten Kanaele vorab anlegen, damit das Terminal eine vollstaendige
-- Liste zeigt statt nur der schon einmal benutzten.
insert into public.squad_notify_switches (channel, enabled, note) values
  ('cap',      true, 'Tauschanweisungen, Limit-Meldungen und Claim-Fristen'),
  ('cap_gk',   true, 'Cap-Meldungen fuer Torhueter (bei wenigen Spielen oft nicht erfuellbar)'),
  ('lineup',   true, 'Meldung je abgegebener Aufstellung'),
  ('reminder', true, 'Abend-Erinnerung vor Claim-Schluss'),
  ('ticker',   true, 'Live-Ticker waehrend der Spiele'),
  ('target',   true, 'Ziel erreicht / verpasst'),
  ('no_lineups_today', true, 'AUS = heute wird nicht gespielt: einmalige @everyone-Ansage, alles andere still')
on conflict (channel) do nothing;

-- Nicht oeffentlich: Nur der Bot (service_role) und Admin-Werkzeuge lesen das.
alter table public.squad_notify_switches enable row level security;
revoke all on public.squad_notify_switches from anon, authenticated;

-- ── Verifikation ──────────────────────────────────────────────────────────
select channel, enabled, step_id, until, note from public.squad_notify_switches order by channel;
