-- Ladder-Seite (sorion.pro/ladder.html), 22.12.2026, Ansage Jonas:
-- "Team Cost Zeile und die Your Chance by budget Tabelle bitte als Pro Feature".
--
-- Bisher las die Seite eine oeffentliche JSON-Datei; darin waeren die Pro-Werte fuer jeden lesbar.
-- Jetzt: Daten in ladder_stats (nur Service-Role), ausgeliefert NUR ueber ladder_data(), die fuer
-- Nicht-Pro die Pro-Teile gar nicht erst herausgibt (wie leaderboard_thresholds, Gate in has_feature).
--   Frei:  Stufen, Ziele, Belohnungen, "Reached by" (Anteil + Anzahl), Kennzahlen, Methodik
--   Pro:   steps[].median ("Team cost") und leagues[].bands[].n/.cells ("Your chance by budget")
-- Befuellt von prototypes/leiter-auswertung.mjs --db (eine Zeile je Seltenheit).
-- Leicht: neue Tabelle mit 2 Zeilen, keine Aenderung an bestehenden Tabellen.

create table if not exists public.ladder_stats (
  rarity     text primary key,             -- limited | rare
  data       jsonb       not null,         -- { leagues:[...], read, used, floor, subbed, bands, min }
  as_of      date        not null,
  updated_at timestamptz not null default now()
);
alter table public.ladder_stats enable row level security;   -- keine Policies = nur Service-Role
revoke all on public.ladder_stats from anon, authenticated;

insert into public.feature_access (feature_key, min_tier, label) values
  ('ladder_budget', 'pro', 'Ladder: Team cost und Chance nach Budget')
on conflict (feature_key) do nothing;

create or replace function public.ladder_data()
returns jsonb
language sql stable security definer set search_path = public as $fn$
  with g as (select public.has_feature('ladder_budget') as ok)
  select jsonb_build_object(
    'pro',   g.ok,
    'asOf',  (select max(as_of) from public.ladder_stats),
    'rarities', coalesce((
      select jsonb_object_agg(s.rarity,
        case when g.ok then s.data else
          s.data || jsonb_build_object('leagues', (
            select coalesce(jsonb_agg(
              (l - 'steps' - 'bands') || jsonb_build_object(
                'steps', (select coalesce(jsonb_agg(st - 'median' order by o), '[]'::jsonb)
                          from jsonb_array_elements(l->'steps') with ordinality x(st, o)),
                'bands', (select coalesce(jsonb_agg(jsonb_build_object('from', b->'from', 'to', b->'to') order by o), '[]'::jsonb)
                          from jsonb_array_elements(l->'bands') with ordinality y(b, o)))
              order by lo), '[]'::jsonb)
            from jsonb_array_elements(s.data->'leagues') with ordinality z(l, lo)))
        end)
      from public.ladder_stats s), '{}'::jsonb))
  from g
$fn$;
revoke execute on function public.ladder_data() from public;
grant execute on function public.ladder_data() to anon, authenticated;
