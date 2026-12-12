-- ═══════════════════════════════════════════════════════════════════════════
-- Essence-Wert je Tag (12.12.2026, Wunsch Jonas: Wert tagesaktuell auf der Marktseite)
--
-- MODELL (docs/2026-12-11_ESSENCE_WERT.md): Ein Craft ist ein Los. Essence ist so viel
-- wert, wie das Los im Schnitt einbringt: Summe Marktwert / Summe Essence.
-- KORB: alle gecrafteten (buy_type SHARDS) In-Season-Karten der letzten 180 Tage aus
-- den gespiegelten Portfolios, bewertet mit den HEUTIGEN Preisen. Ein Wert nur aus den
-- Crafts eines Tages waere Rauschen (wenige Crafts je Tag, Jackpot-Verteilung).
--
-- KARTENWERT:
--   1. FMV, gedeckelt auf das 3-Fache des Verkaufsschnitts. Grund: Fantasie-Angebote
--      ziehen den FMV duenn gehandelter Rare/SR-Karten hoch (BUG-069, Jalen Neal:
--      Angebot 4 Mio EUR, Verkaeufe 18 EUR -> FMV 3,88 Mio EUR).
--   2. Ohne FMV: das Niedrigere aus Verkaufsschnitt und Floor, sonst 0. Weglassen waere
--      falsch, die Karte hat ja Essence gekostet (betrifft 9 % der Rare, 35 % der SR).
--
-- LAST: ein Lauf pro Nacht ueber rund 4.400 Korbkarten, nur card_prices, keine
-- price_history. Die Seite liest fertige Zeilen (INC-005).
--
-- AUSFUEHREN: npx supabase db query --remote --yes --file "<absoluter Pfad>"
-- ═══════════════════════════════════════════════════════════════════════════

create table if not exists public.essence_value_daily (
  day          date         not null,          -- Europe/Berlin
  scarcity     text         not null,          -- limited | rare | super_rare
  eur_per_1k   numeric(10,2),                  -- null = zu wenig Daten
  crafts       integer      not null,
  managers     integer      not null,
  created_at   timestamptz  not null default now(),
  primary key (day, scarcity)
);
alter table public.essence_value_daily enable row level security;
revoke all on public.essence_value_daily from anon, authenticated;

create or replace function public.snapshot_essence_value()
returns integer
language plpgsql
security definer
set search_path = public
as $$
declare n integer;
begin
  insert into public.essence_value_daily as t (day, scarcity, eur_per_1k, crafts, managers)
  with basket as (
    select mc.rarity, mc.sorare_slug, cp.fmv, cp.floor_price,
           coalesce(cp.avg_manager_sales, cp.avg_sales) as ref,
           case cp.gameplay_tier when 'GOAT' then 3000 when 'STAR' then 2000
                                 when 'IMPACT' then 1500 else 1000 end as essence
    from public.manager_cards mc
    join public.card_prices cp
      on cp.player_slug = mc.player_slug and cp.scarcity = mc.rarity
     and cp.eligibility = 'in_season'
    where mc.buy_type = 'SHARDS' and mc.in_season
      and mc.buy_date >= now() - interval '180 days'
      and mc.rarity in ('limited', 'rare', 'super_rare')
  ), valued as (
    select *, case when fmv is not null then least(fmv, 3 * ref)   -- least() ignoriert null
                   else coalesce(least(ref, floor_price), 0) end as val
    from basket
  )
  select (now() at time zone 'Europe/Berlin')::date, rarity,
         -- Mindestmenge: nach dem Saisonwechsel ist der Korb wochenlang fast leer
         case when count(*) >= 50 and count(distinct sorare_slug) >= 5
              then round(sum(val) * 1000 / sum(essence), 2) end,
         count(*), count(distinct sorare_slug)
  from valued
  group by rarity
  on conflict (day, scarcity) do update
    set eur_per_1k = excluded.eur_per_1k, crafts = excluded.crafts,
        managers = excluded.managers, created_at = now();
  get diagnostics n = row_count;
  return n;
end
$$;
revoke all on function public.snapshot_essence_value() from public, anon, authenticated;
grant execute on function public.snapshot_essence_value() to service_role;

-- NAME: essence_value() gibt es schon (2026-09-04, Mittelwert aus CraftLog-Crafts, genutzt von
-- portfolio.html und dem Lineup-Optimizer, siehe BUG-043). Die bleibt unberuehrt.
-- Lesen fuer die Marktseite: je Seltenheit der juengste Tag. Aelter als 3 Tage gilt als
-- ausgefallen und wird nicht mehr geliefert (Lehre aus INC-009: lieber kein Wert als ein
-- stehengebliebener). low_data: unter 200 Crafts, die Seite kennzeichnet den Wert.
create or replace function public.essence_market_value()
returns table (scarcity text, day date, eur_per_1k numeric, crafts int, low_data boolean)
language sql
stable
security definer
set search_path = public
as $$
  select distinct on (e.scarcity) e.scarcity, e.day, e.eur_per_1k, e.crafts, e.crafts < 200
  from public.essence_value_daily e
  where e.day >= (now() at time zone 'Europe/Berlin')::date - 3
  order by e.scarcity, e.day desc;
$$;
revoke all on function public.essence_market_value() from public;
grant execute on function public.essence_market_value() to anon, authenticated, service_role;

-- 06:05 UTC: nach dem Preisfenster (bis 05 UTC) und nach fmv_accuracy_daily (05:45).
-- cron.schedule mit Namen ersetzt einen vorhandenen Job gleichen Namens.
select cron.schedule('essence_value_daily', '5 6 * * *', 'select public.snapshot_essence_value()');
