-- SIEBTE Schnittkante: FMV v3.10 (Fantasie-Angebote zaehlen nicht, BUG-069), erste Berechnung 12.12.2026 ab 16 Uhr UTC.
create or replace function public.market_move(p_scarcity text, p_elig text, p_days int default 7)
returns table (pct numeric, players int, days_gap int)
language sql stable security definer set search_path = public as $$
  with cuts as (select d from (values
      (date '2026-08-22'), (date '2026-08-26'), (date '2026-09-12'),
      (date '2026-10-05'), (date '2026-10-12'), (date '2026-10-18')
    ) as c(d)
    union all
    -- v3.10 betrifft nur rare und super_rare. Zwei Kanten je Sorte: Start der neuen Rechnung und
    -- der Tag, ab dem alle Karten durch sind (in-season 1 Tag, classic rund 4 Tage Umlauf).
    select d from (values
      ('in_season', date '2026-12-12'), ('in_season', date '2026-12-14'),
      ('classic',   date '2026-12-12'), ('classic',   date '2026-12-17')
    ) as v(e, d) where p_scarcity in ('rare', 'super_rare') and v.e = p_elig),
  d as (select least(greatest(coalesce(p_days,7), 2), 90) as gap),
  cur as (select * from public.market_daily
          where scarcity = p_scarcity and eligibility = p_elig and avg_fmv is not null and n > 100
          order by day desc limit 1),
  ref as (select md.* from public.market_daily md, cur, d
          where md.scarcity = p_scarcity and md.eligibility = p_elig
            and md.avg_fmv is not null and md.n > 100 and md.day <= cur.day - d.gap
            and not exists (select 1 from cuts c where (cur.day >= c.d) <> (md.day >= c.d))
          order by md.day desc limit 1)
  select round((((cur.avg_fmv - ref.avg_fmv) / nullif(ref.avg_fmv, 0)) * 100)::numeric, 1),
         least(cur.n, ref.n), (cur.day - ref.day)::int
  from cur, ref where abs(cur.n - ref.n)::numeric / greatest(ref.n, 1) < 0.25
$$;
revoke all on function public.market_move(text, text, int) from public, anon, authenticated;
grant execute on function public.market_move(text, text, int) to anon, authenticated;
insert into public.fmv_versions (version, live_from, note)
values ('v3.10', date '2026-12-13', 'Unrealistische Angebote zaehlen nicht mehr mit')
on conflict (version) do nothing;
select case when pg_get_functiondef(p.oid) like '%2026-12-17%' then 'Kanten v3.10 gesetzt' else 'FEHLT' end as status
from pg_proc p join pg_namespace n on n.oid=p.pronamespace where n.nspname='public' and p.proname='market_move';
