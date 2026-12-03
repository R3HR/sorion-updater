-- Schaltpult im Browser: Lese- und Schreib-RPC fuer squad_notify_switches
-- (Auftrag Jonas 03.12.2026: "das Terminal in HTML, mit Schaltern").
--
-- WARUM RPCs: Die Tabelle ist bewusst nicht oeffentlich lesbar. Ein Schluessel
-- in einer Webseite waere ein Leck, also entscheidet der Server, wer schalten
-- darf: Analytics-Admin (E-Mail im JWT) ODER Creator-Flag. Beides existiert.

create or replace function public.squad_is_admin()
returns boolean
language sql stable security definer set search_path = public as $fn$
  select public.is_analytics_admin()
      or exists (select 1 from public.user_tiers t
                  where t.user_id = auth.uid() and t.creator)
$fn$;
revoke execute on function public.squad_is_admin() from public;
grant execute on function public.squad_is_admin() to anon, authenticated;

-- ── Lesen ─────────────────────────────────────────────────────────────────
-- Gibt zusaetzlich die laufende Runde mit, damit die Seite "nur diese Runde"
-- anbieten kann, ohne eine zweite Abfrage und ohne den Step zu kennen.
drop function if exists public.squad_switches();
create function public.squad_switches()
returns table (
  channel text, enabled boolean, step_id text, until timestamptz,
  note text, updated_at timestamptz, open_step text, open_state text
)
language sql stable security definer set search_path = public as $fn$
  with g as (select public.squad_is_admin() as ok),
  o as (
    select s.step_id, s.step_state
    from public.squad_step_scores s
    where s.step_state in ('LINEUP_SET', 'LIVE')
    order by s.updated_at desc limit 1
  )
  select w.channel, w.enabled, w.step_id, w.until, w.note, w.updated_at,
         o.step_id, o.step_state
  from public.squad_notify_switches w
  cross join g
  left join o on true
  where g.ok
  order by w.channel
$fn$;
revoke execute on function public.squad_switches() from public;
grant execute on function public.squad_switches() to anon, authenticated;

-- ── Schalten ──────────────────────────────────────────────────────────────
-- p_scope: 'runde' (nur der offene Step) | 'heute' (bis Mitternacht Berlin)
--          | 'dauerhaft'. Beim Einschalten werden Geltung und Grund geleert.
create or replace function public.squad_switch_set(
  p_channel text, p_enabled boolean,
  p_scope text default 'dauerhaft', p_note text default null)
returns table (channel text, enabled boolean, step_id text, until timestamptz, note text)
language plpgsql security definer set search_path = public as $fn$
declare
  v_step text;
  v_until timestamptz;
begin
  if not public.squad_is_admin() then
    raise exception 'not allowed' using errcode = '42501';
  end if;
  if not exists (select 1 from public.squad_notify_switches where channel = p_channel) then
    raise exception 'unknown channel %', p_channel using errcode = '22023';
  end if;

  if not p_enabled then
    if p_scope = 'runde' then
      select s.step_id into v_step from public.squad_step_scores s
       where s.step_state in ('LINEUP_SET', 'LIVE')
       order by s.updated_at desc limit 1;
      if v_step is null then
        raise exception 'keine offene Runde' using errcode = '22023';
      end if;
    elsif p_scope = 'heute' then
      -- Mitternacht Berliner Zeit, als Zeitpunkt in UTC.
      v_until := ((now() at time zone 'Europe/Berlin')::date + 1)::timestamp
                 at time zone 'Europe/Berlin';
    end if;
  end if;

  insert into public.squad_notify_switches (channel, enabled, step_id, until, note, updated_at)
  values (p_channel, p_enabled,
          case when p_enabled then null else v_step end,
          case when p_enabled then null else v_until end,
          case when p_enabled then null else nullif(btrim(coalesce(p_note, '')), '') end,
          now())
  on conflict (channel) do update
    set enabled = excluded.enabled, step_id = excluded.step_id,
        until = excluded.until, note = excluded.note, updated_at = now();

  return query
    select w.channel, w.enabled, w.step_id, w.until, w.note
    from public.squad_notify_switches w where w.channel = p_channel;
end
$fn$;
revoke execute on function public.squad_switch_set(text, boolean, text, text) from public;
grant execute on function public.squad_switch_set(text, boolean, text, text) to authenticated;

-- ── Verifikation ──────────────────────────────────────────────────────────
-- Ohne Login muss die Leseabfrage LEER sein (kein Fehler, keine Daten):
select count(*) as zeilen_ohne_login from public.squad_switches();
