-- ═══════════════════════════════════════════════════════════════════════════
-- Linkvorschau fuer geteilte Portfolios (03.12.2026, Wunsch Jonas)
--
-- Teilt jemand sein Portfolio, zeigt Discord/WhatsApp/X ein Bild mit den
-- wertvollsten Karten des Managers (aufgefaechert) und seinem Sorare-Namen.
-- Das Bild erzeugt der Railway-Dienst sorion-discord (Route /p/<manager>).
--
-- Sichtbarkeitsregel (HANDOFF, 21.10.2026): die Sammlung ist oeffentlich, Geld-
-- werte (Depotwert, Kaufpreise, P&L) nicht. Diese Funktion liefert deshalb nur
-- Name, Kartenzahl und Bild/Spieler/Seltenheit der Top-Karten. Die FMV dient
-- nur der Reihenfolge und verlaesst den Server nicht.
--
-- AUSFUEHREN: npx supabase db query --remote --yes --file "<absoluter Pfad>"
-- ═══════════════════════════════════════════════════════════════════════════

create or replace function public.share_card_for(p_slug text, p_limit int default 5)
returns json
language sql
stable
security definer
set search_path = public
as $$
  with s as (
    select sorare_slug, coalesce(nullif(nickname, ''), sorare_slug) as nickname, card_count, synced_at
    from manager_sync
    where sorare_slug = p_slug or current_slug = p_slug
    order by (sorare_slug = p_slug) desc
    limit 1
  ),
  best as (                       -- je Spieler und Seltenheit nur eine Karte
    select distinct on (m.player_slug, m.rarity)
           m.player_name, m.rarity, m.picture_url, p.fmv
    from s
    join manager_cards m on m.sorare_slug = s.sorare_slug
    join card_prices p on p.player_slug = m.player_slug and p.scarcity = m.rarity
         and p.eligibility = case when m.in_season is false then 'classic' else 'in_season' end
    where m.picture_url is not null and p.fmv > 0
    order by m.player_slug, m.rarity, p.fmv desc
  )
  select json_build_object(
    'slug',       s.sorare_slug,
    'nickname',   s.nickname,
    'card_count', s.card_count,
    'synced_at',  s.synced_at,
    'cards', coalesce((
      select json_agg(json_build_object('player', b.player_name, 'rarity', b.rarity, 'picture', b.picture_url)
                      order by b.fmv desc)
      from (select * from best order by fmv desc limit least(greatest(p_limit, 1), 7)) b), '[]'::json))
  from s
$$;

revoke all on function public.share_card_for(text, int) from public, anon, authenticated;
grant execute on function public.share_card_for(text, int) to anon, authenticated;

-- ── Kontrolle ──────────────────────────────────────────────────────────────
select public.share_card_for('jr3hr');
