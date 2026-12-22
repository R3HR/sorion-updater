# SORION — Bug-Archiv

> Format: ID · Titel · Symptom · Ursache · Fix · Status
> Sicherheitslücken & Crashes gehören nach [INCIDENTS.md](INCIDENTS.md).
> ⚠️ Nummern-Kollision: Das Ökosystem-Register (`C:/craft-log/docs/BUGS.md`) vergibt EIGENE BUG-007–010 (Review-Befunde 08.07.) — bei Referenzen immer den Dateipfad nennen.

---

## BUG-001 — FMV massiv über Marktpreis (Maza 7,15 € vs. Markt ~5 €)

- **Symptom:** Spieler wurden mit FMV weit über dem Preis angezeigt, zu dem Karten tatsächlich angeboten/verkauft wurden.
- **Ursache (3-fach):**
  1. `player.floor_price ?? sorted[0]?.eur` — Nullish-Coalescing fror den Floor beim ersten gesetzten Wert für immer ein
  2. Floor kam aus letzten *Sales* statt aus aktiven *Listings*
  3. Sale-Gewichte zu flach: Sales 6–20 hatten zusammen ~40 % Gewicht → alte teure Verkäufe dominierten bei illiquiden Karten
- **Fix:** Floor live aus `lowestPriceAnyCard.publicMinPrices` (ein kombinierter GraphQL-Call); FMV v3 mit Zeit-Decay statt Index-Gewichten (`lib/fmv.mjs`)
- **Status:** ✅ behoben 2026-07-06 (Commits `c7f2f22`, FMV v3)

## BUG-002 — Floor Price = letzter Verkauf statt aktuelles Angebot

- **Symptom:** „Floor" in UI entsprach nicht dem günstigsten Kaufangebot auf Sorare.
- **Ursache:** Scripts kannten nur `tokenPrices` (Sales). Kein Query auf aktive Listings.
- **Fix:** `anyPlayer(slug).lowestPriceAnyCard(inSeason: true, rarity).publicMinPrices.eurCents`, Fallback günstigster letzter Sale.
- **Status:** ✅ behoben 2026-07-06

## BUG-003 — Drei konkurrierende FMV-Formeln

- **Symptom:** FMV eines Spielers sprang je nachdem, welcher Codepfad zuletzt schrieb.
- **Ursache:** Formel dupliziert in `update-*.mjs` (Railway), `add-missing-players` (alte Gewichte, min(sales) als Floor) und `update-prices` (ganz andere Gewichte, sorarehoops-Daten).
- **Fix:** Eine Formel in `lib/fmv.mjs`. `add-missing-players` berechnet nichts mehr (Slim-Insert mit `updated_at=epoch`). `update-prices` wurde 2026-07-21 tatsächlich auf Metadaten-only umgebaut (vorher schrieb sie doch noch FMV/Floor/Sales mit eigener Formel!) und setzt kein `updated_at` mehr (störte die Queue).
- **Status:** ✅ behoben 2026-07-21 — Functions deployed

## BUG-004 — 24h-/7d-Prozente ohne Zeitbezug

- **Symptom:** „24h %" verglich Sale 1 mit Sale 2, „7d %" Sale 1 mit Sale 5 — bei illiquiden Karten sind das ggf. Wochen alte Verkäufe. Faktisch falsche Zahlen.
- **Ursache:** UI rechnete aus `sale_1/sale_2/sale_5` statt aus `price_history` (die existiert und täglich befüllt wird).
- **Fix:** Update-Script berechnet `change_24h`/`change_7d` aus `price_history` (FMV heute vs. vor 1/7 Tagen) und speichert sie in `card_prices`. UI liest nur noch die Spalten. Migration: `migrations/2026-07-06_add_change_columns.sql`.
- **Status:** ✅ behoben 2026-07-21 — Migration ausgeführt

## BUG-005 — updated_at wird auch bei Fehlschlag gesetzt

- **Symptom:** Spieler, deren API-Abruf dauerhaft scheitert (falscher Slug, keine Daten), verschwinden unbemerkt ans Queue-Ende. Keine Sichtbarkeit über tote Einträge.
- **Ursache:** Fail-Pfad schreibt `updated_at = now()` ohne Fehlerzähler.
- **Fix (vorgeschlagen):** Spalte `fail_count int default 0`; bei Fehlschlag inkrementieren, bei Erfolg auf 0. UI/Query kann dann `fail_count > 5` als tot markieren.
- **Status:** 🔴 offen

## BUG-006 — Hardcodiertes Jahr „2025" in Pool-URLs

- **Symptom (erwartet):** Tier-/Pool-Daten brechen beim Saisonwechsel August 2026.
- **Ursache:** `update-pool`/`update-prices` fetchen `footballRewardPool2025<Rarity>.json` von sorarehoops.vercel.app — Jahr fest verdrahtet, Dritt-Site-Abhängigkeit.
- **Fix:** Jahr dynamisch (aktuelles Jahr, Fallback Vorjahr) in `update-pool` + `update-prices` (2026-07-21). Stand 21.07. existieren nur 2025-Files → nach Erscheinen der 26/27-Files verifizieren, dass das Namensschema gleich bleibt.
- **Namensschema-Check erledigt 2026-08-06:** `footballRewardPool2026Limited.json` → **404**; `…2025Limited.json` → **200, 4,9 MB, `fetchedAt: 2026-08-06`**. sorarehoops behält den „2025"-Namen für die laufende Saison bei. Der Cron läuft also aktuell **nur dank des `thisYear-1`-Fallbacks**. Funktioniert, bleibt aber von fremder Namenskonvention abhängig — bricht, sobald sie umbenennen (oder wenn ein Jahr mehr Abstand entsteht).
- **✅ Echter Ausweg gefunden (2026-08-06): Sorare liefert den Pool selbst.** `cardShardsPool(quality: CardQuality!, rarity: Rarity!, sport: FOOTBALL)` → `[PlayerWithSupply { slug, availableSupply, anyPlayer{...} }]`, **öffentlich ohne Auth** (live getestet: TIER_1/limited = 140 Spieler mit Slug, Supply, Name, Club). Dazu `cardShardsPoolComputedAt(sport)` als Frische-Stempel. `quality` (TIER_0…) entspricht der sorarehoops-Tier-Einteilung → 1:1-Ersatz.
- **Empfehlung:** `update-pool`/`update-prices` auf `cardShardsPool` umstellen → Dritt-Anbieter-Abhängigkeit (und damit dieser Bug) verschwindet vollständig. Siehe Feature-Spec im Ökosystem-HANDOFF.
- **Status:** 🟡 Workaround deployed 21.07. (läuft via Fallback) — **Umstellung auf Sorare-API empfohlen** (Ökosystem-HANDOFF: „Craft-Pool & aktueller Craft direkt von Sorare")

## BUG-007 — CraftLog-Login tot nach Key-Umstellung (Dreifach-Ursache)

- **Symptom:** Nach SEC-001-Abschluss (21.07.): „Login with Sorare" → „Verbindung fehlgeschlagen".
- **Ursachen (3 Schichten, nacheinander gefunden):**
  1. Function-Aufrufe in callback.html/index.html schickten nur `Authorization: Bearer <key>` ohne `apikey`-Header — mit dem alten JWT-anon-Key ok, mit dem neuen publishable Key (kein JWT) lehnt das Gateway ab
  2. Beim Function-Deploy ging eine lokal vorbereitete, nie deployte SEC-gehärtete `sorare-oauth`-Version live (Login verlangt `access_token` zur Identitäts-Verifikation) — Callback kannte den neuen Vertrag nicht
  3. index.html machte nach dem Callback einen eigenen Login mit **abgeleitetem Passwort** (`sorare_<slug>_craftlog`) — genau die Lücke, die die Härtung schließt (Zufallspasswort pro Login). Die gültige Session aus dem Callback wurde ignoriert, weil `sb_user` nie gespeichert wurde
- **Fix:** apikey-Header ergänzt; Callback sendet `access_token` mit, speichert die komplette Session (`sb_token`/`sb_refresh`/`sb_user`) und wirft bei fehlender Session einen Fehler statt „erfolgreich"; index.html übernimmt die Session direkt, Passwort-Ableitung nur noch toter Fallback.
- **Lektion:** Halbe Deployments vermeiden — die gehärtete Function lag wochenlang lokal ohne Deploy UND ohne Frontend-Anpassung. Function-Contract-Änderungen immer zusammen mit den Clients ausrollen.
- **Nachtrag:** Ursache 4 — `get-analytics` + `sorare-proxy` hatten ebenfalls hardcodierte Legacy-Keys, standen aber nie auf der SEC-001-Deploy-Liste → seit Key-Disable tot, Crafts-Laden schlug fehl. 21.07. auf Deno.env umgestellt + deployed. Jetzt alle 7 Functions sauber.
- **Status:** ✅ behoben 2026-07-21 (Repo `R3HR/Craft_log` + Functions)

## BUG-008 — Crafthelper-Daten seit April eingefroren

- **Symptom:** Pool-/Tier-Daten im Crafthelper (CraftLog) monatelang veraltet (Cache-Stand 05.04.).
- **Ursache (2-fach):** (1) `update-pool` upsertete ohne `on_conflict=rarity` — der Merge zielte auf den Primärschlüssel, jeder Lauf nach dem ersten scheiterte mit „duplicate key". (2) Es gab ohnehin keinen Zeitplan — niemand rief die Function regelmäßig auf.
- **Fix:** `?on_conflict=rarity` im Upsert (deployed 21.07.); Harvester ruft `update-pool` + `update-prices` jetzt täglich nach seinem Lauf auf.
- **Status:** ✅ behoben 2026-07-21 — Cache wieder aktuell (1.189 Spieler/Rarity)

## BUG-009 — Marktseite: Ladefehler + still kaputter Eligibility-Toggle

- **Symptom:** „ERROR: failed to load market data" nach der Ladezeit-Optimierung; außerdem reagierte der In-Season/Classic-Toggle seit 21.07. nicht (still, ohne Fehlermeldung).
- **Ursachen:** (1) `count=exact` über 80k Zeilen konnte in Timeout laufen; (2) Tippfehler `filterData()` statt `filterTable()` — im neuen Loader UND im Toggle vom 21.07. (dort crashte jeder Klick lautlos).
- **Fix:** Loader ohne count-Abfrage (lädt bis unvolle Seite, Fehler degradieren zu Teildaten statt Crash); Funktionsname korrigiert. Live verifiziert inkl. Toggle (8.183 Classic-Zeilen).
- **Lektion:** UI-Interaktionen nach Einbau einmal wirklich KLICKEN (Toggle war nie getestet worden); `node --check`/`new Function` fängt nur Syntax, keine ReferenceErrors.
- **Nachtrag (v3):** Die parallelen OFFSET-Abfragen liefen bei tiefen Offsets in DB-Timeouts → stillschweigend Teildaten (9k statt 38k). Umgestellt auf ID-Bereichs-Abfragen (PK-Index, konstant schnell). Dazu Seitenwechsel-Cache: Marktdaten 5 Min in der Cache API, Portfolio 10 Min in sessionStorage — Wechsel Markt↔Portfolio lädt nichts neu. Live verifiziert (38.303 Zeilen, Cache-Hit in <1s).
- **Status:** ✅ behoben 2026-07-22

## BUG-010 — Fantasie-Listing wurde zum FMV (Corrie Ndaba, 731 €)

- **Symptom:** Corrie Ndaba (Kilmarnock) stand mit FMV 731,23 € an der Spitze der Markttabelle — reale Sales lagen bei 2,94 €.
- **Ursache (2 Formel-Löcher):** (1) Ohne qualifizierte Sales (alle älter als das Fenster) fiel `calculateFMV` blind auf den Floor zurück — der Floor war aber ein 731-€-Wunschpreis-Listing. (2) Auch mit Sales konnte ein überteuerter Floor den Blend nach OBEN ziehen (35 % Gewicht).
- **Fix (FMV v3.1):** Ohne Sales → FMV null (ein Ask ist kein Marktpreis; Floor wird separat angezeigt). Floor ≥ Sales-Wert → Floor ignorieren (man verkauft durch Unterbieten zum Sales-Wert); Floor wirkt nur noch nach unten (Blend + Cap).
- **Hinweis:** Betroffene Alt-Werte korrigieren sich beim nächsten Queue-Durchlauf der jeweiligen Zeile; das Accuracy-Tracking wird den Effekt der Regeländerung im Bias sichtbar machen.
- **Status:** ✅ behoben 2026-07-22 (deployed)

## BUG-011 — Konservierte Troll-FMVs bei Spielern ohne Verkäufe

- **Symptom:** Rare-In-Season-Tabelle führte Karteileichen mit absurden Werten an (Denholm FMV = Floor = 1.999,99 € bei letzten Sales um 5 €; Fati 847 € ohne jeden Sale) — massiver Glaubwürdigkeitsschaden.
- **Ursache:** Der Updater behandelte „0 Sales von der API" als Fehlschlag und bumpte nur `updated_at` — alte FMV/Floor-Werte (aus der Vor-v3.1-Ära mit Floor-als-FMV) blieben dadurch für immer konserviert. Betraf v. a. frisch geflippte In-Season-Zeilen (neue Saison = noch keine Verkäufe).
- **Fix:** Leere Sales = gültiger Marktzustand → Zeile wird voll verarbeitet und überschrieben (fmv wird via v3.1 zu null, Floor aktualisiert, Sales-Spalten geleert). Nur echte API-Fehler bumpen noch konservierend.
- **Sofort-Bereinigung (SQL, optional):** siehe Session 26.07. — Verdachtszeilen nullen + epoch.
- **Status:** ✅ Code deployed 2026-07-26 — Bestandszeilen korrigieren sich beim nächsten Queue-Durchlauf

## BUG-012 — Nächtlicher „Deploy Crashed" (Railway, v. a. Update Rare)

- **Symptom:** Railway schickte jede Nacht eine „Deploy Crashed"-Mail für den Service `Update Rare` (Projekt faithful-gentleness). Andere Scarcities meist unauffällig.
- **Ursache:** Der Updater holt seine Batch mit `card_prices where scarcity=$1 order by updated_at asc limit $2`. Für diese WHERE+ORDER-Kombi fehlte ein Index → Postgres filtert+sortiert ~36k Zeilen. Unter nächtlicher Parallel-Last (3 Updater + Harvester gleichzeitig, `*/5`-Cron) lief die Query in den **statement_timeout (57014)**. Das Script wertete den Query-Fehler als fatal → `process.exit(1)`; wegen `restartPolicyType="never"` meldete Railway „Crashed". Am 28.07. live reproduziert (order-by-updated_at auf `limited` → 57014). Code/Config/Datenmenge aller drei Services sind identisch (~36k je Scarcity) → „nur Rare" liegt an Timing/Last bzw. evtl. einer rare-spezifischen Railway-Env-Var (BATCH_SIZE im Dashboard) — nicht am Code.
- **Fix:** (1) **Index** `card_prices(scarcity, updated_at)` → Queue-Query wird Index-Scan, kein Timeout mehr (eigentlicher, code-unabhängiger Fix): `migrations/2026-07-28_card_prices_queue_index.sql`. (2) **Resilienz:** Batch-Query mit 3× Retry+Backoff, danach sauberer `return` (exit 0) statt `process.exit(1)` — ein transienter DB-Timeout meldet keinen Crash mehr, der nächste Cron-Tick übernimmt. In Root + limited/rare/sr-Kopien synchron deployed.
- **Index eingespielt + verifiziert (28.07.):** Nach `create index idx_card_prices_scarcity_updated` fiel die Queue-Query bei `limited` von 3,28 s (vorher Timeout) auf konstant <1 s, alle Scarcities gleichauf (Rest = HTTP-Overhead). Root-Cause behoben; Code-Resilienz (Retry statt exit) zusätzlich deployed.
- **Cleanup erledigt (28.07.):** Die Alt-Ordner `limited/rare/sr/` (Voll-Kopien) wurden entfernt, nachdem via Railway Settings→Build bestätigt war, dass alle 3 Services aus dem Repo-Root bauen. `update-scarcity.mjs` existiert nur noch einmal → keine Mehrfach-Sync mehr.
- **Status:** ✅ geschlossen 2026-07-28 (Code deployed + Index eingespielt & verifiziert)

## BUG-018 — Diaet-DELETE starb still am Editor-Zeitlimit (1,17 Mio Duplikate blieben)

- **Symptom:** Nach der Diaet v2 fiel die DB nur 511→459 MB. Diagnose-Abfrage: 1.691.974 Zeilen, davon **1.171.962 Duplikate (69 %)** noch da — das DELETE war nie durchgelaufen, die Index-Drops danach schon.
- **Ursache (korrigiert nach dem 3. Fehlversuch):** Der SQL-Editor schickt einen Lauf als **EINE implizite Transaktion** — scheitert ein Statement, wird ALLES zurueckgerollt. Diaet v2 starb am grossen DELETE → auch Index-Drops/Rollup/pg_cron wurden zurueckgerollt. Der Swap starb am 2BP01 (Alt-Tabelle hat ein Vor-Repo-SERIAL; "including defaults" kopierte den nextval auf die ALTE Sequenz) → auch die fertige Kopie verschwand wieder ("price_history_neu does not exist" beim FIX-Versuch). Die beobachteten −52 MB kamen vom manuell gelaufenen VACUUM FULL (Index-Defragmentierung), nicht von der Diaet — diese Fehlzuordnung hat die Diagnose verzoegert.
- **Fix:** `2026-08-20_price_history_swap.sql` — bei 69 % Muell ist KOPIEREN billiger als Loeschen: Behalter in frische indexlose Tabelle, Tausch, zwei lebendige Indizes neu, Lockdown exakt reappliziert. Ersetzt auch das VACUUM FULL (neue Tabelle ist kompakt geboren — das VACUUM auf 296 MB waere vermutlich am selben Limit gescheitert).
- **Lektionen:** (1) Massen-DELETEs im SQL-Editor sind eine Falle — ab ~Hunderttausenden Zeilen: Tabellen-Swap oder Batches. (2) Nach JEDER Editor-Migration das Ergebnis MESSEN statt auf "Success" vertrauen — die Diagnose-Abfrage (Zeilen/Groesse/Duplikate) haette den Fehlschlag sofort gezeigt. (3) Eine neue Tabelle bekommt Default-Rechte — Lockdowns (BUG-012) muessen beim Swap explizit mitwandern.
- **Fix final:** `2026-08-20_price_history_swap_v2.sql` — ALLES in einem Lauf; die Ein-Transaktions-Eigenschaft macht den Swap atomar: Kopie, Default-Abloesung VOR dem Drop, Tausch, eigenes Identity, 2 Indizes, Lockdown, card_prices-Praefix-Drop, Rollup-Funktion + pg_cron. `_swap.sql` und `_swap_FIX.sql` sind obsolet.
- **Lektion dazu:** Editor-Laeufe sind atomar — Teil-Erfolge gibt es nicht, und was nach einem Fehler "noch da" wirkt, stammt aus einem ANDEREN Lauf. Effekte messen und einem konkreten Lauf zuordnen.
- **Vierte und letzte Erkenntnis — der eigentliche Ausloeser aller drei Fehlversuche:** Der Editor-Dialog **„mit RLS / ohne RLS"**. Jonas waehlte stets „mit RLS" — und `price_history` ist seit BUG-012 die einzige Tabelle mit VOLLVERRIEGELUNG (`force row level security`, null Policies). Im mit-RLS-Modus war sie fuer die Migrationen unsichtbar/gesperrt: die Diaet fand nichts zu loeschen, der Swap kopierte null Zeilen, alles rollte zurueck. **Unser eigener Sicherheitszaun sperrte den Admin aus.** Mit „ohne RLS" lief der v2-Swap in einem Durchgang.
- **Ergebnis (20.08., verifiziert):** DB **515 → 225 MB**. Lockdown auf der NEUEN Tabelle geprueft: anon → 401 permission denied ✓; `player_history` liefert lueckenlos bis 23.07. ✓; market_overview 339 ms ✓; market_leagues nach Swap-bedingtem Kalt-Ausreisser (1x 3,5 s) stabil 400–450 ms.
- **Lektion final:** Migrationen im SQL-Editor IMMER „ohne RLS" ausfuehren — der mit-RLS-Modus simuliert einen API-Besucher, und gegen abgeriegelte Tabellen scheitern dann sogar SELECTs, ohne dass die Fehlermeldung RLS erwaehnt.
- **Status:** ✅ gefixt und live verifiziert 2026-08-20. **Wiedervorlage erledigt 21.08.:** Historie-Punkte vom 20.08. (nach dem Swap) und 21.08. vorhanden (Yamal/Wirtz/Bellingham via player_history) — der Updater schreibt sauber in die neue Tabelle, kein Log-Check mehr noetig.

## BUG-017 — Hero-Boxen leer unter echtem Traffic (Overview + Zaehlung kalt ueber Timeout)

- **Symptom (Jonas, 20.08.):** "Players Tracked", beide Avg-FMV-Boxen und alle drei Accuracy-Boxen zeigen "—". Movers, Ranking, Chips, Tabelle laufen.
- **Zwei GETRENNTE Ursachen:**
  1. `market_overview` kalt 3,49 s → 500, Players-Tracked-Zaehlung kalt 3,61 s → 500. Beide lagen am Vortag knapp UNTER der 3-s-Grenze; mit dem ersten echten Traffic (19./20.08., 143 Views auf der Marktseite) ist der Cache umkaempfter und der jeweils erste Besucher reisst sie. Lehre zu BUG-015/016 dazu: **"knapp unter dem Timeout" ist kein Zustand, sondern eine Frist.**
  2. `fmv_accuracy_stats` → **404: View UND Basistabelle `fmv_accuracy` existieren nicht mehr.** Keine Migration im Repo enthaelt ein drop — die Tabelle wurde ausserhalb geloescht (vermutlich Dashboard). Als INC-004 dokumentiert, Klaerung mit Jonas offen.
- **Fix (zu 1):** `migrations/2026-08-20_overview_snapshot_and_visible_index.sql` — market_overview liest nur noch den Tages-Snapshot `market_daily` (6 Zeilen/Tag statt Live-Mittel ueber 20k Zeilen; Avg damit exakt deckungsgleich mit der Chip-Basis). Teil-Index `idx_cp_visible` exakt auf der Sichtbarkeitsregel macht die Zaehlungen zu Index-Only-Scans.
- **Status:** 🟡 Migration geschrieben — einspielen, danach Kalt-Messung; Accuracy haengt an INC-004

## BUG-016 — Marktseite bricht nach Server-Umbau sporadisch ab (fehlende Filter-Indizes)

- **Symptom (Jonas, 19.08.):** Kartenladen zeigt „öfters mal" error; Liga-Filter bricht ab. Reproduzierbar als Kalt/Warm-Muster.
- **Messung:** Standard-Seite 1 **kalt 3.653 ms** (→ ueber dem statement_timeout der anon-Rolle → 500), warm 661 ms. Der Fehler trifft den jeweils ersten Besucher nach Cache-Verfall — deshalb „sporadisch".
- **Ursache:** Jede Abfrage war ein Volldurchlauf ueber ~122k Zeilen. (a) Die or()-Sichtbarkeitsregel wird vom partiellen Index (`WHERE fmv is not null`) nicht impliziert → Postgres darf ihn nicht nutzen, selbst die Startseite scannt alles. (b) Liga/Verein/Namenssuche hatten gar keinen Index.
- **Fix:** `migrations/2026-08-19_market_filter_indexes.sql` — Voll-Index (eligibility, scarcity, fmv desc) OHNE Praedikat (liest ~50 statt 122k Zeilen), Liga- und Team-Indizes, Movers-Index (change_7d), Trigramm-Indizes (pg_trgm) fuer die ilike-Suche auf Name+Verein. Der alte partielle Index bleibt fuer die Markt-RPCs.
- **Lektion (Antwort auf Jonas' Frage „wir haben doch alle Spieler in Listen"):** Eine Tabelle ist eine Liste, kein Register. **Jede Spalte, nach der die Marktseite filtert oder sortiert, braucht ihren Index** — das gilt auch fuer kuenftige Filter (Nation, Alter): Spalte fuellen UND Index anlegen, sonst Volldurchlauf und ab kaltem Cache Timeout. Merksatz aus BUG-015 ergaenzt: Messungen kalt UND warm lesen — 661 ms warm verdeckte 3,7 s kalt.
- **Verifiziert nach Einspielen (19.08.):** Classic SR (vorher 500 nach 4,8 s) → 560–690 ms; Liga-Filter ~300 ms; Suche ~290 ms; Movers ~250 ms — davon je ~200–300 ms Netzwerklaufzeit. Kein 500 mehr. Achtung Messfalle: Die ERSTEN Aufrufe nach der Migration lagen bei 1,8–2,5 s (Erstberührung der frischen Index-Seiten) — erst die Wiederholung zeigt den Dauerzustand. Restrisiko: Sortierungen ohne eigenen Index (z. B. 24h %) brauchen kalt ~2,4 s, bleiben aber unter der Grenze; falls der Fehlergraph dort wieder ausschlaegt, Index nachziehen.
- **Status:** ✅ gefixt und live verifiziert 2026-08-19

## BUG-015 — Markt-RPCs seit 02.08. unbenutzbar (coalesce blockierte den Index)

- **Symptom:** `market_overview`, `market_leagues` und `market_facets` antworteten NIE — alle drei liefen in den statement_timeout (4,0–5,2 s, 57014). Der serverseitige Umbau der Marktseite lag deshalb zwei Wochen still, ohne dass es jemandem auffiel: die RPCs waren angelegt, aber nie benutzt.
- **Ursache 1 (die eigentliche):** Alle drei filterten mit `coalesce(cp.eligibility,'in_season') = p_elig`. Ein Funktionsaufruf auf der Spalte macht `idx_card_prices_elig_scarcity_fmv` unbenutzbar → Full Scan über ~122k Zeilen bei JEDEM Aufruf. Das `coalesce` schützte vor einem Fall, den es nicht gibt: **0 Zeilen haben `eligibility IS NULL`** (Schlüssel ist slug×scarcity×eligibility, der Updater setzt die Spalte immer).
- **Ursache 2:** `market_facets` scannte die Tabelle DREIMAL (drei `union all` über dieselben Zeilen). Gemessen kostet ein Scan **warm ~250 ms, kalt ~2,4 s** — bei den aktuellen Besucherzahlen ist der Cache meistens kalt, drei Scans rissen die Grenze also zuverlässig. Jetzt ein Durchlauf via `grouping sets`.
- **Ursache 3:** `market_overview` benutzte `percentile_cont(0.5)`, das je Gruppe alle Zeilen sortiert. Der Median kommt jetzt aus `market_daily` (dort ohnehin täglich berechnet).
- **Fix:** `migrations/2026-08-18_market_rpc_coalesce_fix.sql` (ersetzt die nie eingespielte `2026-08-02_market_overview_fix.sql`). Beim Einspielen kam **42P13** — `market_overview` gab vier Spalten zurück, die neue Fassung fünf (`median_as_of`); `create or replace` darf den Rückgabetyp nicht ändern, also `drop function` davor (ohne CASCADE, damit unerwartete Abhängigkeiten laut scheitern).
- **Verifiziert (18.08., als anon über PostgREST):** overview 2.497 ms kalt / **273 ms warm**, facets 2.239 / **522 ms**, leagues 478 / **351 ms** — alle auch kalt unter der 3-Sekunden-Grenze. Werte plausibel (Limited 7.488 Karten, Avg 5,89 €, Median 2,03 € vom 18.08.).
- **Lektion 1:** `coalesce()`/`lower()`/Casts auf einer gefilterten Spalte machen jeden normalen Index blind. Defensives `coalesce` gegen NULLs, die es gar nicht gibt, kostet dann den kompletten Index.
- **Lektion 2:** `explain analyze select * from <sql_function>()` zeigt nur `Function Scan` — der innere Plan bleibt verborgen. Zum Prüfen die Rumpf-Query direkt erklären oder über PostgREST **zeiten**.
- **Lektion 3:** Kalter Cache ist bei wenig Traffic der Normalfall, nicht der Ausreißer. Messungen immer kalt UND warm lesen; ein „warm 250 ms" verdeckt ein „kalt 2,4 s".
- **Status:** ✅ gefixt und live 2026-08-18. **Folgeaufgabe:** Marktseite im Frontend auf diese RPCs umstellen (15 MB → ~50 KB pro Besuch).

## BUG-014 — Header zeigt fremden Manager statt des eingeloggten Nutzers (Marktseite)

- **Symptom (Jonas, 18.08.):** Nach einer Manager-Suche steht oben rechts der Name des ANGESEHENEN Portfolios statt des eigenen — **ueber Sitzungen hinweg**, nicht nur bis zum Neuladen.
- **Ursache:** `index.html` malte den Profil-Button aus `localStorage['sorion_manager']` — das ist per Definition der **zuletzt angesehene** Manager, nicht die Identitaet. `msOpenFull()` schreibt bei jeder Suche den fremden Slug dorthin. Weil localStorage die Sitzung ueberlebt, blieb der fremde Name dauerhaft stehen.
- **Warum es durchrutschte:** Die Trennung `sorion_own` (Identitaet) vs. `sorion_manager` (Ansicht) kam am 01.08. — aber nur in `portfolio.html`. Die Marktseite hat ihren eigenen Header-Code; der alte Kommentar dort lautete noch woertlich „Profil-Button zeigt den gemerkten Manager". Der Fix vom 01.08. war also **unvollstaendig, nicht falsch**.
- **Fix (18.08.):** `index.html` liest jetzt `sorion_own`, faellt ohne Wert auf „◉ Profile" zurueck (nie auf einen fremden Namen) und gleicht bei bestehender Session gegen `profiles.sorare_slug` ab — dieselbe Logik wie `resolveOwnSlug()` im Portfolio. Malt sofort aus dem Cache, verfeinert danach.
- **Verifiziert:** Die gepatchte Funktion gegen einen Fake-localStorage laufen lassen — (a) verknuepft → eigener Name, (b) nur fremder Manager gemerkt → „◉ Profile", (c) leer → „◉ Profile". Alle drei bestanden. Keine Datenmigration noetig: `sorion_own` war nie falsch befuellt, nur die Lesestelle war die falsche.
- **Lektion:** Beide UI-Seiten haben eigenen Header-Code. Wer die Identitaetslogik anfasst, muss `index.html` UND `portfolio.html` pruefen — `grep -n "sorion_own\|sorion_manager" *.html` vor dem Abhaken.
- **Status:** ✅ gefixt 2026-08-18 (beide Kopien: `Sorion_pro/UI/` + `sorion-ui/`)

## BUG-013 — Liga-Filter/Ranking: vier UI-Fehler, die nur im Browser sichtbar waren

- **Symptom (Jonas, 31.07.):** (a) Liga-Dropdown ohne Funktion, (b) Ranking-Panel nur als leerer Platz, (c) Klick auf 🇩🇪 Bundesliga lieferte auch Sturm Graz und Rapid Wien, (d) Menü öffnete **hinter** der Spielertabelle.
- **Ursachen:**
  1. **CSS-Namenskollision:** Das neue Ranking-Panel nutzte `.lg-panel` — dieselbe Klasse wie das Länder-Dropdown, das `display:none` als Grundzustand hat. Panel blieb unsichtbar, obwohl die Rasterspalte Platz reservierte.
  2. **Doppelte `pickLeague`-Definition:** Die spätere (neue) Version überschrieb die des Dropdowns und referenzierte nie deklarierte Variablen (`leagueCountry`, `leagueSet`) → ReferenceError bei jedem Klick.
  3. **Land wurde verworfen:** `pickLeague` setzte `countryFilter = league ? null : country`, `filterTable` verglich nur den Namen. Sorare vergibt denselben Liganamen mehrfach (24 Fälle: „Bundesliga" DE+AT, „Premier League" in 9 Ländern).
  4. **Stapel-Kontext:** `.controls` und `.table-wrap` erzeugen beide über die `fadeUp`-Animation (transform) einen Stapel-Kontext auf Ebene 0. Ohne z-index gewinnt der spätere im DOM → Tabelle über dem Menü, unabhängig vom z-index *innerhalb* des Dropdowns.
- **Fix:** eigene `lr-*`-Klassen fürs Ranking; Duplikat entfernt und ans bestehende Auswahl-Modell angebunden; Land wird mitgeführt und geprüft — **Pflicht nur bei mehrdeutigen Liganamen** (zur Laufzeit aus den Daten ermittelt), bei eindeutigen Namen bleiben Zeilen ohne Land erhalten und werden im Ranking zugeschlagen; `.controls` bekommt `position:relative; z-index:40`, `.table-wrap` `z-index:1`.
- **Lektion (Wiederholung von BUG-009):** `new Function`/`node --check` finden weder ReferenceErrors noch CSS-Kollisionen noch Stapel-Fehler. **UI-Änderungen an dieser Seite ab jetzt lokal servieren und wirklich klicken** (`node`-Einzeiler als Static-Server + Browser). Verifiziert wurde: DE 236 Treffer (nur `de`), AT 90 (nur `at`), NL 188; Ranking-Klick filtert und hebt auf; `elementFromPoint` im gesamten Überlappungsbereich → Menü oben.
- **Status:** ✅ behoben 2026-07-31 (alle vier Punkte live verifiziert)

---

## BUG-020 — Herz-und-Nieren-Pruefung 22.08.: Sparkline-Nachlader, Kalt-Abfragen, Sync-Knopf (behoben)

- **Anlass:** Jonas: „Pruefe alle Funktionen auf Herz und Nieren." 54 API/Sicherheits-Pruefungen (anonymer Schluessel) + Live-Klicktests aller Seiten + CraftLog.
- **Funde (Frontend, alle behoben 22.08.):**
  1. `loadVisibleHistory` stuerzte bei Re-Render ab (`closest('td')` null → Uncaught TypeError in der Live-Konsole). Auf dem **Handy** traf es den ersten Treffer (Karten haben kein `<td>`) → **gar keine Sparkline-Nachladung auf Mobil**. Dazu liefen alte Schleifen weiter: 76 statt 50 `player_history`-Aufrufe pro Sitzung. Fix: Generationszaehler + Null-Guards + Karten-Host.
  2. „Last Updated"-Abfrage (`order=updated_at.desc` ueber die ganze Tabelle) **4,5 s kalt → 500**. Fix: `scarcity=eq.limited` nutzt den Index `(scarcity, updated_at)`.
  3. Exakte Trefferzahl (`count=exact`) **4,2 s kalt → 500** und IO-Fresser. Fix: `count=estimated` (exakt bei kleinen Mengen, Planer-Schaetzung bei grossen).
  4. Movers bei Rarity „All"/Classic **4,6 s kalt → 500** (kein Index mit eligibility-Praefix). Fix: `idx_cp_elig_ch7` (in der SEC-004-Migration).
  5. Portfolio: Sync-Knopf fuer Fremde sichtbar → „Sync failed"-Alert. Fix: nur fuer den eingeloggten Besitzer.
- **Sicherheit:** SEC-004 (interne Funktionen anonym aufrufbar) → INCIDENTS.md, eigene Migration.
- **Kosmetik, nicht behoben (Edge Functions, Deploy noetig):** `sorare-oauth` unbekannte Action → 500 statt 400; `userinfo` ohne Token → 200 `{}`; `add-missing-players` leerer Body → 200; `get-pool` ohne JSON-Body → 500 „Unexpected end of JSON input". Alle harmlos.
- **Beobachtung (Produktentscheidung, offen):** `profile.html` ist komplett deutsch (Anmelden/Registrieren/Passwort), der Rest von sorion.pro englisch. CraftLog hat keine Discord-Fahne.
- **Gruen (zur Ehrenrettung):** Tabellen-Lockdowns (price_history/analytics 401; profiles/sorare_users/watchlist/squad_tokens/squad_discord_users leer per RLS), MVs nicht direkt lesbar, OpenAPI-Wurzel verlangt Secret-Key, Edge Functions (update-pool/update-prices 403, squad-poll 403, get-analytics/delete-account 401, sync-portfolio force 403, track Whitelist 400). Marktseite: alle Filter, Suche, Sortierung inkl. Umschaltung, Pagination, Modal, Classic/In-Season, Rarity „All". Portfolio: 297 Karten, Stats, NET/GROSS (Wert bewusst brutto, nur P&L netto — dokumentierte Entscheidung), Trade History, Winners-Filter, Karten-Detail mit Break-even, Manager-Suche, Header-Identitaet. CraftLog: Login-Gate, Sprachen, Impressum-Link, keine Fehler.
- **Status:** ✅ alles behoben und live verifiziert 2026-08-22 (inkl. SEC-004)

## BUG-019 - Discord-Meldung geht verloren, wenn Discord drosselt (22.08.) - BEHOBEN

- **Symptom:** 10 von 10 Aufstellungen standen korrekt in der DB, der Bot meldete aber nur 9 - `andreihaha` fehlte komplett (Befund Jonas).
- **Ursache:** `notifyOnce` in `squad-poll` schrieb den Dedup-Schluessel in `squad_notifications` **vor** dem Discord-Post und pruefte die Antwort **nicht**. Discord drosselt Webhooks bei ~5 Anfragen/2 s; beim ersten Lauf gingen ~10 Nachrichten im Schwall raus. Ein Post lief in ein **429**, der Schluessel war aber schon gesetzt -> nie wieder ein Versuch. Die Meldung war dauerhaft verloren.
- **Nicht betroffen:** Die Datenerfassung. Alle 10 Manager waren korrekt in `squad_lineup_log` - nur die Benachrichtigung fehlte.
- **Fix (deployed 22.08.):** `notifyOnce` prueft jetzt die Discord-Antwort. Bei 429 wird `retry_after` abgewartet und **einmal erneut** gesendet; schlaegt es endgueltig fehl, wird der **Schluessel wieder geloescht**, sodass der naechste Poll es erneut versucht. Zusaetzlich 400 ms Pause nach jedem erfolgreichen Post, um Schwaelle zu entzerren.
- **Lektion:** Ein Dedup-Schluessel darf erst dann endgueltig gelten, wenn die Zustellung bestaetigt ist - sonst wird aus "genau einmal senden" ein "hoechstens einmal senden".

---

## BUG-020 - Beim Spieltagsstart fielen Snapshot und Discord-Meldung aus (23.08.) - BEHOBEN

- **Symptom:** Neue Stage 5 war offen, `parisboemboem` wurde vom Cron um 09:50 (Berlin) korrekt ins Log geschrieben - aber es gab **weder Snapshot noch Discord-Meldung**. Die Meldung kam erst um 09:57 durch einen manuellen Poll.
- **Ursache:** Snapshot, Umstellungs-Erkennung und Benachrichtigungen haingen an `step.state === 'LINEUP_SET'`. Das Log-Schreiben dagegen nicht. Beim Uebergang von einer abgeschlossenen zur naechsten Stage steht der Step kurz in einem anderen Zustand - in diesem Fenster wurden Lineups erfasst, aber nicht gemeldet.
- **Auswirkung:** Bis zu 10 Minuten Verzug (der naechste Cron-Lauf holt es nach), kein Datenverlust.
- **Fix (deployed 23.08.):** Gemeinsames Kriterium `isActive = state !== 'CLAIMED' && state !== 'CLAIMABLE'` fuer alle drei Stellen. Damit greifen Snapshot und Meldung, sobald ein Step Lineups hat und noch nicht abgeschlossen ist - unabhaengig vom genauen Zwischenzustand.
- **Nebenbefund (Diagnose-Falle):** Die Function speichert und meldet in **UTC**; Berlin ist +2. Bei der Fehlersuche wirkten die Zeiten dadurch zunaechst falsch (07:50 UTC = 09:50 Berlin, passend zur Aufstell-Freigabe um 09:00). `status` gibt weiterhin UTC aus - beim Lesen umrechnen.
- **Zusaetzlich:** `status` liefert jetzt die letzten 15 gesendeten Meldungen (`lastNotifications`), damit sich so etwas kuenftig in einem Aufruf pruefen laesst.

---

## BUG-021 - Cap-Stau: derselbe Manager wurde mehrfach angezaehlt (24.08.) - BEHOBEN

- **Symptom (Jonas):** Budimir stand in **7** Lineups. Der Bot benannte bei jedem der drei Uebercap-Aufsteller **denselben** Manager (Enexxx) als denjenigen, der tauschen muss - obwohl der nur einmal tauschen kann.
- **Ursache:** Fuer jeden Spaetaufsteller wurde unabhaengig "der Schwaechste der ersten vier" berechnet. Ohne Gedaechtnis darueber, wer bereits verdraengt wurde, faellt die Wahl jedes Mal auf dieselbe Person. Bei genau 5 Kopien fiel das nicht auf - erst ab 6 entsteht der Stau.
- **Fix (deployed 24.08.):** Aufloesung als **Kette**. Der sichere Kreis ist jetzt veraenderlich: Ein gueltiger Claim entfernt den Verdraengten und nimmt den Claimenden auf. Der naechste Claim trifft damit automatisch den **naechstschwaechsten**. Jeder Manager wird genau einmal benannt.
- **Verifiziert per Simulation (7 Kopien):** drei verschiedene Betroffene, Endzustand = die vier hoechsten Boni. Tie-Break bestaetigt: bei gleichem Bonus weicht der **besser** platzierte Manager (Platz 8 vor Platz 10).
- **Nebeneffekt:** Die Meldung zeigt jetzt zusaetzlich das Feld "Currently in" - wer nach dem Claim tatsaechlich noch drin ist. Damit ist der Stand nach jeder Kettenstufe im Channel nachvollziehbar.

---

## BUG-022 - Erinnerung widersprach der Claim-Meldung (24.08.) - BEHOBEN

- **Symptom (Jonas):** Die 30-Minuten-Erinnerung schrieb *"Budimir - ffgaj (14%) must claim @McBeast (5%) now, or line up someone else"* - obwohl (a) der Bot laut Ansage selbst claimt und (b) die `overview`-Ausgabe zur selben Zeit **maisonpanda** als Betroffenen nannte, nicht McBeast.
- **Ursache 1 (falsche Namen):** Der Erinnerungs-Block rechnete noch mit der alten Formel `weakest = min(effBonus) der ersten vier` - **ohne Kette** (BUG-021) und **ohne Leaderboard-Tie-Break**. Zwei Codestellen, die dasselbe berechnen sollten, waren auseinandergelaufen.
- **Ursache 2 (falscher Text):** Die Formulierung stammte aus der Zeit vor der Auto-Claim-Entscheidung vom 22.08. und forderte den Manager auf, selbst zu claimen.
- **Ursache 3 (gefunden bei der Analyse):** Der Dedup-Schluessel der Claim-Meldung lautete `claim:<step>:<spieler>:<claimer>` - **ohne Ziel**. Tauscht der Betroffene und rueckt ein anderer Manager als Schwaechster nach, aendert sich das Ziel, aber es ging **keine neue Meldung** raus. Der Claim blieb auf dem alten Namen stehen.
- **Fix (deployed 24.08.):** (1) Erinnerung nutzt jetzt exakt dieselbe Kettenlogik inkl. Tie-Break. (2) Text umgestellt auf *"claimed by X → @Y has to swap out"* bzw. *"has no valid claim → line up someone else"*, Ueberschrift jetzt "Cap conflicts - action needed before the deadline". (3) Dedup-Schluessel um das Ziel erweitert: `claim:<step>:<spieler>:<claimer>:<ziel>` - ein Zielwechsel loest eine neue Meldung aus.
- **Lektion:** Dieselbe Regel an zwei Stellen implementiert = garantierte Divergenz. Kuenftig fuer Cap-Aufloesung nur EINE Funktion, die Claim-Meldung, Erinnerung und `overview` gemeinsam nutzen.

---

## BUG-023 - Tie-Break war stillschweigend AUSSER KRAFT (24.08.) - BEHOBEN

- **Symptom (Jonas):** Der Bot forderte **McBeast** auf, Budimir zu tauschen. Richtig waere **MaisonPanda** gewesen: beide hatten exakt +5 % Bonus, MaisonPanda steht im Leaderboard auf **Platz 7**, McBeast auf **Platz 8** - bei Gleichstand muss der BESSER platzierte weichen (Regel 6.2).
- **Ursache:** Tippfehler mit stiller Wirkung. Im Claim-Block stand `lbPos(r) < lbPos(m)` - `lbPos` erwartet aber einen **Slug**, nicht den Datensatz. Beide Aufrufe lieferten den Fallback **999**, `999 < 999` ist falsch, also blieb schlicht das erste Element der Liste stehen - der zeitlich Erste (McBeast). **Der Tie-Break war damit komplett wirkungslos, ohne dass ein Fehler auftrat.** Die Reihenfolge sah nur zufaellig plausibel aus.
- **Warum es nicht auffiel:** Die `overview`-Action und der Erinnerungs-Block hatten die Zeile korrekt (`lbPos(r.manager_slug)`) und lieferten die richtige Antwort - nur die Claim-Meldung nicht. Dieselbe Divergenz-Falle wie BUG-022.
- **Fix (deployed 24.08.):** `lbPos(r.manager_slug) < lbPos(m.manager_slug)`.
- **Folge fuer Runde 22 (23./24.08.):** Budimir blieb mit **5 aktiven Aufstellungen** gesperrt (mcbeast +5 %, maisonpanda +5 %, parisboemboem +10 %, namiunk_022 +13 %, ffgaj +14 %). Weichen haette **maisonpanda** muessen; angesprochen wurde McBeast. **Captain-Entscheidung noetig**, wie die Runde gewertet wird - der Bot hat den Falschen informiert.
- **Lektion:** Ein Fallback-Wert (`?? 999`) macht aus einem Typfehler ein stilles Fehlverhalten. Bei Nachschlage-Funktionen kuenftig entweder streng typisieren oder unbekannte Schluessel protokollieren, statt sie stumm auf einen Standardwert zu setzen.

---

## BUG-024 - Leaderboard-Tie-Break galt nicht fuer die Claim-Berechtigung (25.08.) - BEHOBEN

- **Symptom (Jonas):** Zwei Meldungen, beide falsch. Der Bot forderte **namiunk_022** auf, Patrick Berg und Jens Petter Hauge zu ersetzen ("bonus is not higher"). Richtig: Nami **darf beide behalten**, weil er im Leaderboard auf **Platz 10** steht und damit bei gleichem Bonus jeden schlaegt. Weichen mussten **andreihaha** (#4, Patrick Berg) und **jr3hr** (#6, Hauge).
- **Ursache:** Die Claim-Berechtigung pruefte nur `effBonus(spaeter) > effBonus(ziel)` - also **echt hoeher**. Der Leaderboard-Tie-Break wurde ausschliesslich INNERHALB der sicheren Vier angewandt (wer von ihnen der Schwaechste ist), nicht fuer die Frage, ob der Spaete ueberhaupt claimen darf. Bei Gleichstand fiel der Claim damit immer aus - obwohl Regel 6.2 die Platzierung als vollwertigen Tie-Break vorsieht.
- **Fix (deployed 25.08.):** Eine zentrale Funktion `beats(a, b)` = "a darf gegenueber b behalten": hoeherer Bonus gewinnt; bei gleichem Bonus behaelt der im Leaderboard **tiefer** platzierte. Sie wird jetzt an **allen drei** Stellen genutzt (Claim-Meldung, Erinnerung, `overview`) - zusammen mit `weakestIn()` und `whyNot()` fuer die Begruendungstexte.
- **Verifiziert:** Simulation beider Faelle liefert exakt das von Jonas genannte Ergebnis; die Live-`overview` nach dem Deploy ebenfalls (andreihaha und jr3hr muessen weichen).
- **Lektion (dritter Fall dieser Art nach BUG-022/BUG-023):** Dieselbe Regel war an drei Stellen implementiert. Erst BUG-022 (unterschiedliche Formeln), dann BUG-023 (Tippfehler in einer Kopie), jetzt BUG-024 (unvollstaendige Regel in allen Kopien). **Konsequenz: Wertigkeits-Vergleiche laufen ab sofort ausschliesslich ueber `beats()`/`weakestIn()`** - keine lokalen Neuimplementierungen mehr.

---

## BUG-025 - Liga blieb beim Vereinswechsel am alten Verein kleben (25.08.) - BEHOBEN

- **Symptom (Nutzer-Report via Jonas):** Unter Englands Ligen wirkten 1. und 2. Liga vermischt: Im Premier-League-Filter standen Spieler von Championship-Clubs und umgekehrt. Befund: Leicester-Spieler verteilt auf "Premier League", "Championship", "Ligue 1" und "1. SNL"; weltweit **228 Clubs** mit gemischten Liga-Zeilen.
- **Ursache 1 (Kern):** Der Updater schrieb `team_name`/`league_name`/`league_country` einzeln und jeweils **nur wenn nicht-null**. Sorare liefert fuer manche Clubs (Leicester, Wigan, alle U19/U21/II-Teams) `activeClub.domesticLeague = null`. Wechselte ein Spieler dorthin, wurde das Team aktualisiert, die **Liga des ALTEN Vereins blieb stehen** - Ipswich-Abgaenge standen als Leicester-Spieler in der Premier League, Swansea-Abgaenge in der Championship.
- **Ursache 2 (Nebenbefund):** Sorare hat Ligen teils **umbenannt** (HNL -> SuperSport HNL, MLS -> Major League Soccer, Ligue 2 -> Ligue 2 BKT, First Division A -> Jupiler Pro League ...). Altbestand trug die alten Namen, frisch beruehrte Zeilen die neuen -> zusaetzliche Mischung. Club- und Spieler-Endpunkt liefern dabei nicht mal denselben Namen.
- **Fix (25.08.):** (1) `update-scarcity.mjs`: Sobald ein `activeClub` vorhanden ist, werden Team UND Liga-Felder **als Einheit** geschrieben - auch auf null. Liga-Land faellt auf das Club-Land zurueck, damit ligalose Clubs unterm Land filterbar bleiben. (2) Gleicher Fallback in `sync-club-rosters.mjs`. (3) Einmal-Reparatur `tools/repair-club-leagues.mjs` (via `railway run`): setzt alle Zeilen der 228 gemischten Clubs auf die Live-Wahrheit von Sorare. Danach heilt der normale Tageszyklus jede kuenftige Drift selbst.
- **Verifiziert:** DB-Werte fuer Burnley/Ipswich/Leeds gegen Sorare live geprueft (identisch); UI-Filterpfade (Menue, Ranking, eq-Query) waren korrekt - es war ein reines Datenproblem.
- **Lektion:** "Nur schreiben wenn nicht-null" konserviert bei zusammengehoerigen Feldern (Team+Liga) einen halb-alten Zustand. Zusammengehoerige Felder immer als Einheit schreiben, Leerwerte eingeschlossen.

---

## BUG-025 - Entwarnung blieb aus, wenn ein ANDERER den Konflikt loeste (26.08.) - BEHOBEN

- **Symptom (Jonas):** Sorare | MA haette laut Bot den Torwart wechseln muessen. Stattdessen zog **jr3hr** seine eigene Kopie - der Cap war damit ebenfalls eingehalten. Der Bot meldete dazu **nichts**: kein Hinweis, dass der Fall erledigt ist.
- **Ursache:** Die Entwarnung prueft nur, ob **genau der angesprochene Manager** den Spieler nicht mehr aufgestellt hat (`rows.some(r => r.manager_slug === tgt)` -> `continue`). Loest jemand anderes den Konflikt, bleibt das Ziel in der Liste und der Block bricht ab. Die Sicht war "hat der Angesprochene gehorcht?" statt "ist das Problem geloest?".
- **Fix (deployed 26.08.):** Der Konflikt gilt als geloest, wenn **entweder** der Angesprochene getauscht hat **oder** der Spieler wieder im Rahmen ist - unabhaengig davon, wer umgestellt hat. Der tatsaechliche Verursacher wird aus dem juengsten `removed_at`-Eintrag ermittelt und in der Meldung genannt. Loeste jemand anderes den Fall, ergaenzt der Text ausserdem: "<ZIEL> did not have to swap in the end." - damit der Angesprochene sieht, dass fuer ihn nichts mehr zu tun ist.
- **Lektion:** Bestaetigungen sollten am **Zustand** haengen, nicht am erwarteten Verhalten einer bestimmten Person. Sonst bleibt jede Loesung unbemerkt, die anders zustande kommt als vorgesehen.

---

## BUG-026/027 - Entwarnung nannte den falschen Tauscher (26.08.) - BEHOBEN

- **Symptom (Jonas):** Zwei identische Entwarnungen fuer Kylian Mbappe - beide "PARISBOEMBOEM swapped out Kylian Mbappe", einmal mit "Claim by FFGAJ", einmal mit "Claim by SORARE-MA". Der Spieler wurde aber nur **einmal** getauscht.
- **Ursache:** Die Entwarnung lief **je Claim-Meldung**. Standen fuer einen Spieler zwei Claims offen (weil zwei Manager ueber dem Cap waren), erzeugte ein einziger Tausch zwei Meldungen mit identischem Inhalt.
- **Fix (deployed 26.08.):** Ist der Spieler nach dem Tausch **wieder im Rahmen**, gibt es genau **eine** Meldung pro Spieler (Schluessel `done:<step>:<player>`), die alle offenen Claims gebuendelt als erledigt ausweist ("Claims by FFGAJ, SORARE-MA settled"). Nur solange der Spieler **weiterhin ueber dem Cap** ist, wird weiter je Angesprochenem gemeldet - dort ist die Einzelmeldung ja die Information, dass noch jemand dran ist.
- **Zusatz:** Wer trotz Claim nicht tauschen musste, wird namentlich entlastet ("X and Y did not have to swap in the end").

**Nachtrag 26.08. (Korrektur des ersten Fixes):** Mein erster Ansatz - alle Claims zu EINER Meldung zusammenzufassen - war falsch. Jonas: *"Wenn es 2 Claims gab, haette es auch 2 Meldungen geben muessen. Aber nicht 2x vom gleichen Spieler. Paris kann nicht 2x Mbappe ausgewechselt haben."*

**Der eigentliche Fehler:** Die Schleife lief ueber die **Claims** und setzte fuer jede denselben "letzten Tauscher" (`removedRows[0]`) als Verursacher ein. Bei zwei Claims stand deshalb zweimal PARISBOEMBOEM, obwohl er nur einmal getauscht hatte.

**Richtige Loesung:** Die Meldung haengt jetzt am **Tausch-Vorgang**, nicht am Claim - ein Tausch, eine Meldung, mit dem tatsaechlichen Namen (Schluessel `done:<step>:<player>:<manager>`). Zwei Tausche ergeben zwei Meldungen mit den jeweils richtigen Namen; ein Tausch ergibt eine. Zusaetzlich:
- Wer ohne Aufforderung getauscht hat, bekommt "Solved without being asked - thanks."
- Wer angesprochen wurde, aber dank eines anderen nicht mehr tauschen muss, bekommt eine eigene Entlastung (`spared:<step>:<player>:<manager>`): "you don't have to swap X any more."

**Lektion:** Ereignismeldungen an das **tatsaechliche Ereignis** haengen (hier: der Tausch), nicht an den Ausloeser, der es angefordert hat. Sonst stimmt die Anzahl der Meldungen, aber nicht ihr Inhalt.

---

## BUG-028 - Entwarnung meldete jeden spaeteren Kaderwechsel (26.08.) - BEHOBEN

- **Symptom (Jonas):** Zwei Entwarnungen fuer Marc Cucurella mit dem Zusatz "is back within the cap (**2/4**)". Bei 2 von 4 ist der Konflikt laengst erledigt - die Meldungen waren voellig irrelevant.
- **Ursache:** Die Schleife lief ueber **alle** Entfernungen eines Spielers, fuer den es irgendwann Claims gab. Cucurella stand einmal ueber dem Cap (2 Claims), danach tauschten nach und nach vier Manager - und **jede** dieser Entfernungen loeste eine Entwarnung aus, obwohl der Konflikt nach den ersten beiden geloest war. Der Bot unterschied nicht zwischen "Tausch, der den Konflikt aufloest" und "normaler Kaderwechsel danach".
- **Fix (deployed 26.08.):** Es werden nur noch so viele Tausche gemeldet, wie es Claims gab (`removedRows.slice(0, claims.length)`) - genau die Anzahl, die zur Aufloesung noetig war. Alles danach ist ein gewoehnlicher Wechsel und bleibt unerwaehnt.
- **Lektion (vierter Fall in dieser Ecke, nach BUG-025/026/027):** Die Meldungslogik braucht nicht nur den richtigen **Ausloeser**, sondern auch ein **Ende**. Ein Ereignis, das einmal relevant war, bleibt es nicht dauerhaft - jede Ereignismeldung braucht eine Bedingung, ab wann sie nicht mehr gilt.

---

## BUG-029 - report lieferte eine zufaellige Runde (27.08.) - BEHOBEN

- **Symptom (Jonas):** Der Cowork-Leaderboard-Bot konnte die Runde nicht auswerten - "die Stage wurde wohl nicht als beendet deklariert". Jonas musste wieder Screenshots schicken.
- **Ursache:** Die `report`-Action waehlte die Runde mit `rowsAll[0].step_id` bei `order=updated_at.desc`. Der Poller aktualisiert aber bei **jedem** Lauf die Zeilen **aller** Steps - alle haben damit praktisch denselben `updated_at`, die Sortierung ist ein Gleichstand und der Gewinner **zufaellig**. Mal kam die fertige Runde, mal die noch laufende (ohne Scores, state LINEUP_SET). Genau das sah der Cowork-Bot als "nicht beendet".
- **Fix (deployed 27.08.):** Die Runde wird jetzt deterministisch gewaehlt - die **zuletzt gespielte abgeschlossene** Runde, bestimmt ueber den juengsten Aufstellungszeitpunkt (`max(first_seen_at)` je Step aus `squad_lineup_log`). Abgeschlossen = CLAIMED, CLAIMABLE oder FAILED. Gibt es keine fertige Runde, faellt der Report auf die offene zurueck.
- **Zusaetzlich:** Zwei neue Felder fuer den Cowork-Bot - **`round.final`** (boolean: darf gewertet werden, ohne auf einzelne Zustandsnamen pruefen zu muessen) und **`openRound`** (die gerade laufende Runde, falls vorhanden). Damit muss der Konsument keine Zustandslogik nachbauen.
- **Verifiziert:** drei Abrufe hintereinander liefern identisch Stage 3, `final=true`, 10/10 Scores - vorher wechselte das Ergebnis.
- **Lektion:** `order by` auf einem Feld, das fuer alle Zeilen gleichzeitig geschrieben wird, ist keine Sortierung, sondern ein Muenzwurf. Fuer "die neueste Runde" braucht es einen Zeitstempel, der die Runde beschreibt - nicht einen, der beim letzten Schreibvorgang entsteht.

---

## BUG-030 - Saison-Stand veraltete strukturell (27.08.) - DAUERHAFT BEHOBEN

- **Symptom (Jonas):** "kann es sein, dass der bot mit veralteten leaderboard Daten arbeitet?" - Der Stand war bis Runde 21 geseedet, seither gespielte Runden fehlten. Betroffen war nicht nur die Anzeige, sondern der **Tie-Break bei gleichem Bonus**: Bei Gleichstand behaelt der schlechter Platzierte den Spieler - stand die Platzierung falsch, entschied der Bot **falsch**, wer tauschen muss.
- **Ursache (die eigentliche):** Der Punktestand war ein **gespeicherter Wert** (`squad_season_state`), der nach jeder Runde haette fortgeschrieben werden muessen. Genau diese Fortschreibung existierte nie. Jede Korrektur hielt nur bis zur naechsten Runde - das Problem kam garantiert wieder. BUG-023 war derselbe Fehler an anderer Stelle.
- **Fix (deployed 27.08.):** Der Punktestand wird **nicht mehr gespeichert**, sondern bei **jedem Abruf** aus den Rohdaten neu gerechnet (`computeStandings()`):
  - `squad_history_rounds` / `squad_history_results` - Historie R1-R23, einmalig geseedet, unveraenderlich
  - `squad_step_scores` + `squad_step_rounds` - jede abgeschlossene Runde, Nummer automatisch beim Rundenende vergeben
  - `squad_penalties` - Cap-Strafen des Captains
  - Regeln: Platzierungspunkte [10,9,8,6,5,4,3,2,1,0], Stage-Bonus nur fuer Top 3 und nur bei geschafftem Ziel, Ø ueber alle gewerteten Runden, Sortierung Punkte -> Ø
- **Alle drei Verbraucher lesen jetzt dieselbe Berechnung:** `season`, `report.standings` und der **Tie-Break im Poller**. Damit kann keiner mehr abweichen (die Ursache von BUG-022/023/024 war genau diese Mehrfach-Implementierung).
- **Verifiziert:** Ohne laufende Runden reproduziert die Berechnung R23 exakt (ParisBoemboem 152 P / Ø 353,25; Sorare | MA auf Platz 4). Nach Zuordnung der Runde 24 steht Paris bei 164 P - der erwartete Wert. Ein Poll-Lauf danach vergab **keine** neuen Nummern (idempotent).
- **Gegenprobe am offiziellen Board (27.08., nach R24):** alle 10 Manager deckungsgleich in Punkten und Ø, Stage Clears 6/5/5/3/1 und Squad Ø 1168,63 exakt, Auf-/Absteiger-Pfeile identisch. Die Berechnung ist damit gegen 24 Runden geprueft.
- **Lektion:** Ein gespeicherter abgeleiteter Wert braucht einen Pfleger. Fehlt der, veraltet er nicht *vielleicht*, sondern **sicher**. Wo die Rohdaten vorhanden sind, ist Neuberechnung bei Abruf die einzige Bauart, die nicht veralten kann.

---

## BUG-031 - Entwarnung ging an Manager, die nie aufgefordert wurden (27.08.) - BEHOBEN

- **Symptom (Jonas):** "Die blauen nachrichten machen kein sinn. beide manager mussten nicht wechseln. wurden auch nicht vom bot zum wechseln alamiert." PARISBOEMBOEM bekam "you don't have to swap **Raphinha** any more", ENEXXX dasselbe fuer **Lamine Yamal** - beide hatten nie eine Aufforderung erhalten.
- **Ursache:** Die Entwarnung leitete den Empfaenger aus dem **Dedup-Schluessel** ab (`claim:<step>:<player>:<claimer>:<target>`, letztes Segment = Ziel). Der Schluessel endet aber **auch bei abgelehnten Claims** auf den Ziel-Manager - obwohl dort der **Claimer** angeschrieben wird ("line up a different player") und das Ziel **gar nichts erfaehrt**. Jeder abgelehnte Claim erzeugte damit einen Phantom-Empfaenger.
- **Belegt an den echten Daten:** Raphinha hatte zwei Claims - abgelehnt (sorare-ma, Bonus niedriger als parisboemboem) und gueltig (andreihaha → ffgaj). Angeschrieben wurden sorare-ma und ffgaj, **beide tauschten**. Die Entwarnung ging trotzdem an parisboemboem, weil dessen Name im Schluessel des **abgelehnten** Claims stand. Bei Lamine Yamal dasselbe Muster (abgelehnt: sorare-ma, Phantom: enexxx), ebenso bei Ginter um 11:30 (Phantom: ffgaj).
- **Fix (deployed 27.08.):** Der Empfaenger kommt jetzt aus der gespeicherten **Nutzlast**, nicht aus dem Schluessel. Sie unterscheidet sauber: gueltiger Claim → `{claimer, target}`, abgelehnt → `{claimer, reason}`. Daraus ergibt sich pro Claim, **wer handeln sollte**: bei gueltigem Claim das Ziel (muss tauschen), bei abgelehntem der Claimer (muss anders aufstellen). Zusaetzlich bekommt niemand eine Entwarnung, der selbst getauscht hat - dafuer gibt es die gruene Meldung. Keine Schluessel geaendert, also keine Nachzuendung alter Meldungen.
- **Lektion:** Der Dedup-Schluessel ist eine **Identitaet**, keine Datenquelle. Wer Fachlogik aus Schluesselbestandteilen rekonstruiert, uebernimmt stillschweigend auch die Faelle, fuer die das Segment etwas anderes bedeutet. Die Nutzlast, die beim Senden ohnehin mitgeschrieben wird, sagt eindeutig, was gemeint war.
- **Nebenbei:** `status` akzeptiert jetzt `like`, `payload` und `limit` - damit lassen sich Meldungen gezielt nachvollziehen (genau so wurde dieser Bug belegt).

---

## BUG-032 - Cowork-Bot las eine 14 Stunden alte Antwort (27.08.) - UMGANGEN

- **Symptom:** Der Cowork-Leaderboard-Bot meldete abends unveraendert Runde 22 (Stage 1, Ziel 700), Standings mit 23 Runden und ParisBoemboem bei 152, dazu "das Feld `final` existiert nicht". Er schloss daraus auf einen fehlgeschlagenen Deploy und empfahl einen Blick in die Function-Logs.
- **Gegenprobe:** Drei bzw. sechs Abrufe des Endpoints von hier - jedes Mal Stage 4, `final: true`, Standings mit 25 Runden, ParisBoemboem 176 P. Neu eingefuegtes Feld **`generatedAt`** wechselte im Sekundentakt. `CF-Cache-Status: DYNAMIC`, also kein Cloudflare-Cache.
- **Beweis der Herkunft seiner Daten:** Der von ihm gemeldete `squadScore` **1151.24** ist exakt die Top-3-Summe von R22 (411.70 + 381.40 + 358.14). Es waren also echte Daten unseres Endpoints - nur aus einer Antwort von **heute frueh (updatedAt 07:10:02)**, vor allen Korrekturen des Tages. Dazu passt, dass `final` fehlte (kam erst mittags) und die Standings noch aus der inzwischen abgeloesten `squad_season_state` stammten.
- **Ursache:** Der Abrufweg des Cowork-Bots cacht die Antwort und **ignoriert dabei Query-Parameter** - `&nocache=1&ts=...` erzeugte denselben Body. Sein eigener Befund "vier URLs, byte-identischer Body" war der Beleg dafuer, nicht dagegen.
- **Umgehung (deployed 27.08.):** Die Cowork-URLs nutzen jetzt ein **Pfad-Suffix**: `/functions/v1/squad-poll/v2?...`. Supabase leitet jeden Pfad unterhalb des Function-Namens an dieselbe Function; fuer einen Cache ist es eine neue Ressource. **Kein zweiter Deploy, kein duplizierter Code** - die Alternative "unter neuem Namen deployen" haette die 1900-Zeilen-Function verdoppelt und damit gegen die Regel verstossen, dass jede Logik genau einmal existiert. Faellt es wieder auf, wird das Suffix hochgezaehlt.
- **Dauerhafte Absicherung:** `report` liefert jetzt `generatedAt`. Damit ist Staleness in jeder Antwort selbst erkennbar, statt aus Inhalten erschlossen werden zu muessen.
- **Lektion:** Eine plausible Diagnose von aussen ("dein Deploy haengt") ist eine Hypothese, keine Tatsache. Entscheidend war ein **Fingerabdruck in den Daten** - eine Zahl, die nur zu einem bestimmten Zeitpunkt gehoeren kann. Die 1151.24 hat die Frage in einem Schritt geklaert, nachdem zwei Runden Log-Suche nichts ergeben haetten.

---

## BUG-033 - Dieselbe Tausch-Aufforderung ein zweites Mal (28.08.) - BEHOBEN

- **Symptom (Jonas):** Harry Kane stand in 6 Aufstellungen. sorare_jens wurde um 10:50 zum Tausch aufgefordert (Claim von maisonpanda, 5. Kopie), jr3hr um 11:10 (Claim von ffgaj, 6. Kopie). Nachdem **jr3hr** getauscht hatte, kam um 11:20 **erneut** eine Aufforderung an sorare_jens. "warum?"
- **Ursache:** Der Dedup-Schluessel enthielt den **Claimer**: `claim:<step>:<player>:<claimer>:<target>`. Nach jr3hrs Tausch waren es noch 5 Kopien; der Bot rechnete neu, der verbliebene Ueberzaehlige war jetzt ffgaj, und der traf wieder auf sorare_jens als Schwaechsten. `…:maisonpanda:sorare_jens` und `…:ffgaj:sorare_jens` sind verschiedene Schluessel - also ging dieselbe Aufforderung ein zweites Mal raus. Fuer den Empfaenger ist es aber **dieselbe Pflicht**; wer sie ausgeloest hat, ist ihm gleichgueltig.
- **Fix (deployed 28.08.):** Der Schluessel haengt jetzt am **Adressaten**: `claim:<step>:<player>:<recipient>`. Adressat ist bei einem gueltigen Claim das Ziel (muss tauschen), sonst der Claimer (muss anders aufstellen) - genau die Person, die die Nachricht bekommt. Wechselt dagegen das **Ziel**, ist es ein anderer Adressat und damit zu Recht eine neue Meldung; die Absicht von BUG-022 bleibt erhalten.
- **Gegenprobe an den echten Ereignissen:** Alte Logik 3 Meldungen (sorare_jens doppelt), neue Logik 2 - an sorare_jens und jr3hr je genau eine.
- **Lektion (dritter Fall dieser Art, nach BUG-022 und BUG-031):** Der Dedup-Schluessel muss die **Identitaet des Ereignisses aus Sicht des Empfaengers** abbilden. Steht Material darin, das den Empfaenger nicht betrifft - hier der Auslöser -, wiederholt sich die Nachricht, sobald sich nur dieses Material aendert.

---

## BUG-035 - Sorare-Aussetzer als Auswechslungen fehlgedeutet (31.08.) - BEHOBEN

- **Symptom (Jonas):** "Es gab bei Sorare heute einen Bug bei den Squad aufstellungen. Scheinbar hat dieser auch unseren Bot gekillt."
- **Befund - der Bot lief durchgehend:** 71 Roh-Snapshots von 07:10 bis 16:30 ohne Luecke, 36 Meldungen ueber den Tag, Ticker zuletzt 16:30:09 aktualisiert, Fristerinnerung um 18:30 Berlin korrekt in der Handlungs-Variante (eine Aufstellung fehlte). Er war nicht tot, sondern **getaeuscht**.
- **Der Aussetzer, aus den Snapshots rekonstruiert:** Die Zahl der Aufstellungen im Board lief 2 → 3 → … → 9 (10:50), fiel um **11:30 auf 8** und stieg um **15:40 zurueck auf 9**. Verschwunden und zurueckgekehrt ist genau **jr3hr** - vier Stunden lang lieferte Sorare dessen Aufstellung nicht mehr aus.
- **Ursache im Bot:** Die Umstellungs-Erkennung vergleicht die gespeicherten Zeilen mit dem, was das Board gerade liefert. Fehlt eine Zeile, gilt der Spieler als herausgenommen. Verschwindet eine **ganze Aufstellung**, sieht das aus wie fuenf gleichzeitige Auswechslungen. Der Bot meldete daraufhin "JR3HR swapped out Pedri" und "JR3HR swapped out Eric García" - beides ist nie passiert - und schickte andreihaha eine Entwarnung, die auf derselben Fehlannahme beruhte.
- **Fix (deployed 31.08.):** Fehlt ein Manager **komplett** im Board, obwohl er gespeicherte Zeilen hat, werden seine Zeilen unangetastet gelassen und keine Auswechslung gemeldet. Begruendung: Niemand nimmt sein halbes Team binnen zehn Minuten heraus, und selbst dann bliebe die Aufstellung im Board. Der Fall wird als Warnung geloggt.
- **Lektion:** Aus "Daten fehlen" folgt nicht "der Nutzer hat gehandelt". Wo ein Bot aus **Abwesenheit** auf eine Handlung schliesst, muss er unterscheiden, ob eine Einzelheit fehlt (echte Aenderung) oder ein ganzer Block (Aussetzer der Quelle). Dieselbe Wurzel wie BUG-031: dort wurde aus einem Schluesselbestandteil, hier aus einer Luecke etwas geschlossen, das die Quelle nie behauptet hat.

---

## BUG-036 - Jubel blieb aus: Ziel-Pruefung nur bei aktiver Runde (31.08.) - BEHOBEN

- **Symptom (Jonas):** "wieso hat der bot nicht gejubelt?" - Stage 4 (Ziel 1060) stand auf CLAIMABLE, aber keine 🎯-Meldung.
- **Ursache:** Die Pruefung "garantierte Summe >= Ziel" sass ausschliesslich im Ticker-Block, der nur bei `isActive` laeuft. Sorare setzt die Stage aber auf CLAIMABLE, **sobald das Ziel erreicht ist** - oft bevor alle Partien als `played` gelten. Der Step verliess den aktiven Zustand, ehe die Untergrenze das Ziel ueberschritt; die Frueherkennung bekam nie ein Zeitfenster. Ausgerechnet die Vorsicht ("erst melden, wenn es nicht mehr kippen kann") verhinderte den Jubel - spiegelbildlich zur Missed-Meldung vom 28.08.
- **Fix (deployed 31.08.):** Zweiter Ausloeser: Sorare setzt CLAIMED/CLAIMABLE -> `postHit(..., confirmed=true)` ("Stage cleared"). Beide Ausloeser teilen sich `postHit()` und den Schluessel `target-hit:<step>`, also genau eine Meldung. Nachgeholt fuer R29: 1247.27 / 1060 um 00:27.
- **Lektion:** Ein Zustandsuebergang der Quelle (hier: Sorare schliesst den Step) kann die eigene Fruehregel ueberholen. Jede Meldung braucht neben dem fruehen auch einen **formalen** Ausloeser am Endzustand.

---

## BUG-037 - Verpasste Aufstellung schoente den Durchschnitt (05.09.) - BEHOBEN

- **Symptom (gemeldet vom Cowork-Leaderboard-Bot ueber Jonas):** Sorare | MA stand bei 156 P / Ø 347.88, richtig sind 151 / 335.89 - "weil die R29-Strafe und die 0-Runde dort fehlen".
- **Ursache:** (1) Die -5 fuer die verpasste Aufstellung in R29 (31.08., nur 9 Aufstellungen) war nie in `squad_penalties` eingetragen - Captain-Entscheidung, die nicht nachgezogen wurde. (2) `computeStandings()` zaehlte nur Runden mit vorhandener Score-Zeile. Wer nicht aufgestellt hatte, hatte keine Zeile - die Runde fehlte im Nenner. Regel 8 verlangt aber "Ø inkl. 0-Runden". Gegenrechnung: 347.88 x 28 = 9740.6, / 29 = 335.9 ✓; 156 - 5 = 151 ✓.
- **Fix (deployed 05.09.):** Strafe R29 eingetragen (`penalty`). In `computeStandings()` bekommt jedes Squad-Mitglied ohne Zeile in einer live erfassten Runde einen 0-Eintrag - die Runde zaehlt als gespielt, 0 Platzierungspunkte, Schnitt sinkt. Historie (R1-R23) ist davon unberuehrt, dort sind 0-Runden bereits geseedet. Verifiziert: 151 / 335.89 / 29 Runden, exakt der Sollwert.
- **Zusaetzlich:** Neue lesende Action **`rounds`** (Einzelscores je Runde, `?round=29` filtert) und `steps` lesend freigegeben - der Cowork-Bot bekam auf `action=rounds` 403, weil es die Action nicht gab, und musste Einzelwerte aus Durchschnitten rueckrechnen.
- **Lektion:** "Keine Zeile" ist ein Datum, kein Nichts. Wo eine Regel Abwesenheit bewertet (0-Runde, verpasste Frist), muss die Berechnung Abwesenheit explizit erzeugen, statt sie stillschweigend wegzulassen. Dieselbe Familie wie BUG-035 (Abwesenheit falsch gedeutet) - nur andersherum.

---

## BUG-036 - Erstaufruf eines Portfolios: Wettlauf und Drosselung endeten als "Manager not found" (05.09.) - BEHOBEN

- **Symptom:** Lasttest vor dem Reddit-Launch (Frage Jonas: "koennte unsere Seite crashen?"). Sechs gleichzeitige Erstaufrufe desselben Portfolios: einer lieferte 322 Karten, fuenf antworteten `500 card insert failed`. Die Seite zeigte dafuer "Manager not found".
- **Ursache 1 (Wettlauf):** `sync-portfolio` prueft die Frische, holt bei Sorare und schreibt dann `DELETE` + `INSERT`. Bei parallelen Aufrufen desselben Slugs kollidierten die Inserts am Primaerschluessel. Kein Claim, kein Upsert.
- **Ursache 2 (Drosselung):** Der Sorare-Aufruf kannte keinen Umgang mit 429/5xx. Jede Drosselung wurde zu einem generischen Fehler, den die Seite ebenfalls als "not found" anzeigte. Bei ~30 neuen Besuchern pro Minute (5 bis 10 Sorare-Anfragen je neuem Slug, Kontingent 200/min) waere das im Launch passiert.
- **Fix (deployed 05.09., Function `sync-portfolio`):**
  1. **Atomarer Claim:** Vor dem Sorare-Abruf setzt der Aufrufer `last_error='in_progress'` per bedingtem PATCH (bzw. INSERT mit ignore-duplicates). Nur wer die Zeile bekommt, holt; alle anderen erhalten `skipped:'in_progress'` und die Seite liest nach 4 s aus der DB. Claim aelter als 2 Minuten gilt als haengen geblieben und wird uebernommen. Bei Fehler wird der alte Stand zurueckgeschrieben.
  2. **Upsert statt Insert** (`on_conflict` + `merge-duplicates`) als zweiter Boden.
  3. **Retry mit Key-Wechsel:** 429/5xx -> bis 3 Versuche mit Backoff, dabei rotierend ueber `SORARE_APIKEY` und optional `SORARE_APIKEY_2` (verdoppelt das Kontingent, Angebot Jonas).
  4. **Fehlerklassen:** 404 `not found` (Manager gibt es nicht), 503 `busy` + `retry_after_s` (Sorare drosselt), sonst 500. Die Seite (`portfolio.html`, `firstSync`) zeigt jetzt passende Texte, wiederholt bei busy einmal sichtbar und wartet bei in_progress.
- **Verifikation (railway run, jr3hr kuenstlich 2 Tage alt):** 6 parallel -> 1x synced, 5x in_progress, 0 Fehler. Danach 4 parallel -> alle `fresh` in ~170 ms, `last_error` null. Unbekannter Slug -> 404.
- **Erster Fix-Versuch reichte nicht:** Ein Lesen-dann-Schreiben-Claim liess im Millisekunden-Burst trotzdem alle sechs durch (alle lasen den alten Stand, bevor der erste schrieb). Erst der bedingte Schreibzugriff, bei dem die DB entscheidet, machte es dicht.
- **Lektion:** Ein "einmal pro TTL"-Schutz, der aus Lesen und spaeterem Schreiben besteht, ist unter Gleichzeitigkeit kein Schutz. Der Claim muss in EINEM Schreibbefehl mit Bedingung erfolgen. Und: die Seite darf nicht jeden Backend-Fehler auf dieselbe Nutzer-Meldung abbilden, sonst versteckt "not found" Drosselung und Wettlaeufe.

---

## BUG-037 - signup_done / login_done zaehlten Versuche statt Erfolge (05.09.) - BEHOBEN

- **Symptom (Jonas, Launch-Tag):** Monitor meldete 4 `signup_done`, die Konten-Kachel zeigte scheinbar keine neuen Konten. Tatsaechlich: 2 neue Konten (auth.users 13:15 und 14:08 UTC, beide bestaetigt, beide mit Sorare-Slug), aber 4 Ereignisse (eines doppelt binnen 2 s, eines um 12:05 ohne angelegtes Konto). `login_done` feuerte 4x in 16 Sekunden.
- **Ursache:** In `profile.html` standen `track('signup_done')` und `track('login_done')` in der ERSTEN Zeile von doSignup/doLogin, vor Pflichtfeld-Pruefung und vor der Supabase-Anfrage. Jeder Klick zaehlte, auch Fehlversuche und Doppelklicks.
- **Fix:** Beide Ereignisse feuern erst nach erfolgreicher Antwort (Signup: Konto angelegt, egal ob Token oder Bestaetigungsmail; Login: Token erhalten). Historische Zahlen bis 05.09. sind entsprechend zu hoch.
- **Nebenbefund Panel:** Die Konten-Kachel zeigte nur "+N in 30d"; zwei neue Konten an einem Tag gehen darin unter. Jetzt zusaetzlich "+N today" (zweiter Aufruf von analytics_accounts mit p_days=1).
- **Lektion:** Konversions-Ereignisse gehoeren hinter die Erfolgsantwort, nie an den Anfang des Handlers. Und ein Launch-Dashboard braucht die Tageszahl, nicht nur das Monatsfenster.

---

## BUG-038 - Statistik mischte drei Zeitbasen (UTC-Tag, rollierende 24 h, current_date) (05.09.) - BEHOBEN

- **Symptom (Jonas, Launch-Abend):** "Ich habe das Gefuehl, dass unterschiedliche Anzeigen unterschiedliche Zeiten nutzen." Tageskurve, Konten-Kachel und Retention widersprachen sich um Mitternacht.
- **Ursache:** (1) `track` setzte `analytics_events.day` als UTC-Datum -> Besuche zwischen 0 und 2 Uhr Berlin zaehlten zum Vortag. (2) `analytics_daily/pages/events_top/sources` filterten mit `current_date` der DB (UTC) und ueber N+1 Tage. (3) `analytics_accounts` ("+N today") und `analytics_retention` (active_1d/7d/30d) rechneten rollierend `now() - interval`, nicht nach Kalendertag.
- **Fix (06.09.):** Vorgabe Jonas: **alles Berliner Zeit, neuer Tag um 00:00 Europe/Berlin.** `track` berechnet den Tag (und den Tages-Salt des Besucher-Hashs) in Europe/Berlin (deployed). Migration `2026-09-06_analytics_berlin_time.sql`: Altdaten `day` aus `created_at` neu gesetzt, Spalten-Default auf Berlin, alle sechs Auswertungs-Funktionen mit `set timezone = 'Europe/Berlin'` und **Kalendertagen inklusive heute** (p_days=1 = nur heute, 30 = heute + 29). Interne Monitor-/Probe-Skripte ebenfalls auf Berlin.
- **Nebenwirkung:** Der Besucher-Hash rotiert jetzt um Mitternacht Berlin statt 02:00; am Umstellungstag koennen Besucher um diese Zeit einmal doppelt gezaehlt sein. Historische Hashes lassen sich nicht neu berechnen.
- **Lektion:** Eine Zeitbasis fuer das ganze Dashboard festlegen und in den Funktionen erzwingen (`set timezone`), statt in jeder Abfrage neu zu entscheiden. "Heute" heisst Kalendertag, nicht letzte 24 Stunden.

---

## BUG-039 - Umbenennung bei Sorare = neuer Slug = elfter Manager (05.09.) - BEHOBEN

- **Symptom (Jonas):** "Ich habe meinen Sorare namen von JR3HR zu R3HR [geaendert], wurde aber jetzt als zusaetzlicher manager erkannt." Um 12:00 meldete der Bot "R3HR has set their line-up - 5/10", obwohl JR3HR um 11:30 laengst gemeldet war.
- **Ursache:** Sorare vergibt bei einer Umbenennung einen **neuen Slug** (`jr3hr` -> `r3hr-7625d620-89dc-4c09-86b1-d1b3a7f21c50`, mit angehaengter UUID). Der Bot identifiziert Manager ueber den Slug - der neue war fuer ihn ein Unbekannter. Folgen: doppelte Aufstellungsmeldung; im Lineup-Log des Steps standen **beide** Slugs mit je fuenf Spielern (die alten Zeilen blieben absichtlich stehen, weil der Aussetzer-Schutz aus BUG-035 einen komplett fehlenden Manager nicht als Tausch wertet) - **jeder Spieler von Jonas zaehlte fuer den Cap doppelt**; Saisonstand mit elf Eintraegen; Discord-Ping und Strafen haetten ins Leere gezeigt.
- **Fix (deployed 05.09.):** Tabelle **`squad_slug_aliases`** (alias -> canonical). Der Bot kanonisiert **alles, was von Sorare kommt**, bevor es verarbeitet wird (`canonizeBoards()` auf Squad-Mitglieder und alle Lineups der Board-Antwort; ebenso in `s11Snapshot`). Historischer Kanon bleibt `jr3hr`, der Anzeigename kommt weiterhin aus Sorares Nickname (jetzt "R3HR"). Neue Admin-Actions **`find_manager`** (wo taucht ein Slug auf) und **`purge_manager`** (Zeilen eines falschen Slugs entfernen, je Step oder `all_steps`). Dubletten von heute entfernt: 5 Log-Zeilen, 1 Score-Zeile, 1 Snapshot-Zeile; danach Poll -> Step sauber mit `jr3hr`/"R3HR".
- **Lektion:** Ein Identifikator, den die Quelle bei Umbenennung neu vergibt, ist kein stabiler Schluessel. Wer trotzdem darauf baut, braucht eine Alias-Schicht an der Eingangstuer - nicht verstreute Sonderfaelle. **Bei jeder kuenftigen Umbenennung im Squad:** neuen Slug in `squad_slug_aliases` eintragen, `purge_manager` fuer den neuen Slug, ein Poll.
- **Nachtrag (05.09.):** Auf Wunsch von Jonas ist der Kanon jetzt **`r3hr`** ("mein eigentlicher name"), nicht mehr `jr3hr`. Migration `20260905123000` zieht alle Tabellen um - Historie, Strafen, Scores, Log, Snapshots, Discord-Zuordnung, Overrides **und die Dedup-Schluessel/Nutzlasten in `squad_notifications`** (sonst waere `lineup:<step>:r3hr` ein neuer Schluessel und die laufende Stage haette eine zweite Aufstellungsmeldung bekommen). Aliase: `jr3hr -> r3hr`, `r3hr-7625d620-... -> r3hr`. Aeltere Doku-Eintraege nennen weiterhin `jr3hr` - das ist derselbe Manager.

---

## BUG-039 - Umbenennung bei Sorare sperrte den Manager aus (06.09.) - BEHOBEN

- **Symptom (Jonas):** Nach Umbenennung JR3HR -> R3HR bei Sorare "kann ich mich nicht mehr einloggen". Eingabe "r3hr" -> "Manager not found"; eigenes Portfolio nach Sorare-Neuverifizierung nicht mehr ladbar.
- **Befund:** Sorare behaelt den alten Slug "jr3hr" als Alias (API liefert weiter das Konto), der neue kanonische Slug ist "r3hr-7625d620-89dc-4c09-86b1-d1b3a7f21c50" (Nickname + UUID, 41 Zeichen); "r3hr" existiert als Slug nicht. Drei Fehler bei uns: (1) die Neuverifizierung schrieb den UUID-Slug ins Profil, (2) `sync-portfolio` lehnte Slugs ueber 40 Zeichen ab ("invalid slug"), (3) es gab keine Zuordnung zwischen altem und neuem Namen. Sorare bietet keine Suche per Nutzer-ID an.
- **Fix (06.09., Migration `2026-09-06_manager_identity.sql`, per CLI ausgefuehrt):** Modell "Primaer-Slug": jeder Manager hat EINEN Slug (`manager_sync.sorare_slug`), unter dem alle Daten liegen; dazu `sorare_user_id`, `current_slug`, `nickname`. RPC `resolve_manager(input)` loest alten Slug, neuen Slug oder eindeutigen Nickname auf den Primaer-Slug auf. `sync-portfolio`: Regex bis 80 Zeichen, Eingabe aufloesen (DB, sonst Sorare-Identitaet per ID abgleichen), Sorare mit dem aktuellen Slug abfragen (Rueckfall Primaer), Identitaet bei jedem Sync speichern, Antwort traegt `slug` + `nickname`. `sorare-oauth link_sorare`: Primaer-Slug ueber Sorare-ID/aktuellen Slug bestimmen statt Sorares Slug blind zu schreiben; `profiles.sorare_user_id`. Seiten: Eingabe vor dem Laden aufloesen, URL auf den Primaer-Slug umschreiben (portfolio, Manager-Suche, Profil-Eingabe). Keine Datenzeile wurde umbenannt (2.955 Ertragszeilen, 487 Aufstellungen bleiben unter jr3hr).
- **Nebenfehler behoben:** Claim-Ruecknahme in `sync-portfolio` schrieb bei nie synchronisierten Slugs `synced_at = null` (not null) und scheiterte still -> Zeile blieb 2 Minuten "in_progress". Jetzt wird die Zeile geloescht.
- **Verifikation:** r3hr, R3HR, UUID-Slug, jr3hr -> alle `slug=jr3hr, nickname=R3HR`; unbekannt -> 404; neuer Manager (andreihaha) -> synchronisiert mit Identitaet.
- **Offen:** `so5-results` fragt Sorare weiter mit dem Primaer-Slug (Alias) ab; falls Sorare Aliasse einmal verwirft, dort `current_slug` nutzen. Squad-Tabellen (`squad_*`) kennen nur den Slug; Umbenennungen dort noch nicht abgefangen. Der OAuth-Pfad wurde nicht live durchgespielt (braucht Jonas' Sorare-Login), Code-Pfad geprueft.
- **Lektion:** Fremde Bezeichner, die der Nutzer aendern kann, taugen nicht als einziger Schluessel. Feste ID mitfuehren, eigenen stabilen Schluessel behalten, Eingaben aufloesen statt Daten umzuhaengen.

## BUG-040 - MLS, J1 League und K League 1 fehlten in der Leaderboard-Tabelle (07.09.) - BEHOBEN

- **Symptom (Jonas):** "Und wo sind in der Tabelle die K1 League, Die J1 League und die MLS?" Die Reward-Tabelle kannte 14 Wettbewerbe, die drei Winter-Ligen fehlten vollstaendig.
- **Ursache:** Der Wettbewerbs-Filter in `tools/sync-reward-thresholds.mjs` warf `_pvp` zusammen mit den Uebungs-/Sonderraeumen (`arena`, `pve`, `_cap_`, `beginner`, `elite`, `uncapped`) weg. `_pvp` ist aber KEIN Raum, sondern das regulaere Format dieser drei Ligen: geprueft an `football-28-aug-1-sep-2026-seasonal-us-in_season_us_limited_pvp` (MLS Limited, 3.750 USD Preisgeld ueber 13 Rangstufen) und `...-japan-in_season_japan_rare_pvp` (J1 League Rare, 7.490 USD). Nur `_pve` (Hot Streak) hat keine Rangstufen und gehoert raus.
- **Fix:** Regex um das optionale Suffix erweitert und `pvp` aus der Ausschlussliste genommen:
  `/-(in_season|all_seasons)_[a-z_]+_(limited|rare|super_rare|unique)(_pvp)?$/` mit `!/arena|pve|_cap_|beginner|elite|uncapped/`.
  Danach `sync-reward-thresholds.mjs --force` und `sync-lineup-costs.mjs` nachgezogen.
- **Verifikation:** Tabelle von 190 auf 237 Leaderboard-Wochen und von 14 auf 17 Wettbewerbe gewachsen (MLS 15 Wochen, J1 League 14, K League 1 18). Kosten-Lauf: 4.550 Aufstellungen, 1.125 Spieler, 91 API-Calls, 80 % vollstaendig bepreist.
- **Lektion:** Ausschlusslisten aus Slug-Bestandteilen bauen heisst raten. Jeder ausgeschlossene Marker gehoert einmal gegen die API geprueft (hat das Leaderboard Preisgeld und Rangstufen?), sonst verschwinden ganze Ligen lautlos. Zeichen dafuer war, dass Jonas die Luecke sah und nicht wir.

## BUG-041 - super_rare in-season seit ~20 Tagen ohne Aktualisierung (08.09.) - URSACHE GEFUNDEN 11.12., siehe BUG-067

**Nachtrag 11.12.:** Der Dienst "Updater SR" existiert inzwischen und laeuft. Die eigentliche
Ursache ist BUG-067 (`IN_SEASON_SHARE=0,8` mit Komma ergibt 0). Das erklaert auch die offene
Frage unten, warum super_rare classic trotzdem frisch war: Die ganze Batch ging an Classic.

**Symptom:** 5.225 Zeilen `card_prices` mit `scarcity = super_rare`, `eligibility = in_season`
haben ein `updated_at` von rund 19,8 Tagen (Stand 08.09., 13:45 Berlin). Die FMV dieser
Karten sind eingefroren. super_rare **classic** (3.325 Zeilen) ist dagegen frisch
(100 % innerhalb 24 h), ebenso limited und rare in beiden Auspraegungen.

**Ursache (Teilbefund):** `railway status` listet unter "All resources" nur die Cron-Jobs
`Updater Limited` und `Update Rare`. Ein SR-Dienst fehlt, obwohl `railway-sr.toml`
(`node update-scarcity.mjs super_rare`, Cron `*/5 22-23,0-4,16-20`) im Repo liegt und
HANDOFF ihn als `Updater SR` fuehrt. Der Dienst ist also entfallen oder wurde nie
wieder angelegt. **Offen bleibt, warum super_rare/classic trotzdem taeglich frisch ist** -
das ist nicht durch den fehlenden Dienst erklaert und noch nicht nachgegangen.

**Fix:** Wie beim Dienst "Rewards" (siehe HANDOFF, Offene Aktionen): Railway → New Service
→ GitHub Repo R3HR/sorion-updater, Config-as-code-Pfad **/railway-sr.toml**, Variablen
SUPABASE_URL, SUPABASE_SERVICE_KEY, SORARE_APIKEY setzen. Nur Jonas kann das klicken.

**Status:** OFFEN. Bis dahin sind super_rare-in-season-Werte veraltet und auch von
FMV v3.5 nicht betroffen, weil dort gar nichts neu berechnet wird.

## BUG-041 - FMV fuer Karten, die es gar nicht gibt (07.09.) - ANALYSIERT, FIX OFFEN

- **Symptom (Jonas):** "Skriniar gibt es nur als classic fuer 3,79 EUR." Unsere Empfehlung nannte ihn mit 1,78 EUR als In-Season-Limited.
- **Befund:** `lowestPriceAnyCard(inSeason: true, rarity: limited)` liefert fuer Skriniar KEIN Angebot, die Classic-Karte kostet live 3,79 EUR. Wir fuehren trotzdem eine In-Season-Zeile mit FMV. Der Wert stammt aus alten Verkaeufen einer Karte, die im aktuellen Markt nicht existiert oder nicht angeboten wird. Gegenprobe Bensebaini: unser FMV 1,07 EUR, echtes Angebot 0,80 EUR.
- **Warum das schadet:** Der FMV ist als Schaetzwert richtig, aber die Seite beantwortet damit stillschweigend die Frage "was kostet mich das", und darauf ist er keine Antwort. Wer nach Budget filtert, bekommt Karten angezeigt, die er nicht kaufen kann.
- **Sofortmassnahme:** `tools/pick-player.mjs` rechnet nicht mehr mit dem FMV, sondern holt je Spieler das echte guenstigste Angebot ueber `lowestPriceAnyCard` und wirft alles ohne Angebot raus.
- **Offen:** Auf der Marktseite fehlt dieselbe Unterscheidung. Vorschlag: Zeilen ohne aktuelles Angebot als solche kennzeichnen (Supply/Angebot getrennt vom FMV ausweisen), statt einen Preis zu zeigen, zu dem nichts zu haben ist. Erst pruefen, wie viele Zeilen betroffen sind.

## BUG-042 - Verletzte Spieler als Kauftipp empfohlen (07.09.) - BEHOBEN

- **Symptom (Jonas):** "Bensebaini hat 0 % Aufstellungswahrscheinlichkeit weil er verletzt ist", kurz darauf "foyth auch verletzt". Beide standen in meiner Empfehlungsliste fuer Game Week 12.
- **Ursache, drei Schichten:**
  1. `nextClassicFixturePlayingStatusOdds` ist bei MIDWEEK-Spieltagen immer null. GW12 (8.-11.9.) ist ein Midweek-Spieltag, also gab es fuer alle 751 Kandidaten keine Quote, und der Filter "Startelf 0 %" lief ins Leere. `playingStatus` half auch nicht: Bensebaini stand dort auf REGULAR, `news` war leer.
  2. Die Zugehoerigkeit zum Spieltag lief ueber `nextGame` plus Datumsvergleich. Dadurch rutschte das Testspiel Dortmund gegen Villarreal am 8.9. als "GW12-Spiel" durch und brachte genau die beiden Verletzten in die Liste.
  3. Das lokale `reference/schema.graphql` war veraltet (kannte `football.players(slugs:)`, das es live nicht mehr gibt) und enthielt die richtigen Felder noch nicht.
- **Fix:** Schema neu gezogen (`https://api.sorare.com/graphql/schema`, Sicherung als `schema.graphql.bak`). Zwei bessere Felder gefunden und eingebaut:
  - `anyGamesForFixture(so5FixtureSlug:)` beantwortet "spielt dieser Spieler in Game Week X?" direkt. Das ist derselbe Filter, den auch der Sorare-Marktplatz anbietet (Hinweis Jonas).
  - `anyFutureGameStats(first:) { ... on PlayerGameStats { footballPlayingStatusOdds } }` liefert die Startelf-Quote JE SPIEL, also auch unter der Woche.
  Kandidaten unter 40 % Startelf-Quote fliegen raus.
- **Lektion:** Ich hatte `playingStatus` abgefragt und nicht ausgewertet. Ein Feld zu holen und im Ranking zu ignorieren ist schlimmer, als es nicht zu haben: Es erzeugt den Eindruck, der Punkt sei geprueft. **Vor jeder Empfehlung an Jonas: kann der Spieler ueberhaupt spielen, und ist die Karte ueberhaupt kaufbar?** Und: Ein veraltetes Schema fuehrt lautlos zu schlechteren Antworten, nicht zu Fehlern.

## BUG-041 - "Deploy crashed" bei jedem Push: Dienst Rewards ohne Startbefehl (08.09.) - BEHOBEN

- **Symptom (Jonas):** Railway meldete wiederholt "Deploy crashed". Ausgeloest wurde es von
  jedem Push auf main, weil Railway dabei alle Dienste neu baut.
- **Ursache:** Der Dienst "Rewards" hatte weder Config-Pfad noch Startbefehl, fiel auf
  `npm start` zurueck und landete in `tools/no-start.mjs`, das bewusst mit Code 1 endet.
  Der Config-Pfad liess sich nicht nachtragen, weil Railway Config-as-code abgekuendigt hat
  (Details und Tragweite: INC-008).
- **Fix:** Zeitplan und Startbefehl direkt am Dienst gesetzt statt ueber die Datei
  (`railway api`, `serviceInstanceUpdate`): `0 19 * * 2,5` und
  `node tools/sync-reward-thresholds.mjs && node tools/sync-lineup-costs.mjs`, Restart NEVER.
- **Verifikation:** Redeploy-Status SUCCESS statt CRASHED; der Container startet nicht mehr
  sofort, sondern wartet auf den Cron. Erster echter Lauf: Freitag 19:00 UTC.
- **Lektion:** `no-start.mjs` mit Exit 1 war als sichtbarer Hinweis gedacht und hat genau das
  geleistet. Der Fehler lag nicht im Exit-Code, sondern darin, dass die fehlende Einstellung
  zwei Tage als Handaktion abgelegt war, statt sie beim ersten Fehlschlag zu pruefen.

---

## BUG-043 - Gespeicherte Strikes zaehlten nicht mit (10.09.) - BEHOBEN

- **Symptom (Cowork-Bot):** `blocks` meldete `unmatchedStoredStrikes: 1`. enexxx' Bewaehrungsstrike lag in der Datenbank, wurde dem laufenden Block aber nicht zugeordnet. Folge: Ein Strike in Block 0 waere als **erster** gezaehlt worden statt als **zweiter** - die Bewaehrung liefe ins Leere, die Regel waere wirkungslos.
- **Ursache:** `blocks` hatte ueberhaupt keine Strike-Fuehrung. `unmatchedStoredStrikes` war ein halbgarer Diagnosezaehler ohne Aussage; es gab keine Stelle, die gespeicherte Strikes mit der Blockrechnung verband.
- **Fix:** `strikeAccounts[]` je Manager (aktive Strikes, `nextStrikeNumber`, `wouldExpireAfterBlock`) und je Block/Manager `strikesBefore`/`nextStrikeNumber`/`strikesAfter`. `orphanStrikes` ersetzt den alten Zaehler und muss 0 sein.
- **Zwei Folgefehler beim Verifizieren gefunden:** (a) `block_index = 0` fuer den Uebertrag war falsch - ein Strike wird nicht von seinem eigenen Erwerbsblock getilgt, die Bewaehrung haette einen sauberen Block 0 ueberlebt und waere **nie** verfallen; Semantik jetzt "-1 = Uebertrag aus dem Vorset". (b) Ein verfallener Strike wurde im naechsten Block wieder eingesammelt, weil die Aufnahmebedingung in jedem Block erneut griff - er verfiel und lebte sofort wieder auf. Jetzt wird jeder Strike genau einmal aufgenommen.
- **Verifiziert** mit temporaeren Eintraegen in Set 1 (4 abgeschlossene Bloecke), danach entfernt: mit Verfall -> 0, ohne Verfall -> 1.
- **Lektion:** Ein Diagnosezaehler, der eine Abweichung nur *benennt*, ohne dass die Rechnung dahinter existiert, taeuscht Kontrolle vor. Und eine Verfallsregel muss man in beide Richtungen testen - "verfaellt" und "verfaellt nicht" -, sonst faellt der Fall nicht auf, in dem beides gleichzeitig passiert.

## BUG-042 - Suche fand keinen Spieler, dessen Name einen Akzent traegt (12.09.) - BEHOBEN

**Symptom:** Jonas sucht "Aleix Garcia" und bekommt nichts. Sorare fuehrt den Spieler als
"Aleix García" mit Akzent auf dem i. Betroffen war JEDER Name mit Sonderzeichen: Nübel,
Yüksek, Pérez, Islamović, Marçal.

**Ursache:** Die Suche lief ausschliesslich ueber `player_name.ilike.*eingabe*`.
`ilike` vergleicht Zeichen fuer Zeichen, und "i" ist nun einmal nicht "í".

**Fix, zwei Stufen:**
1. **Akzente (index.html):** Zusaetzlich ueber `player_slug` suchen. Sorares Slugs sind
   immer akzentfrei (`aleix-garcia-serrano`, `alexander-nubel`, `ismail-yuksek`), also ist
   der Slug die verlaessliche Grundlage. Die Eingabe wird im Browser normalisiert
   (NFD-Zerlegung, Diakritika entfernt, Trennzeichen zu Bindestrichen). Kostet keine
   zusaetzliche Abfrage und keine DB-Aenderung.
2. **Tippfehler (migrations/2026-09-12_aehnlichkeitssuche.sql):** Findet die normale Suche
   NICHTS, fragt die Seite `search_players_similar()` und zeigt "did you mean". Trigramm-
   Vergleich auf dem Slug (pg_trgm war bereits installiert), Schwelle 0,20, GIN-Index.

**Geprueft (live):** "nubel" findet Nübel, "yuksek" findet Yüksek, "alex garcia" schlaegt
Aleix García vor (0,43), "belingham" -> Bellingham, "halland" -> Haaland, "mbappe" -> Mbappé,
"nuebel" -> Nübel. Unsinnseingaben liefern nichts.

**Bekannte Grenze:** Sorares Slug ist nicht immer eine saubere Umschrift. Ciprian Tătărușanu
heisst dort `anton-ciprian-tataru-anu`; die Suche nach "tatarusanu" findet ihn deshalb nicht
exakt, die Aehnlichkeitssuche faengt ihn aber ab.

## BUG-043 - Manager Search fand "KalleAusSülz" nicht, auf der Portfolio-Seite auch keine Umbenannten (12.09.) - BEHOBEN

**Symptom:** Jonas sucht "KalleAusSülz" in mehreren Schreibweisen, immer "manager not found".

**Befund:** Die Suche selbst war nicht kaputt (`jr3hr` lieferte weiter Karten). Zwei getrennte
Ursachen:
1. **Nickname ist nicht Slug.** Sorare bestaetigt den Namen als vergeben
   (`isNicknameAvailable("KalleAusSülz")` = false), aber `user(slug:)` braucht den Slug, und der
   laesst sich nicht ableiten: kalleaussulz, kalleaussuelz, kalle-aus-sulz und weitere Varianten
   liefern alle "not found", Grossschreibung ebenso. Bei uns war er unbekannt (`manager_sync`,
   `manager_cards`, `so5_lineups` ohne Treffer), also konnte auch `resolve_manager` nicht helfen.
   Die einzige Freitext-Nutzersuche der API, `usersPaginated(query:)`, verlangt einen
   **eingeloggten** Nutzer ("You should log in") und geht mit dem API-Schluessel nicht. Das
   OAuth-Token eines Managers fuer alle Besucher zu verwenden, beruehrt Sorares Bedingungen und
   bleibt eine Entscheidung fuer Jonas. **Das war also nie anders**, keine Regression.
2. **Echte Regression-Luecke auf portfolio.html:** `msSearch` rief `resolveManagerSlug` nicht auf,
   index.html schon (seit BUG-039). Umbenannte Manager und Nicknames bekannter Manager waren
   auf der Portfolio-Seite deshalb nie aufloesbar.

Dazu kam, dass JEDER Fehler der Edge Function als "manager not found" erschien, auch
Zeitueberschreitungen und Drosselung.

**Fix (index.html und portfolio.html gleich):**
- `msNormalizeInput()`: nimmt auch einen eingefuegten Sorare-Profillink an und zieht den Slug
  heraus (`/football/my-club/<slug>`, `/gallery/<slug>`, mit Sprachpraefix, Query und Unterseiten),
  ausserdem `@` und Grossschreibung. 8 Eingabefaelle getestet.
- portfolio.html loest jetzt wie index.html ueber `resolve_manager` auf.
- Fehlermeldung unterscheidet: echtes "not found" erklaert, dass Anzeigename und Username
  verschieden sein koennen, und bittet um den Profillink; alles andere heisst "Sorare did not
  respond".
- Platzhalter "username or sorare.com profile link", Gedankenstrich im Modal-Untertitel entfernt.

**Offen (Entscheidung Jonas):** echte Nickname-Suche nur mit eingeloggtem Sorare-Konto moeglich.

**KORREKTUR der Ursache 1 (12.09., Hinweis Jonas "ich heisse mittlerweile R3HR"):** Die erste
Fassung vermutete, nach einer Umbenennung bleibe der alte Slug einfach bestehen. Tatsaechlich
vergibt Sorare beim Umbenennen einen NEUEN Slug aus Nickname plus UUID, und der alte leitet
weiter. Gemessen: `user(slug:"jr3hr")` liefert `slug = r3hr-7625d620-89dc-4c09-86b1-d1b3a7f21c50`,
`nickname = R3HR`; `user(slug:"r3hr")` ist "not found". **Der Nickname allein ist nach einer
Umbenennung also nie ein gueltiger Slug**, weil die UUID fehlt. Genau deshalb ist KalleAusSuelz
nicht erratbar, und genau deshalb hilft der Profillink: Er enthaelt den vollstaendigen Slug samt
UUID. Die Link-Erkennung verarbeitet solche Slugs korrekt (gegengeprueft mit dem eigenen Link).
Fuer bereits bekannte Manager loest `resolve_manager` den Nickname weiterhin auf.

## BUG-044 - Portfolio: Wert ueber Einsatz, Bilanz trotzdem negativ; Kachel-Labels unlesbar (13.09.) - BEHOBEN

**Symptom:** Kacheln zeigen Portfolio Value 540 EUR, Invested 326 EUR, P&L -47 EUR (-14,4 %).
Jonas: "wieso negative Bilanz, obwohl das Portfolio mehr wert ist als investiert?" Dazu die
lila Labels ueber den Kacheln: 8px, kaum lesbar (auf Mobil ironischerweise groesser, 10px).

**Ursache:** Keine Rechenfehler, sondern zwei verschiedene Kartenmengen nebeneinander:
- **Portfolio Value** summiert ALLE Karten, auch geschenkte ohne Kaufpreis (Rewards, Crafts,
  Claims). Die koennen keinen Gewinn oder Verlust haben.
- **P&L** zaehlt nur gekaufte Karten und zieht die Verkaufsgebuehr ab (5 %, mind. 0,10 EUR).
  Bei Limited-Karten um 30 Cent frisst die Pauschale ein Drittel des Werts.
- **Invested** zaehlt jeden Kaufpreis, auch von Karten ohne FMV; P&L-Prozent bezieht sich
  dagegen nur auf bepreiste Karten.
Beim Beispiel entfallen damit gut 260 EUR des Werts auf geschenkte Karten.

**Fix (portfolio.html):** Labels 11px (Mobil 10,5px). Unterzeile unter Value: "EUR X bought ·
EUR Y free (N rewards/crafts)". Unterzeile unter P&L: "bought cards only · EUR Z fees (5%, min
EUR 0.10)" plus ggf. "EUR W in N unpriced". Label "P&L · after fees" gekuerzt, Details in der
Unterzeile. Rechnung unveraendert.

---

## BUG-045 - Letzte Stage eines Boards nie als abgeschlossen erfasst (13./14.09.) - BEHOBEN

- **Symptom:** Der Cowork-Leaderboard-Bot konnte Stage 5 (Ziel 1280) nicht auswerten. Jonas hatte die Preise laengst abgeholt ("die ist safe durch"), der Report zeigte aber Stage 4 als letzte gewertete Runde und Stage 5 weiter als `openRound: LINEUP_SET`.
- **Ursache:** Sorare ersetzt ein Board, **sobald alle Stages gewonnen sind** - hier um 21:10 UTC durch ein neues Board (Stage 1 im bisher unbekannten Zustand `PRE_MATCHDAY_LOCKED`). `currentUser.boards` listet nur das jeweils aktuelle Board. Der Bot sah Stage 5 zuletzt um 21:00 UTC (Verlauf laut Cron-Antworten: LIVE ab 18:50, zurueck auf LINEUP_SET um 20:50, ab 21:10 nicht mehr sichtbar) und **nie als CLAIMED**. Ein Step, der nicht mehr auf dem Board steht, wurde nie erneut geprueft: keine Rundennummer, kein Eingang in den Punktestand. Die "LEER"-Antworten des Crons ab 21:10 bedeuteten nicht "kein Board", sondern "neues Board ohne Aufstellungen" - der Poll ueberspringt Steps ohne Lineups.
- **Fix (14.09.):**
  1. **Nachtrag:** Ueber `currentUser.board(id)` bestaetigt: CLAIMED, 1346.28 / 1280, alle 10 Aufstellungen SUCCESSFUL, 0 laufende Partien. Die gespeicherten Scores stimmten mit dem Endstand **auf die Nachkommastelle** ueberein - es fehlten nur Zustand und Rundennummer. Eingetragen als **R37 / Set-Runde 5**.
  2. **Nachhol-Baustein im Poll:** Jeder Step, der in `squad_step_scores` offen ist, aber nicht mehr auf dem aktuellen Board steht, wird ueber `currentUser.board(id)` nachgeschlagen. Ist er abgeschlossen (CLAIMED/CLAIMABLE/FAILED), werden Zustand, Scores, Ranking und `aasm_state` geschrieben, die Runde zugeordnet und die formale Abschlussmeldung ausgeloest (`postHit`/`postMissed`, per Dedup-Schluessel hoechstens einmal). Kapselung per try/catch.
  3. **Test am echten Fall:** Stage 5 per Migration in den Zustand vor dem Nachtrag zurueckgesetzt, Poll ausgeloest: CLAIMED, R37, Set-Runde 5, Report mit 5 Runden, **kein zweiter Discord-Post**. Endstand danach per Folgemigration idempotent festgeschrieben (Migrationen 20260914000500 / 002000 / 003000).
- **Korrektur einer eigenen Aussage:** Ich hatte zunaechst geschrieben, fuer Stage 5 sei "kein Jubel" gekommen, und eine Sperre gegen einen verspaeteten 🎯 angelegt. Falsch: Der Jubel war am 13.09. um 20:50 UTC (22:50 Berlin) ueber die Frueherkennung laengst gesendet (`confirmed: false`). Die Sperr-Migration 20260914001000 war damit wirkungslos.
- **Hinweis Nummerierung:** Zunaechst als BUG-044 notiert; die Nummer war bereits vergeben (Portfolio-Bilanz, andere Sitzung). Ausserdem ist **BUG-043 doppelt** vergeben (Strike-Fuehrung 10.09. und Manager Search 12.09.) - nicht umnummeriert, weil beide anderswo referenziert sein koennen; Entscheidung bei Jonas.
- **Lektion:** `currentUser.boards` ist eine Momentaufnahme von *jetzt*. Dass ein Step daraus verschwindet, heisst nicht, dass er bei uns abgeschlossen ist. Alles, was wir verfolgen, braucht einen eigenen Abschlussweg, der nicht davon abhaengt, ob die Quelle es noch listet. Dieselbe Familie wie BUG-035: Abwesenheit in der Quelle ist keine Aussage ueber den Zustand.

---

## BUG-046 - Durchschnitt per Gleitkomma gerundet, wich vom veroeffentlichten Board ab (14.09.) - BEHOBEN

- **Symptom:** Testfall der Leaderboard-Spezifikation (Stand 13.09., Abschnitt 10): Sorare_Jens nach R4 mit Ø **367,77**, Sollwert und veroeffentlichtes Board **367,78**. Laut Spezifikation ist jede Abweichung vom veroeffentlichten Stand ein Bug im Bot.
- **Ursache:** Exakter Wert 1471,10 / 4 = **367,775**. `Math.round((sum / n) * 100) / 100` rechnet in Binaer-Gleitkomma; 367,775 liegt dort knapp darunter und wurde abgerundet. Zusaetzlich sortierte der Tiebreak auf dem **gerundeten** Wert - zwei Schnitte, die sich unter 0,005 unterscheiden, haetten falsch gleichgestanden.
- **Fix (14.09.):** Rechnung in ganzen Cent (`Math.round(sum * 100) / n`, dann kaufmaennisch), Tiebreak auf dem exakten Schnitt. Verifiziert: Bot-Schnitte aller 10 Manager identisch mit kaufmaennischer Rundung (Decimal, ROUND_HALF_UP). Uebriger Testfall wurde bereits vorher exakt reproduziert: R4 Squad 1406,11, Platz 4 = 6 Punkte, Bonus +4, andreihaha 34, Gleichstand bei 27 Namiunk > R3HR > Jens, Block-Ø 22,2 / Linie 17,76, Squad-Ø 1243,04.

## BUG-042 - Ligennamen nicht eindeutig, league_country teils leer (14.09.) - UMGANGEN

- **Symptom:** Der Team-Optimierer fand fuer "Primera División" 44 Vereine und nur 19 davon
  ueber die API. Die Abdeckung je Spieltag fiel dadurch kuenstlich auf 13 bis 50 Prozent, ein
  normaler LaLiga-Spieltag (GW6) wurde als "zu duenn" aussortiert.
- **Ursache 1:** `league_name` ist nicht eindeutig. "Primera División" heisst die hoechste Liga
  auch in Chile (15 Vereine), Venezuela (9), Costa Rica (6), Bolivien (4) und Guatemala (1).
- **Ursache 2:** Bei 11 Rare-In-Season-Karten spanischer Vereine (Real Madrid, Sevilla, Betis,
  Celta, Valencia, Athletic, Villarreal, Levante, Rayo) ist `league_country` leer, obwohl die
  Liga gesetzt ist. Vermutlich Altbestand aus der Zeit vor dem Einheitsschreiben von
  Verein/Liga/Land (BUG-025).
- **Umgehung im Werkzeug:** `tools/cheapest-reliable-lineup.mjs --land=es` filtert auf das Land
  und nimmt Zeilen ohne Land nur mit, wenn ihr Verein sonst mit diesem Land vorkommt. Abdeckung
  zaehlt nur noch Spieler mit geladenen Punkten; nicht gefundene Vereine werden ausgegeben.
- **Offen:** Die leeren `league_country` in `card_prices` nachfuellen (Backfill ueber
  Vereinsliste). Jede Filterung nur ueber `league_name` ist bis dahin fehleranfaellig, auch
  auf der Marktseite pruefen.

---

## BUG-051 - S11-Warnung meldete einen Startelfspieler als "nicht im Kader" (02.10.) - BEHOBEN

- **Symptom (Jonas):** "Der Bot hat diese Nachricht geschrieben, obwohl der Spieler nachweislich in der schwedischen Startaufstellung steht und auch bei Sorare so hinterlegt ist" - Warnung 19:50 an andreihaha und parisboemboem: Sebastian Nanasi sei nicht im Spieltagskader fuer Bosnien und Herzegowina - Schweden (Anpfiff 20:45).
- **Ursache:** Eine Partie galt als auswertbar, sobald **eine** der beiden Aufstellungen veroeffentlicht war (`homeFormation.startingLineupAvailable || awayFormation...`). Um 19:50 stand Bosnien, Schweden noch nicht. Nanasi war dadurch in keiner der beiden Listen - und die Einstufung kennt fuer "steht in keiner Liste" nur `not_in_squad`. Um 20:10 waren beide Seiten da (je 11 + Bank), Nanasi in der Startelf.
- **Fix (02.10.):** `avail` verlangt jetzt **beide** Seiten (`&&`). Fehlt eine, bleibt der Spieler `pending` und es geht keine Warnung raus. Lieber ein paar Minuten spaeter warnen als falsch - eine Fehlwarnung kostet einen Startelfspieler.
- **Verifiziert:** Nach dem Deploy 19 Starter, 1 Bank (Hancko, echt), 0 `not_in_squad`.
- **Lektion:** Ein Ja/Nein aus zwei Quellen braucht die Pruefung, ob **beide** geantwortet haben. Sonst wird "noch nicht bekannt" stillschweigend zu "nicht vorhanden" - und die Meldung klingt genauso sicher wie eine echte.

## BUG-050 - S11-Pruefung seit dem 19.09. stumm (Board-Liste) (01.10.) - BEHOBEN

- **Symptom (Jonas):** "Der Bot hat maisonpanda noch nicht darauf aufmerksam gemacht, dass Antonio Nusa auf der Bank sitzt."
- **Ursache:** `s11Snapshot` ist eine eigene GraphQL-Abfrage und hing weiter an `boards(mode: SQUAD, ...)` - der Liste, die Sorare seit dem 19.09. leer liefert (BUG-048). Der Fix von damals betraf nur die Hauptabfrage des Polls. Die S11-Pruefung fand dadurch 0 Spieler, warf aber keinen Fehler: sie meldete schlicht nie etwas. Zwischen 19.09. und 01.10. gab es **gar keine** Bank-Warnungen.
- **Fix (01.10.):** Dieselbe Quellenfolge wie im Poll - erst die Liste, und wenn der aktuelle Step dort nicht vorkommt, `setBoard(mode: SQUAD, sport: FOOTBALL)`; Ergebnis auf Array normalisiert.
- **Verifiziert:** 27 Spieler, 26 Starter, 1 Bank (Nusa); Warnung mit Ping an maisonpanda 48 Min vor Anpfiff raus.
- **Lektion:** Wird eine Datenquelle ausgetauscht, muss **jede** Abfrage mitgezogen werden, die sie benutzt - eine zweite Abfrage faellt nicht auf, wenn ihr Ergebnis "nichts zu melden" aussieht. Stille Nebenbefunde brauchen eine eigene Pruefung.

## BUG-048 - Bot stumm: Sorare lieferte die Board-Liste leer (18.09.) - BEHOBEN

- **Symptom (Jonas):** "Der Bot laeuft nicht mehr seit heute Nachmittag." Keine Aufstellungs-, Cap- oder Fristmeldungen.
- **Befund:** Cron und Funktion liefen einwandfrei - jeder Poll 200 OK, aber mit `steps: []`. Letzter Board-Stand in der DB 09:40 UTC (Stage 5, Ziel 1280, LINEUP_SET). Token gueltig, `squad` kam, Career-Boards kamen; nur `currentUser.boards(mode: SQUAD, ...)` war leer - in allen Varianten (ohne rarity, `engaged: true/false`, `rarities: [...]`). Dasselbe Board `Board:00ab65ed...` war per `currentUser.board(id:)` voll abrufbar: Stage 1-4 CLAIMED, Stage 5 LINEUP_SET, `myCurrentStep` gesetzt, `nextMatchdayAt` 19.09. 07:00 UTC. Ursache liegt bei Sorare (Liste und Einzelabruf widersprechen sich); ob Absicht oder Fehler, ist offen.
- **Fix (18.09.):** Query als `buildQuery(boardId?)`: ohne ID die Liste, mit ID `boards: board(id: ...)` (Alias, gleiche Auswahl, Ergebnis auf Array normalisiert). Ist die Liste leer, holt der Poll das zuletzt bekannte Board mit offener Stage (`squad_step_scores`, neuestes `updated_at`) direkt per ID - nur wenn dort noch eine offene Stage steht; fertige Boards bleiben beim Nachhol-Baustein (BUG-045). Poll-Antwort meldet `boardFallback`. try/catch.
- **Verifiziert:** Manueller Poll nach Deploy: `boardFallback: Board:00ab65ed...`, alle 5 Stages, Stage 5 mit 10 Aufstellungen. Der Lauf holte die in den stillen Stunden aufgelaufenen Meldungen nach (neue Aufstellungen, Cap-Konflikte ffgaj, Kane-Limit).
- **Grenze:** Ein komplett NEUES Board (naechster Zyklus) kennt der Fallback nicht - das kaeme nur ueber die Liste. Bleibt die Liste dann leer, ist der Bot wieder blind.
- **Nachtrag 19.09. - die Luecke trat sofort ein:** Stage 5 wurde am 18.09. abends geschafft (1308.80 / 1280), Sorare startete ein neues Board - und der Bot war ab dem Morgen wieder blind (der ID-Fallback kennt nur das alte, fertige Board). Das neue Board `Board:947e9cc3...` stand ausschliesslich unter **`currentUser.setBoard(mode: SQUAD, sport: FOOTBALL)`** (neu im Schema, 40.294 statt 39.180 Zeilen). Fix: Bei leerer Liste zuerst `setBoard` (Alias `boards: setBoard(...)`), erst danach der ID-Fallback. `boardFallback` meldet `setBoard:<id>`. Verifiziert 19.09. 08:10 UTC: Stage 1 PLAYABLE, Ziel 700, 3 Aufstellungen, nachgeholte Aufstellungsmeldungen. Vermutung: Sorare hat Squad-Boards von der Liste auf `setBoard` umgezogen - dann ist `setBoard` kuenftig die eigentliche Quelle.
- **Lektion:** "200 OK mit leerem Ergebnis" ist kein Gesundheitszeichen. Ein leerer Board-Stand mitten in einem laufenden Board ist ein Alarmfall, kein Ruhezustand.

## BUG-047 - Ticker fror nach Rundenende auf dem letzten Live-Wert ein (15./16.09.) - BEHOBEN

- **Symptom (Jonas):** "Der Squad hat die Stage mit 990,71 Punkten beendet, aber der Liveticker zeigt 991.55 / 980." Set 2, Stage 2.
- **Ursache:** Der Ticker-Block laeuft nur, solange ein Step aktiv ist (`isActive`). Letzte Bearbeitung 15.09. 23:30 Berlin (21:30 UTC), danach schloss die Stage. Sorare korrigierte die Scores nach Abpfiff noch um -0.84. Die Datenbank bekam das mit - `squad_step_scores` wird fuer alle Steps des Boards bei jedem Poll geschrieben, Stand 00:20 Berlin exakt 990.71, **keine Abweichung zu Sorare** -, der Ticker aber nicht mehr. Die Daten waren richtig, nur die Anzeige fror ein.
- **Fix (16.09.):** Schlussbearbeitung am Ende jedes Polls, nach der Board-Schleife: Fuer Ticker-Nachrichten der letzten 48 h, deren Step CLAIMED/CLAIMABLE/FAILED ist und eine Runde hat, wird die Tabelle **aus den Datenbank-Scores** neu gerendert und **in place bearbeitet** (`postOrEdit(..., forceNew=false)` - nie neu gepostet, nie geloescht). Titel "· Final", Fusszeile "Final · Stand: HH:MM", ohne Delta-Spalte, Kopfzeile "target reached" bzw. "target missed · X short". `render_hash` (Fingerabdruck ueber Titel, Text und Farbe, bewusst ohne Uhrzeit) sorgt dafuer, dass nur bei echter Aenderung bearbeitet wird; `final_at` haelt die erste Schlussfassung fest. Keine Ereignismeldungen, kein Jubel. Greift auch fuer Stages, die der Nachhol-Baustein aus BUG-045 abschliesst. try/catch. Migration 20260916003000.
- **Verifiziert:** Stage 2 - `message_id` vor und nach dem Poll identisch (bearbeitet, nicht neu gepostet), `render_hash` und `final_at` gesetzt; zweiter Poll ohne erneute Bearbeitung (`updated_at` unveraendert). Endstand 990.71 / 980. Stage 1 desselben Boards (R38) lag ebenfalls im Fenster und erhielt ihre Schlussfassung.
- **Lektion:** Jede Live-Anzeige braucht einen Endzustand. Eine Ansicht, die nur "solange aktiv" aktualisiert, friert auf dem letzten Zwischenwert ein - und die Quelle korrigiert gerade nach dem Abschluss noch. Dieselbe Familie wie BUG-036 und BUG-045: das Ende eines Lebenszyklus war nicht abgedeckt.

## BUG-044 - Gameweek-Seite: juengste Spieltage "temporarily unavailable" nach Umbenennung (17.09.) - BEHOBEN

**Symptom:** Auf gameweeks.html zeigen Game Week 12, 13 und 14 nur "temporarily unavailable".
Aeltere Spieltage laden, weil sie bereits in `so5_lineups` liegen.

**Ursache:** Die Edge Function `so5-results` fragt `so5Fixture { userFixtureResults(userSlug:) }`.
Dieses Feld folgt **keiner Umbenennung**: fuer `jr3hr` (Jonas heisst jetzt R3HR) liefert es
"User(slug=jr3hr) not found". `user(slug:"jr3hr")` und die Kartenabfrage leiten dagegen weiterhin
auf `r3hr-7625d620-...` weiter, deshalb lief das Portfolio normal. Betroffen sind alle
umbenannten Manager und alle noch nicht abgelegten Spieltage. Das Frontend zeigte jeden Fehler
pauschal als "temporarily unavailable".

**Fix (Edge Function, deployt 17.09.):** Bei "not found" einmal `user(slug:)` fragen, den aktuellen
Slug nehmen und erneut abfragen. Abgelegt wird weiterhin unter dem ANGEFRAGTEN Slug, damit die
Historie nicht auf zwei Schluessel zerfaellt. Getestet mit `jr3hr`: GW10 bis GW14 laden
(2/2/8/3/3 Aufstellungen), abgeschlossene Spieltage liegen danach unter `jr3hr` in der DB.

**Hinweis:** `C:\craft-log\supabase\functions` steht nicht unter Versionskontrolle. Die Aenderung
existiert nur lokal und im Deploy.

## BUG-045 - "Sign in with Sorare" warf ReferenceError, solange man abgemeldet war (02.10.) - BEHOBEN

**Symptom:** Nutzer meldet Konsolenfehler `loginWithSorare is not defined` beim Klick auf den
neuen Knopf im Profil. Der Knopf tat nichts.

**Ursache:** Ich hatte `loginWithSorare` neben `connectSorare` gelegt, und beide standen INNERHALB
von `enterProfile()`. Diese Funktion laeuft erst nach erfolgreicher Anmeldung. Fuer abgemeldete
Besucher, also genau die Zielgruppe des Knopfes, existierte keine der beiden Funktionen.
Vorher fiel es nicht auf, weil `connectSorare` nur im eingeloggten Profil gebraucht wurde.

**Fix:** Die Autorisierung steht jetzt als `sorareAuthorize()` auf oberster Skript-Ebene,
`window.loginWithSorare` und `window.connectSorare` zeigen beide darauf.

**Lehre:** Wer eine Funktion fuer einen NEUEN Zustand wiederverwendet, muss pruefen, ob sie in
diesem Zustand ueberhaupt definiert ist. Ein Klicktest im abgemeldeten Zustand haette gereicht;
den konnte ich ohne Konto nicht machen und habe es auch nicht als Luecke benannt.

**Nebenbefund (OFFEN, Entscheidung Jonas): zwei Konten fuer denselben Manager.**
`tomneg` hat ein Sorion-Profil per Mail (908 Portfolio-Karten) UND eine aeltere Zeile in
`sorare_users` aus CraftLog, die auf ein ANDERES Auth-Konto zeigt. Beim Sorare-Login gewinnt die
`sorare_users`-Zeile, der Nutzer landet also im CraftLog-Konto. Das Portfolio haengt am Slug und
waere weiterhin da, Profilzeile und eine etwaige Pro-Stufe aber nicht. Die Adoption aus
`2026-09-25` greift hier NICHT, sie wirkt nur, wenn gar keine Zuordnung existiert.
Moegliche Wege: (a) so lassen, ein Mensch hat dann ein gemeinsames Konto fuer beide Produkte;
(b) beim Login das verifizierte Sorion-Profil bevorzugen; (c) die beiden Konten zusammenfuehren.
Betrifft aktuell genau einen Nutzer.

## BUG-049 - Top-Verdiener zeigten den heutigen Verein, Ligen wirkten vermischt (02.10.) - BEHOBEN

- **Symptom (Jonas, nach einem Hinweis von aussen):** "In den Ranglisten sind Ligen durcheinander
  geworfen." In der Eredivisie-Liste stand Ayase Ueda mit LOSC Lille, in anderen Listen Spieler
  mit Vereinen fremder Ligen.
- **Befund:** Die Verdienste selbst waren richtig zugeordnet. Geprueft je Einzelliga: 24 oder
  25 von 25 Spielern der Top-Listen stammen aus der Liga des Wettbewerbs, der Rest sind
  Wechsler. Falsch war die ANZEIGE: Die RPC `top_earners` nahm den Verein aus `card_prices`,
  also den HEUTIGEN Verein, und dort per `limit 1` ohne Sortierung aus irgendeiner
  Kartenzeile. 32 von 805 Top-Spielern hatten dort widerspruechliche Vereine. Wer nach seinen
  Punkten gewechselt ist (Ueda: Feyenoord -> Lille), stand scheinbar in der falschen Liga.
- **Fix:** Die Syncs speichern je Woche den Verein, fuer den der Spieler in der Aufstellung
  angetreten ist (`So5Appearance.anyTeam { name }`, neue Spalte `player_earnings.club`,
  Migration `2026-10-02_player_earnings_club.sql`). Die Liste zeigt den Verein, mit dem er in
  diesem Wettbewerb am haeufigsten gepunktet hat (`mode()`). `card_prices` nur noch als
  Rueckfall, dann die zuletzt aktualisierte Zeile.
- **Zweiter Anlauf, gleicher Tag:** Der erste Fix nahm `So5Appearance.anyTeam`. Das ist aber der
  Verein, der AUF DER KARTE steht, nicht der aus dem Spiel (Dembele, Karte 2022: "FC Barcelona";
  Ueda erschien mit Kashima Antlers, seinem Verein von 2021). Gemessen an 250 Auftritten: 35
  wichen ab. Richtig ist `anyPlayerGameStats.anyTeam`. In Laenderspielwochen ist das die
  Nationalmannschaft, deshalb nur Typ `Club` uebernehmen, sonst leer lassen; die Liste zeigt
  dann den Verein aus den uebrigen Wochen, ganz ohne Vereinswoche den heutigen.
- **Verifikation:** GW13 bis GW17 neu geladen: Ueda (Ligue 1) Lille, Dembele Paris, Olise
  (Bundesliga) Bayern, Lopes Angers. 6.691 von 6.751 Zeilen mit Spielverein, der Rest sind
  reine Laenderspiel-Auftritte. Danach Cash und Essence fuer die ganze Saison mit `--force`.
- **Hinweis:** Der Commit 24d543e nennt noch BUG-046, die Nummer war bereits vergeben.
- **Lektion:** Ein Feldname sagt nicht, WESSEN Team gemeint ist. Vor dem Bauen an echten Daten
  gegenpruefen, bei denen die Antworten auseinanderfallen muessen (Wechsler, alte Karten).
- **Lektion:** Bei historischen Auswertungen jedes beschreibende Merkmal (Verein, Liga, Alter)
  zum Zeitpunkt des Ereignisses speichern, nicht beim Anzeigen aus dem Ist-Zustand nachschlagen.
  Gleiche Falle wie beim Kartenlevel am 12.09. (TokenPrice.card zeigt den heutigen Zustand).

## BUG-046 - Manager Search schnitt grosse Sammlungen stillschweigend bei 3.000 Karten ab (03.10.) - BEHOBEN

**Symptom:** Ein Nutzer vergleicht die Manager Search mit dem echten Sorare-Profil:
Sorion zeigt 3181 Karten (3000 L, 181 R), Sorare zeigt 3.810 Limited und 181 Rare,
zusammen 3.991. Auch Portfoliowert und P&L waren dadurch zu niedrig.

**Ursache:** Die Blaetter-Schleife in `msFetchManager` lief `while (cursor && page < 60)`
bei 50 Karten je Seite, also hart bei 3.000. Die glatte Zahl war das Verraeterische.
Rare lag mit 181 unter der Grenze und stimmte deshalb exakt. Der Abbruch war still:
kein Hinweis, keine Fehlermeldung, die falsche Zahl stand als Tatsache da.

**Fix:** Grenze auf 240 Seiten (12.000 Karten) angehoben, in index.html UND portfolio.html
(zwei Kopien derselben Funktion). Wird die Grenze doch erreicht, steht jetzt "min." vor der
Zahl, statt eine abgeschnittene Zahl als genau auszugeben.

**Gegenprobe:** voller Durchlauf fuer das gemeldete Konto: 3.810 Limited in 77 Seiten,
181 Rare, 0 Super Rare, zusammen 3.991 in 29 Sekunden. Das deckt sich exakt mit Sorare.
(Die 9 im lila Feld des Profils sind keine Pro-Karten: 3.810 + 181 ergibt bereits die
dort genannten 3.991.)

**Lehre:** Eine glatte Zahl wie 3.000 ist ein Verdachtsmoment, kein Zufall. Und jede
Obergrenze in einer Schleife braucht eine sichtbare Folge, wenn sie greift.

## BUG-047 - Portfolio zeigte nur 1.000 Karten, und der Sync speicherte nur 3.000 (03.10.) - BEHOBEN

**Symptom:** Nach dem Fix von BUG-046 meldet Jonas, dass das Portfolio desselben Managers
sogar nur 1.000 Karten zeigt.

**Zwei unabhaengige Deckel, beide still:**
1. **Anzeige:** `loadFromDb` holte `manager_cards` in EINER Anfrage. PostgREST liefert hart
   hoechstens 1.000 Zeilen, auch mit groesserem `Range`-Kopf (gemessen:
   `Content-Range: 0-999/3181`). Alles darueber fehlte, Wert und P&L entsprechend zu niedrig.
2. **Ablage:** `sync-portfolio` hatte denselben 60-Seiten-Deckel wie die Manager Search
   (BUG-046), also 3.000 Karten. In der DB standen deshalb exakt 3.000 Limited + 181 Rare.

**Fix:** Die Seite blaettert jetzt in 1.000er-Schritten, bis eine Seite nicht mehr voll ist.
Der Sync holt bis zu 240 Seiten (12.000 Karten). Edge Function deployt.

**Gegenprobe:** Sperre fuer `jakobs-xi` einmalig zurueckgesetzt, Sync neu laufen lassen:
**3.991 Karten** gespeichert (vorher 3.181), exakt die Zahl aus dem Sorare-Profil. Die Live-Seite
zeigt danach "3991 cards".

**Lehre, dieselbe wie bei BUG-046:** Jede Obergrenze braucht eine sichtbare Folge. Zwei Deckel
in zwei Schichten haben sich hier gegenseitig verdeckt: Nach dem Beheben des einen sah die Zahl
immer noch falsch aus, nur anders falsch.

## BUG-049 - Manager Search starb an einem einzelnen abgebrochenen Abruf (13.10.) - BEHOBEN

**Symptom:** Jonas meldet bei der Galerie von `jakobs-xi`:
`// Unexpected token 'N', "Network co"... is not valid JSON`

**Ursache:** Die Sammlung braucht 77 bis 83 Abrufe hintereinander (50 Karten je Seite). Faellt
EINER davon aus, antwortet die Edge-Laufzeit mit Klartext statt JSON ("Network connection lost."),
und `res.json()` wirft einen Syntaxfehler. Der riss die ganze Suche ab, obwohl bis dahin
tausende Karten geladen waren. Je groesser die Sammlung, desto wahrscheinlicher der Treffer:
bei 83 Abrufen genuegt eine Stoerquote von gut einem Prozent.

**Fix:** Antwort wird als Text gelesen und defensiv geparst; eine fehlgeschlagene Seite wird bis
zu dreimal mit wachsender Pause wiederholt (400, 800 ms). Erst danach bricht die Suche ab, und
die Meldung nennt, was tatsaechlich zurueckkam, statt eines JSON-Syntaxfehlers. In index.html
UND portfolio.html (zwei Kopien derselben Funktion).

**Gegenprobe:** voller Durchlauf fuer `jakobs-xi` am 13.10.: 83 Abrufe, 4.056 Karten,
0 Fehlschlaege. Der Fehler ist sporadisch, nicht reproduzierbar, genau dafuer ist die
Wiederholung da.

**Offen, serverseitig:** Mit groesseren Seiten (100 statt 50 Karten) halbierte sich die Zahl der
Abrufe und damit die Trefferwahrscheinlichkeit. Das braucht ein Deploy von `sorare-oauth`, das mir
am 25.09. von der Berechtigungspruefung verweigert wurde.

## BUG-052 - Spieltag einer Runde = Tag der Abrechnung statt Tag des Anpfiffs (14.10.) - BEHOBEN

- **Symptom:** Runde 29 von Hyperglitch (R61, Stage 2) wurde am 13.10. gespielt, stand aber mit `played_on = 2026-10-14` in der Datenbank. Aufgefallen beim Leaderboard am 14.10.
- **Ursache:** `assignRound` schrieb `new Date().toISOString().slice(0, 10)`, also das **UTC-Datum des Moments, in dem der Bot die Runde abschliesst**. Sorare rechnete R61 erst am 14.10. um 10:50 Berlin ab. `played_on` entscheidet aber ueber Block und Woche: Eine Sonntagsrunde, die erst Montag frueh abgerechnet wird, waere dem **naechsten Block** zugeschlagen worden - beim Blockende am 18.10. haette das die Strike-Rechnung verfaelscht.
- **Fix (14.10.):** `played_on` = Berliner Datum des **ersten Anpfiffs** der Runde (fruehestes `locked_at` in `squad_lineup_log`), Rueckfall auf das Berliner Tagesdatum. Nachtspiele (01:30) zaehlen so zum Vortag. Neue Action `fix_played_on` (Cron-Secret) vergleicht alle Runden; `apply: true` mit `round_nos` korrigiert gezielt.
- **Pruefung aller 45 live erfassten Runden:** Abweichungen bei R61 (korrigiert auf 13.10.) und in Set 1 bei R27, R28, R30, R31, R32 (jeweils einen Tag zu spaet). Set 1 ist abgeschlossen und veroeffentlicht und bleibt deshalb **bewusst unveraendert**. In Hyperglitch lag keine Blockgrenze betroffen: R44 (20.09.) und R54 (04.10.) stimmen.
- **Lektion:** Ein Zeitstempel "wann der Bot etwas merkt" ist kein fachliches Datum. Was ueber Zuordnungen entscheidet (Block, Woche), muss aus dem Ereignis selbst kommen.


## BUG-050 - Portfolios luden gar nicht mehr (21.10.) - BEHOBEN

**Symptom:** "Es lassen sich zur Zeit keine Portfolios mehr laden." Vermutung Jonas: die offene
Railway-Rechnung.

**Nicht die Ursache:** Railway laeuft vollstaendig (alle Cron-Jobs online, naechster Lauf planmaessig),
die Preise werden aktualisiert, `card_prices` antwortet normal.

**Tatsaechlich zwei Dinge, die zusammenkamen:**
1. **Gewollt:** Der Lockdown vom 13.10. (`2026-10-13_manager_lockdown.sql`) hat
   `manager_cards`, `manager_trades` und `manager_sync` fuer anon und authenticated gesperrt.
   Zugriff laeuft seitdem ueber `manager_cards_for` und Geschwister, die `may_view_manager`
   fragen: angemeldet UND (eigener Manager ODER Pro/VIP/Creator). Fuer Gaeste ist das Portfolio
   damit absichtlich leer.
2. **Fehler:** `userHeaders()` schickte das gespeicherte Token UNERNEUERT. Ein abgelaufenes
   Token wirkt fuer PostgREST wie ein Gast, die RPC liefert dann eine leere Liste statt eines
   Fehlers. Ergebnis: auch angemeldete Pro-Nutzer sahen ein leeres Depot, ohne jeden Hinweis.
   Dieselbe Falle wie am 06.09. auf der Leaderboards-Seite.

**Fix:** `userHeaders()` holt das Token ueber `authToken()` (erneuert bei Bedarf). Ein leeres
Ergebnis erklaert sich jetzt selbst: "Sign in to see your portfolio. Other managers need Pro."
statt eines kommentarlosen "No cards found".

**Lehre, zum zweiten Mal:** Wer eine Datenquelle hinter eine Anmeldung legt, muss JEDEN Client-Pfad
auf die Token-Erneuerung pruefen. Und eine Sperre, die leere Daten statt eines Fehlers liefert,
braucht im Frontend zwingend einen Hinweis, sonst ist sie von einem Ausfall nicht zu unterscheiden.

## BUG-053: PostgREST deckelt stumm bei 1000 Zeilen (Sammlungs-Kalkulator)

- **Symptom:** Im neuen `tools/2026-10-21_sammlung-kalkulator.mjs` hatten 34 Spieler einer
  Sammlung angeblich "keinen Preis in card_prices", darunter alle 8 Super Rares, also die
  wertvollsten Karten. Die Zeilen existierten aber. Gegenprobe ueber `player_name` fand sie.
- **Ursache:** Nicht Slug-Drift (erst vermutet, dann geprueft: `ritsu-doan` heisst in der DB
  genauso wie bei Sorare). Die Abfrage holte 200 Spieler-Slugs auf einmal OHNE Scarcity-Filter.
  Ein Spieler hat bis zu 8 Preiszeilen (Rarity x Eligibility), das erste Paket lief damit in
  **PostgRESTs Standardgrenze von 1000 Zeilen** - ohne Fehler, ohne Hinweis. Die abgeschnittenen
  Zeilen sahen wie "nicht getrackt" aus und landeten im Bulk. Folge fuer die Beispielrechnung:
  225 statt 271 EUR Nettowert, 48 statt 55 verkaeufliche Karten.
- **Fix:** `holeAlle()` im Kalkulator: Pakete von 50 Slugs plus Seitenabruf per `.range(von, von+999)`,
  Abbruch erst wenn eine Seite weniger als 1000 Zeilen liefert. Der Namens-Fallback bleibt als
  Versicherung drin (holt jetzt 0 Zeilen nach).
- **Status:** ✅ behoben 2026-10-21 (nur im neuen Werkzeug)
- **Produktion geprueft, nicht betroffen:** `UI/portfolio.html` (beide FMV-Ladestellen, Zeilen ~1389
  und ~2354) fragt je Durchgang mit `scarcity=eq.<rarity>` und 100 Slugs. Bei fixer Scarcity hat ein
  Spieler maximal 2 Zeilen, also hoechstens ~200 je Anfrage. Deckel unerreicht.
- **Lehre:** Jede PostgREST-Abfrage ohne `range`, deren Zeilenzahl mit der Paketgroesse multipliziert
  wird, ist eine stille Falle. Regel: Paketgroesse x maximale Zeilen je Element unter 1000 halten,
  oder paginieren. Dieselbe Fehlerklasse wie BUG-051: eine Sperre bzw. Grenze, die leere oder
  gekuerzte Daten statt eines Fehlers liefert, ist von einem Ausfall nicht zu unterscheiden.

## BUG-054: "Schnell verkaufen" war teurer als der geduldige Preis (Listenplan)

- **Symptom:** Erster Lauf von `tools/2026-10-21_listen-plan.mjs` wies fuer 347 Karten
  280,59 EUR "Netto schnell" gegen 271,68 EUR "Netto geduldig" aus, das Unterbieten brachte
  also angeblich 11 EUR MEHR ein.
- **Ursache:** Der Schnell-Preis war pauschal `Floor minus 1 Cent`. Bei limited liegt der FMV
  aber haeufig UNTER dem Floor (und genau der FMV ist dort die Preisbasis). "Floor minus 1 Cent"
  lag damit oberhalb des eigenen Vorschlags: kein schnellerer Verkauf, nur ein optimistischerer
  Preis.
- **Fix:** `askSchnell = min(askGeduldig, floor - 0,01)`. Unterbieten heisst unter den eigenen
  Vorschlag gehen, nie darueber. Danach kostet das Unterbieten ueber alle 347 Karten 2,64 EUR.
- **Status:** gefunden und behoben 2026-10-21, vor der ersten Nutzung
- **Lehre:** Jede Preisregel, die zwei Quellen mischt (eigener Schaetzwert und Marktfloor),
  braucht eine Richtungspruefung. "Guenstiger" muss im Ergebnis guenstiger sein, sonst ist die
  Formel still falsch. Dieselbe Klasse wie der Floor-Deckel im Kalkulator.

## BUG-055 · Ko-fi-Trinkgeld wirkte wie ein Pro-Kauf (21.10.2026)

- **Symptom:** Erste echte Spende (1 EUR, 07.10.) kam von jemandem, der vermutlich Pro freischalten wollte. Hinweis Jonas: "Leute spenden einen Euro und denken, sie würden Pro freischalten."
- **Ursache:** Pro kann man nicht kaufen (nur gratis per Discord-Code, solange Pro im Bau ist), aber die Oberfläche sagte etwas anderes: (1) Die drei Pro-Links im Portfolio ("Pro feature: what your cards earned", "unlock", "Pro: invested and P&L") riefen `openSupport()` auf und öffneten direkt das Ko-fi-Fenster mit "Tip €1". (2) rewards.html: "Become a Pro supporter on Ko-fi, then sign in with the same account" (stand direkt über dem korrekten Discord-Hinweis). (3) profile.html: "Codes come with a Ko-fi membership", obwohl Ko-fi keine Codes ausgibt. (4) Support-Texte versprachen "no paywall", obwohl es gesperrte Pro-Felder gibt.
- **Fix:** Alle Pro-Hinweise zeigen auf den Discord-Code statt auf Ko-fi. Support-Fenster und die drei Support-Kästen sagen jetzt: "A tip is a thank-you: it doesn't unlock Pro or any other feature." "No paywall" entfernt. Live: sorion-ui `5ab523f`; Sorion_pro/UI nachgezogen `fec4e57`.
- **Nebenbefund:** Sorion_pro/UI lag bei rewards/profile/portfolio Wochen hinter sorion-ui (live). Die HANDOFF-Regel "UI/* kanonisch" wurde offenbar umgekehrt gelebt. Beim Abgleich sind alle sechs Dateien jetzt identisch.
- **Offen (Jonas):** Gilt aktuell überhaupt ein Discord-Code? Der bekannte `SORION-PRO-DISCORD` lief am 07.10. ab. Prüfen: `select * from redeem_stats();`, sonst neuen anlegen.
- **Nachtrag 21.10. (Entscheidung Jonas):** Pro wird doch verkauft, als Ko-fi-Abo "Pro-Supporter" 5 EUR/Monat. Gratis-Code auf Discord bleibt und steht bewusst vorn ("Testimonials sind gerade mehr wert als zahlende Kunden"). Umgesetzt als gemeinsames Pro-Fenster `openPro()` in support.js, alle Pro-Links öffnen es (sorion-ui `72da0b8`).
- **Status:** ✅ behoben 21.10.2026 (Texte + Pro-Fenster), Code-Gültigkeit und Ko-fi-Abo-Einrichtung offen

## BUG-051 - Kopfzeile sprang beim Seitenwechsel, Logo fehlte teils ganz (24.10.) - BEHOBEN

**Symptom (Nutzer-Feedback):** "Wenn man oben die Seiten durchklickt, veraendert sich immer die
Breite bzw. Hoehe vom Header. Das Logo springt die ganze Zeit durch die Gegend. Bei Leaderboard
fehlt es komplett."

**Ursache:** Jede Seite brachte ihre eigene Kopfzeile mit: vier Bauarten (mit und ohne Untertitel,
38 oder 20 px Logo, verschiedene Abstaende), `legal.html` und `thresholds.html` ganz ohne. Und weil
die Kopfzeile INNERHALB des Inhaltsrahmens sass, wanderte das Logo mit dessen Breite
(640 px Profil, 920 px Gameweeks, 1600 px Markt). Dazu drei kleinere Quellen: unterschiedliche
Scrollleisten (8 px eigene gegen Standard, `scrollbar-width: thin` nur auf drei Seiten), vererbte
Zeilenhoehen und eine globale `button`-Regel auf `profile.html`.

**Fix:** `site-header.js`, als erstes Element im `<body>` jeder Seite, setzt dieselbe Kopfzeile
ausserhalb des Inhaltsrahmens ein. Eigene Klassen mit Praefix `sx-`, keine Tag-Selektoren, alle
Eigenschaften ausdruecklich gesetzt, damit kein Seiten-CSS hineinwirkt. Scrollleiste und
Scrollleisten-Platz einheitlich. Der naechtliche Generator (`tools/build-static.mjs`) fuer
`thresholds.html` baut die Kopfzeile ebenfalls ein. "Manager Search" funktioniert von jeder Seite
(index.html oeffnet das Fenster bei `?search=1`).

**Gegenprobe:** alle acht Seiten bei 2000, 1440 und 390 px vermessen, Logo-Position, Kopfzeilen-
groesse und Lage des Support-Knopfs identisch, keine Seite breiter als der Bildschirm.

**Zwei eigene Fehler unterwegs, beide vor dem Endstand behoben:**
1. Eine Randregel auf `thresholds.html` (`body > :not(...) { margin-left:18px }`) hatte hoehere
   Spezifitaet als `.wrap { margin: 0 auto }` und zog den Inhalt an den linken Rand. Jonas hat es
   im Screenshot gesehen. Jetzt Innenabstand auf `.wrap`.
2. Beim Abschirmen des Support-Knopfs eine zweite oeffnende `.sx-support{` eingefuegt statt die
   vorhandene zu erweitern. Das brach das CSS ab dieser Stelle, mobil griff das Desktop-Layout.

**Entfallen:** Die Knoepfe "Logout" und "Connect Sorare" in der Portfolio-Kopfzeile. Die
Anmeldung laeuft ueber "Profile". Wer sie zurueck will: eine Seite kann vor `site-header.js` ein
`<template id="page-header-actions">` ablegen, dessen Inhalt rechts eingesetzt wird.

**Lehre:** Ein Browser-Zwischenspeicher kann eine Messung verfaelschen: der erste Nachweis lief
gegen die alte Skriptfassung. Vor dem Vermessen das Skript mit `fetch(..., {cache:'reload'})`
erneuern.

## BUG-056 - Erste Runde eines neuen Sets landete im alten Set, Ausgeschiedener als 11. Manager (31.10.) - BEHOBEN

**Symptom:** Nach dem Start von DIVINATION (30.10.) rechnete der Bot R74 noch in Hyperglitch (Set-Runde 42):
Namiunk_022 stand mit 258 Punkten vorn statt ParisBoemboem als Champion mit 250. Nach dem Anlegen von Set 3
erschien MaisonPanda als 11. Manager mit 0 Punkten und ❌❌❌.
**Ursache:** (1) Der Bot ordnet eine Runde dem aktiven Set zu; Set 3 wurde erst nach der Runde angelegt
(`set_admin` ist bewusst manuell). (2) `members` in `computeStandings` nahm jeden Slug, der je in
`squad_step_scores` stand; die Nachfolge-Regel (Set 2) galt nur im eigenen Set.
**Fix:** Migration `20261031100000_squad_set3_divination.sql` (Set 2 zu 29.10., Set 3 angelegt, R74 als Set-Runde 1
umgehängt), `20261031110000_squad_set3_block_anchor.sql` (Block-Anker 30.10. nach Vorgabe Captain). Code:
Manager, die in einem früheren Set per Nachfolge ausgeschieden sind, zählen im späteren Set nicht mehr zu `members`.
Titel und Saison-Label des Boards nehmen den Setnamen statt "Hyperglitch".
**Lehre / offen:** Das neue Set VOR der ersten Runde anlegen (Set schließen, öffnen, Anker setzen). Eine Prüfung im
Bot fehlt, die vor Rundenzuordnung auf ein ausgelaufenes `planned_end_on` hinweist.


## BUG-043 - essence_value() liefert den Mittelwert, ein einziger Craft dominiert ihn (02.11.) - OFFEN

- **Stand 12.12.:** Die Seite nutzt die Funktion nicht mehr (portfolio.html liest `essence_market_value()`, 776 Rare-Crafts).
  Offen bleibt sie nur noch fuer den Lineup-Optimizer.
- **Symptom:** `essence_value()` gibt fuer Rare **73,53 EUR je 1000 Essence** aus (samples 7).
  Das ist als Rechengrundlage unbrauchbar hoch.
- **Befund:** Es gibt nur 7 Rare-Crafts ueberhaupt. Sechs davon kosteten 1000 Essence und brachten
  im Median 7,56 EUR (Spanne 1,77 bis 87,09). Der siebte war Aleix Garcia: 2000 Essence,
  450,67 EUR. Dieser eine Treffer zieht den Mittelwert um Faktor 10 nach oben.
- **Warum das zaehlt:** Der Wert geht in jede Ertragsrechnung ein (Essence-Rewards, Amortisation
  eines Teams, IDEA-001). Mit 73,53 statt 7,56 sieht jedes Essence-Reward zehnmal so gut aus.
- **Fix-Vorschlag:** `essence_value()` auf den MEDIAN umstellen und die Stichprobengroesse
  mitliefern, damit die Seite "n = 6" anzeigen kann statt einer Scheingenauigkeit. Bei n < 20
  gar keinen Einzelwert zeigen, sondern die Spanne.
- **Zusatzbefund:** Die Funktion ist inzwischen nicht mehr oeffentlich aufrufbar
  (permission denied fuer die Query-Rolle), vermutlich SEC-004-Nachzug. Beim Fix mitpruefen,
  ob die Seite sie noch erreicht.

## BUG-044 - lineup_costs enthaelt nur Gewinner, Auswertungen ueberschaetzen billige Teams (02.11.) - DOKUMENTIERT

- **Symptom:** Die Auswertung "welcher Rang je Preisklasse" legt nahe, dass ein 10-EUR-Team in
  J1 Rare im Median Rang 557 erreicht und damit Essence holt.
- **Ursache:** `lineup_costs` erfasst ausschliesslich Aufstellungen aus den BEZAHLTEN Raengen.
  Ein billiges Team, das auf Rang 700 landete und leer ausging, steht nicht in der Tabelle.
  Jede Aussage der Form "ein Team fuer X EUR gewinnt Y" ist damit nach oben verzerrt.
- **Richtig lesen:** Die Zahlen beantworten "WENN ein Team dieser Preisklasse gewann, wie hoch
  kam es", nicht "wie oft gewinnt ein Team dieser Preisklasse".
- **Fuer Trefferquoten** ist `tools/cheapest-reliable-lineup.mjs` zustaendig: Es rechnet jede
  Kandidaten-Elf gegen JEDEN Spieltag, auch gegen die, an denen sie nichts geholt haette.

## BUG-045 - Zweites .select() in derselben Supabase-Query lieferte still null Zeilen (02.11.) - BEHOBEN

- **Symptom:** `cheapest-reliable-lineup.mjs` fand fuer J1 League "0 Spieler mit rare-Karte und
  Preis", obwohl `card_prices` 769 passende Zeilen hat. Der Lauf brach nicht ab, sondern rechnete
  mit leerem Kandidatenfeld weiter und meldete am Ende "Kein Team erreicht 75 %". Das sah nach
  einem fachlichen Ergebnis aus, war aber ein Datenfehler.
- **Ursache:** Beim Einbau des Laenderfilters wurde ein ZWEITES `.select()` an dieselbe Query
  angehaengt, um `league_country` nachzuziehen:
  `from(...).select(A).ilike(...).eq(...)` und danach `cq = cq.select(B)`.
  Das zweite select setzt die Query zurueck, die Filter gehen verloren oder die Anfrage wird
  ungueltig. Bei LaLiga fiel es nicht auf, weil dort zufaellig Zeilen zurueckkamen.
- **Fix:** Nur noch EIN `select` mit allen Spalten. Zusaetzlich bricht das Werkzeug jetzt mit
  Fehlermeldung ab, wenn die Kartenabfrage leer bleibt, statt ein Scheinergebnis zu liefern.
- **Lektion:** Ein Nullergebnis aus einer Abfrage ist erst dann ein Befund, wenn die Abfrage
  selbst geprueft ist. Jeder Auswertungsschritt, der mit leerer Menge weiterrechnen kann, braucht
  einen harten Abbruch. Siehe auch die Regel aus dem Level-Fehlbefund vom 12.09.

## BUG-046 - FMV unterschaetzt duenn gehandelte Karten um Faktor 5 bis 7 (02.11.) - OFFEN, WICHTIG

- **Anlass (Jonas):** "akito suzuki liegt in season bei 60 EUR aktuell", unser FMV sagte 16,58.
- **Geprueft** an neun J1-Rare-Karten, FMV gegen den Median der ECHTEN Manager-zu-Manager-
  Verkaeufe (TokenOffer, je 20 letzte Verkaeufe ueber die API):

  | Spieler | FMV in-season | Markt-Median | Faktor |
  |---|---|---|---|
  | Ado Onaiwu | 0,32 | 2,14 | 6,7 |
  | Taishi Matsumoto | 0,90 | 5,70 | 6,3 |
  | Kyota Tokiwa | 0,68 | 3,96 | 5,8 |
  | Hayato Inamura | 0,83 | 4,54 | 5,5 |
  | Svend Brodersen | 1,65 | 5,62 | 3,4 |
  | Akito Suzuki | 16,58 | 30,06 | 1,8 |
  | Kengo Nagai | 1,97 | 3,60 | 1,8 |
  | Kosei Suwama | 9,04 | 10,35 | 1,1 |
  | Shuichi Gonda | 10,81 | 4,48 | 0,4 (zu HOCH) |

- **Nicht die Ursache:** Der Updater holt den Floor korrekt mit `rarity`-Parameter
  (`lowestPriceAnyCard(inSeason: X, rarity: SCARCITY)`). Das war mein erster Verdacht und er
  war falsch.
- **Ursache:** Der Floor wirkt als Anker NACH UNTEN (FMV-Regel seit v3.2). Bei duenn gehandelten
  Karten steht oft ein einzelnes Billigangebot im Markt, etwa Tokiwa mit 0,45 EUR, waehrend die
  letzten zwanzig echten Verkaeufe bei 3 bis 7 EUR lagen. Dieses eine Angebot zieht den FMV auf
  ein Fuenftel des Marktpreises.
- **Warum das zaehlt:** Betrifft jede Zahl, die auf FMV beruht: Marktseite, Portfoliowert,
  Team-Kosten, Accuracy. Teams wirken in unseren Auswertungen um Faktor 5 billiger als sie sind.
  Eine Kaufempfehlung ueber 4,12 EUR kostet real eher 20 bis 25 EUR.
- **Zu klaeren vor dem Fix:** Der Anker ist bewusst gesetzt ("ein Ask ist kein Preis, aber ein
  kaufbares Angebot schon"). Vorschlag: Anker nur greifen lassen, wenn der Floor durch mehr als
  ein Angebot gestuetzt ist (second_lowest vorhanden) ODER wenn die Sales duenn sind. Vorher
  Walk-Forward-Backtest, die Aenderung hebt die FMV breit an.
- **Sofort beachten:** Fuer Kaufempfehlungen den Median der TokenOffer-Verkaeufe nehmen, nicht
  FMV oder Floor.


## BUG-057 - Geister-Eintrag R3HR (alter UUID-Slug) als 11. Manager, Last-Stage-Post zeigt die falsche Runde (05.11.) - DATEN BEREINIGT (20.11.), Härtung OFFEN

**Symptom:** Ab R79 (Stage 1 auf neuem Board, 05.11.) erschien im Board ein elfter Eintrag `R3HR 0 pts ❌❌❌`, die Prüfliste meldete
`KEIN LINEUP: R3HR` samt Strike-Vorschlag, Block Ø und 80%-Linie lagen zu niedrig (11 statt 10 Manager), und der Last-Stage-Post zeigte
die Zahlen der Vorrunde (R78: Stage 5 FAILED) statt R79 (Stage 1, 942,92 / 700). Bei Blockende hätte das Bot-Board "1 strike (R3HR)" gemeldet.
**Ursache:** Im Step `BoardStep:f9a171fe…` standen 7 Zeilen unter dem alten Slug `r3hr-7625d620-89dc-4c09-86b1-d1b3a7f21c50`
(5 `squad_lineup_log`, 1 `squad_step_scores`, 1 `squad_score_snapshots`) – ein früherer Lineup von Jonas (Evanilson/Oyarzabal, kurz darauf
per Cap-Anweisung getauscht). Der Alias `r3hr-7625… -> r3hr` existiert (BUG-039), der Eingang hat ihn aber für diese Zeilen nicht angewendet;
wie genau, ist ungeklärt (Verdacht: einmaliger leerer Abruf von `squad_slug_aliases`, wird in `.catch(() => [])` verschluckt).
Die Geister-Zeile wird nie aktualisiert, bleibt auf `LINEUP_SET` und ist die älteste Zeile des Steps. `action=report` bildet `stateOf[step]`
aus der ÄLTESTEN Zeile (`order=updated_at.desc`, spätere Zuweisung gewinnt): R79 galt als "offen", `finished[0]` war R78.
**Fix (20.11., nach ausdrücklicher Freigabe des Captains):** `purge_manager` für den UUID-Slug mit `all_steps:true` entfernte 5 Lineup-Log-, 1 Score- und 1 Snapshot-Zeile; `find_manager` danach überall 0. Der Bot liefert seitdem exakt das Board, das von Hand ohne den 11. Eintrag gerechnet wurde (R88 verglichen). Der Auto-Modus hatte das Löschen vorher zweimal blockiert. Bis dahin wurden Boards ab R79 von Hand ohne den 11. Eintrag neu gerechnet (Linien aus den
`blocks`-Rohdaten; die Rechnung trifft mit Geist exakt die Bot-Werte).
**Härtung (offen):** (1) `stateOf` in `report` aus der NEUESTEN Zeile bilden (`??=` statt Überschreiben). (2) Fehler beim Laden der Alias-Tabelle
nicht verschlucken, sondern den Lauf abbrechen. (3) Zeilen unter einem Slug, für den ein Alias existiert, beim Poll bereinigen.
**Dringend:** Block 2 rechnet die Saison nur aus DIVINATION; der Geist zählt dort weiter als elfter Manager und verschiebt alle Linien.


## BUG-058 - `suggestedPenalty` ignoriert die Anspruchsfrist (13.11.) - OFFEN

**Symptom:** R83, Unai Simón 5x: Bericht und Prüfliste schlugen McBeast (Platz 1, 0%) vor. Tatsächlich hatte der Bot um 20:40 Uhr Sorare_Jens
gemeldet ("too late — the claim had to be in by 19:00 … line up a different player"). Jens ließ Simón drin; die Strafe (−5, id 20) traf Jens.
**Ursache:** `report.overCap[].suggestedPenalty` rechnet nur nach Bonus und Platz (`rarity_tie_higher_rank`) und kennt die Anspruchsfrist
(`swapDeadline`) nicht. Zusätzlich speichert der Bot nur gültige Ansprüche ("you have to swap out") in `squad_cap_instructions`;
die Meldung "line up a different player" (Claim zu spät/nicht höher) steht nur in `squad_notifications` (`claim:<step>:<player>:<manager>`),
darum taucht sie in `action=cap_instructions` nicht auf. Das ist dieselbe Lücke wie "nennt nur einen Manager bei 2 Kopien" (23.10.).
**Fix:** offen. Vorschlag: `suggestedPenalty` aus den gesendeten `claim:`-Meldungen und dem Endstand ableiten, auch die "line up a different
player"-Meldung als Anweisung speichern. Bis dahin vor jeder Cap-Strafe `action=status` mit `like:'claim:<step>%'` prüfen.
**Hinweis:** Der Strafgrund wurde per Shell ohne UTF-8 gebucht ("Sim?n"); `capPlayerOf` findet den Namen daher nicht und der Last-Stage-Post
zeigt `⚠️ Player cap violated: Sorare_Jens (-5)` ohne Spielernamen (von Hand ergänzt).

## BUG-059 - Zeitraum-Schalter im Volumen-Streifen reagierte nicht auf Klicks (13.11.) - BEHOBEN

**Symptom:** Jonas: "die Schalter fuer den Zeitraum lassen sich nicht umschalten". 7D/30D/1Y
blieben beim Klick unveraendert.

**Ursache:** Jede `.hero-stat`-Kachel hat eine Schmuck-Ebene `::after` (Hover-Glanz) mit
`position: absolute; inset: 0`, also ueber der ganzen Kachel, und `pointer-events` stand auf
`auto`. Sie fing jeden Klick ab; `elementFromPoint` auf der Knopfmitte lieferte die Kachel,
nicht den Knopf. Bisher hatte keine Kachel Knoepfe, deshalb fiel es nie auf.

**Warum der Test es nicht fand:** Ich hatte den Schalter lokal per `setVolView()` aus der
Konsole bedient, nicht per Mausklick. Die Funktion war korrekt, nur der Klick kam nie an.
Lehre: Bedienelemente immer mit einem echten Klick pruefen (oder `elementFromPoint`).

**Fix (index.html):** `.hero-stat::before, .hero-stat::after { pointer-events: none; }`.
Verifiziert mit echtem Klick: 30D wird aktiv, Ueberschrift wechselt, Auswahl gemerkt.

**Nebenbei geklaert:** Der leere Streifen ist kein Fehler. Die Erhebung beginnt mit dem
ersten Updater-Lauf im Cron-Fenster 16:00 UTC; bis dahin steht dort "Collection starts with
the next market update".

## BUG-060 - Marktvolumen zaehlte bei neuen Karten Verkaeufe bis ins Jahr 2023 (13.11.) - BEHOBEN

**Symptom:** Nach dem ersten (manuell ausgeloesten) Zaehllauf standen in `market_volume_daily`
neben 12./13.11. auch Tage aus 2023, 2024 und Mai/Juni 2026.

**Ursache:** Neue Zeilen werden von Harvester, Kader-Abgleich und Seed mit `updated_at = 1970`
angelegt, damit der Updater sie zuerst bearbeitet. Gezaehlt wurden "alle Verkaeufe nach
updated_at", fuer diese Zeilen also alle 20 abgerufenen, egal wie alt. Da staendig neue Zeilen
hinzukommen, waere das kein einmaliges Problem gewesen.

**Fix (`bae4455`, update-scarcity.mjs):** gezaehlt wird nur noch in Tage, die laut
`market_volume()` noch offen sind (in_season gestern und heute, classic die letzten 7 Tage).
Schliesst uralte Verkaeufe aus und garantiert, dass sich ein als vollstaendig angezeigter Tag
nie mehr aendert. Die 20er-Warnung zaehlt nur noch echte Folgelaeufe. Getestet mit neuen
Zeilen (beide Eligibilities), Folgelauf nach 6 h, Classic-Lauf nach 4 Tagen.

**Altlasten:** `migrations/2026-11-13_market_volume_cleanup.sql` am 13.11. ausgefuehrt (Freigabe
Jonas). Danach stehen nur noch 7 Zeilen in_season fuer 12./13.11. (23 Verkaeufe), classic leer.
Auf der Seite waren die geloeschten Zeilen nie sichtbar (vor Erhebungsbeginn 14.11.).

## BUG-062 - "Target missed" fuer eine geskippte Stage (23.11.) - BEHOBEN

- **Symptom (Jonas):** "Der Bot hat gepostet, dass wir das Ziel verfehlt haben. Dabei gab es nur eine Aufstellung, weil wir gestern den Spieltag geskippt haben." Meldung 23.11. 23:10 Berlin, Stage 3 (Ziel 1060), Step `7e4305ad`.
- **Ursache:** Die Frueherkennung "Ziel rechnerisch nicht mehr erreichbar" feuerte, sobald alle Spiele aller vorhandenen Aufstellungen gelaufen waren und die Summe unter dem Ziel lag. Sie pruefte nicht, ob die Stage ueberhaupt laeuft: Unter `minimumLineupsToStartStep` (3) startet Sorare sie nicht, sie rollt auf den naechsten Spieltag (am 24.11. weiter PLAYABLE/LINEUP_SET). In die Wertung ging nichts - ohne CLAIMED/CLAIMABLE/FAILED keine Rundennummer.
- **Fix (24.11.):** `minimumLineupsToStartStep` in der Board-Abfrage; die Frueherkennung verlangt zusaetzlich `entries.length >= minimumLineupsToStartStep` (Fallback 3). Sorares spaetes FAILED bleibt als zweiter Ausloeser unberuehrt. Deploy nach Freigabe Jonas.
- **Offen:** Der Dedup-Eintrag `target-missed:BoardStep:7e4305ad...` ist durch die Fehlmeldung verbraucht - scheitert dieselbe Stage echt, kommt keine Meldung. Loeschen braucht Jonas' Freigabe. Die Discord-Nachricht hat keine gespeicherte ID, Jonas loescht sie von Hand.
- **Nebenbefund:** Die neue Supabase-CLI lehnt `[inbucket]` in `supabase/config.toml` ab (umbenannt zu `[local_smtp]`) und verlangt fuer Deploys und SQL gegen Produktion im Agent-Modus `--yes` (SQL lesend: `--read-only`).
- **Lektion:** Eine Frueherkennung muss dieselbe Vorbedingung pruefen wie das Ereignis, das sie vorwegnimmt. "Alle Spiele gelaufen" heisst nur dann "Stage entschieden", wenn die Stage auch gestartet ist.

## BUG-061 - Volumen-Streifen zeigte trotz Daten keine Balken (13.11.) - BEHOBEN

**Symptom:** Jonas: "nach wie vor tot". Streifen zeigte "bars appear here as data comes in",
obwohl fuer 12. und 13.11. Daten vorlagen.

**Ursache (Logikfehler):** Die Balken endeten bei GESTERN, und alle Zeitraeume vor dem
Erhebungsbeginn (14.11.) wurden verworfen. Heute (13.11.) fehlte also wegen der ersten Regel,
der 12.11. wegen der zweiten. Am ersten Tag blieb kein einziger Balken. Meine Tests mit
kuenstlichen Daten hatten nur lange Datenreihen geprueft, nie den ersten Tag.

**Fix (sorion-ui):** Balken bis zum laufenden Zeitraum (immer schraffiert), Tage vor
Erhebungsbeginn bleiben schraffiert sichtbar, leere Zeitraeume vor den ersten Daten werden
abgeschnitten (anfangs wenige breite Balken statt 26 leerer Plaetze), Balkenbreite begrenzt.
Kopfzahlen weiter nur aus vollstaendigen Tagen. Geprueft gegen die echten Live-Daten und mit
echten Klicks auf 7D, 30D, 1Y.


## BUG-063 - Abgeschlossener Block wird nachträglich neu bewertet (30.11.) - BEHOBEN

**Symptom:** Nach der ersten Runde von Block 3 (R95) schlug der Bot für den abgeschlossenen Block 2 einen dritten Strike vor (Sorare | MA, Saison 90 < 90,32). Bei Blockende lag MA mit 87 über der Linie 86,24 und hatte keinen Strike. Auch die Saisonwerte von ParisBoemboem und Sorare_Jens im Block-2-Urteil wanderten mit.
**Ursache:** `action=blocks` berechnet `seasonPts`/`seasonLine` über ALLE Runden des Sets statt nur bis zum Ende des jeweiligen Blocks. Betrifft jeden abgeschlossenen Block ab Block 2 (Block 1 nutzt Block + Vorset und ist stabil). Auch `proposedStrikes` und die Board-Boxen am Blockende sind damit nur direkt zum Blockende richtig.
**Fix (deployt 30.11. nach Freigabe):** Saisonwert, Saisonlinie und `seasonPointsThisSet` je Block nur aus den Set-Runden bis zur letzten Runde dieses Blocks. Verifiziert: Block 2 wieder Linie 86,24, Strikes nur ParisBoemboem und Sorare_Jens.
**Bis dahin:** Strike-Vorschläge zu abgeschlossenen Blöcken nicht buchen; maßgeblich ist das Urteil zum Blockende (Block 2: nur ParisBoemboem id 6, Sorare_Jens id 7).

## BUG-064 - Neuzugang ohne Nachfolge-Eintrag wird 11. Platz (05.12.) - DATEN BEREINIGT, Härtung OFFEN

**Symptom:** Nach R99 (erste Runde von DR1) zeigte das Board 11 Manager: Sorare_Jens (ausgeschieden) und DR1. Block- und Saisonlinien viel zu niedrig (18,3 statt 21,0 / 96,65 statt 107,25), dadurch standen HenryTemo und Sorare | MA nicht als ❌❌❌ da. ParisBoemboem 87 statt 88, Sorare_Jens 59 statt 58. Strike-Vorschläge für DR1 für Blöcke vor seinem Eintritt.
**Ursache:** `computeStandings` zählt jeden Slug aus `squad_step_scores` als Mitglied ALLER Set-Runden und füllt 0-Runden auf, solange kein Eintrag in `squad_successions` existiert. Die zusätzliche 0-Zeile verschiebt außerdem den 9.-Platz-Punkt zwischen Managern ohne Lineup. Verwandt: BUG-057.
**Workaround:** Board von Hand korrigiert (`_squad_snapshots/posts/posts_R99_korrigiert.txt`).
**Fix (offen):** Nachfolge sorare_jens -> dr1 eintragen (from_last_round 96, to_after_round 98) nach Bestätigung des Captains. Härtung: Neuzugänge erst ab der ersten eigenen Runde führen.
**Erledigt 05.12.:** Nachfolge eingetragen (Migration 20261205170000, per `supabase db query --linked --yes` nach Bestätigung des Captains). Bot-Board stimmt mit der Handrechnung überein. Weekly führte Sorare_Jens noch in den Weekly Results (R96-Strafe): Filter lokal in `index.ts` ergänzt, deployt 05.12. nach Freigabe.

## BUG-065 - Spaete Score-Korrekturen aendern Platzierungen (08.12.) - BEHOBEN
- **Symptom:** R102: nach Sorares Wertung rutschte FFGAJ im Board vor Enexxx (+4/-4 Punkte).
- **Ursache:** Der Poller ueberschreibt `squad_step_scores.score` auch nach `CLAIMED`; `computeStandings` sortiert nach Score. Sorares Feld `ranking` bleibt auf dem Stand der Wertung.
- **Regel (Captain 08.12.):** Korrekturen nach der Wertung zaehlen nicht fuer die Platzierung.
- **Fix (deployed 08.12.):** `placeOrder` sortiert ab R102 nach `ranking` (Standings, Weekly, Blocks, Report, Rounds). Squad Score bleibt Top 3 nach Score. Gleiche Abweichung auch in R84, R86, R90 (rueckwirkend nur auf Ansage).
- **Geprueft:** Vorher/Nachher-Vergleich: nur R102 geaendert; Board FFGAJ 214, Enexxx 186.
- **Unveraendert:** Der Discord-Ticker zeigt weiter die Reihenfolge nach Live-Score.

## BUG-050 - Claim-Puffer greift nur bei 19:00, nicht bei der individuellen Frist (10.12.) - BEHOBEN

- **Symptom (andreihaha im Lineup-Kanal, 10.12. 18:18):** "why is this happening? I submitted picks before the cut-off time." Der Bot hatte ihn um 18:15 zweimal aufgefordert, einen anderen Spieler aufzustellen, Begruendung "too late - the claim had to be in by 18:15".
- **Ablauf (aus squad_notifications und squad_lineup_log):** Poll 18:10:05 sieht seine Aufstellung NICHT, Poll 18:15:04 sieht sie zum ersten Mal. Die Claim-Frist gegen Enexxx lag bei 18:15:00 (dessen Lineup sperrt 18:45, minus 30 Minuten Tauschzeit). Vier Sekunden darueber.
- **Ursache:** Die stille Toleranz `CLAIM_GRACE_MIN = 10` (Entscheidung Jonas 22.08., ausdruecklich gegen die Messunschaerfe des Pollers eingefuehrt) wird in `onTime` NUR auf die 19:00-Frist angewendet:
  ```js
  const onTime = inTime(l.first_seen_at)                       // 19:00 + Puffer
    && (dl === null || Date.parse(l.first_seen_at) <= dl);     // Anpfiff-30min, OHNE Puffer
  ```
  Die zweite Bedingung ist die haeufigere, sobald ein Betroffener frueh spielt.
- **Warum das zaehlt:** Sorare liefert keinen Abgabe-Zeitstempel. `So5Lineup` hat (Schema vom 07.09., erneut geprueft am 10.12.) nur `cancelledAt`, kein `submittedAt` oder `createdAt`. `first_seen_at` ist also IMMER nur der Beobachtungszeitpunkt. Im Claim-Fenster laeuft der Poll alle 5 Minuten, die Unschaerfe betraegt damit bis zu 5 Minuten. Andreihaha muss zwischen 18:10:05 und 18:15:04 aufgestellt haben; davon lagen 4:55 vor der Frist und 4 Sekunden danach. Die Wahrscheinlichkeit, dass er wirklich zu spaet war, liegt bei etwa 1 %.
- **Vorschlag (Captain-Entscheidung noetig, weil es die Tauschzeit des Betroffenen verkuerzt):** Die Unschaerfe ist genau das Poll-Intervall, also im Zweifel den FRUEHESTMOEGLICHEN Abgabezeitpunkt werten:
  ```js
  const UNSCHAERFE_MS = 5 * 60000;   // Claim-Fenster pollt alle 5 Minuten
  && (dl === null || Date.parse(l.first_seen_at) - UNSCHAERFE_MS <= dl)
  ```
  Folge: Der Betroffene hat im Grenzfall 25 statt 30 Minuten zum Tauschen. Alternative waere, die Frist um dieselbe Spanne vorzuziehen, dann verliert aber der Claimende.
- **Fix (10.12., Entscheidung Jonas, deployed):** Nicht die Toleranz nach hinten, sondern die
  FRIST nach vorn: `SWAP_MIN` 30 -> **35 Minuten**, dazu wird beim Pruefen die Poll-Unschaerfe
  gutgeschrieben (`claimOnTime()`: `first_seen_at - 5 min <= Frist`). Netto muss ein Claim damit
  bis 30 Minuten vor dem Lock gesehen worden sein, und der Betroffene behaelt seine vollen
  30 Minuten Tauschzeit. Die reine Verschiebung haette nichts geloest: Die Unschaerfe waere mit
  der Grenze mitgewandert und haette denselben Fall vier Sekunden nach 18:10 erzeugt.
  Beide Rechenstellen (Live-Meldung und `overview`) teilen sich jetzt EINE Quelle; die Uebersicht
  hatte die 30 Minuten vorher hart codiert und waere auseinandergelaufen.
- **Lektion:** Eine Toleranz, die gegen eine Messunschaerfe eingefuehrt wird, muss an JEDER Stelle mitlaufen, an der mit demselben unscharfen Wert gerechnet wird. Hier stand sie direkt daneben und wurde beim Bau der individuellen Frist schlicht vergessen. Der Fehler trifft immer den Manager, nie den Bot, und kostet Vertrauen in jede kuenftige Anweisung.

## BUG-066 - Classic-Supply = In-Season-Supply, In-Season enthielt Altsaisons (11.12.) - BEHOBEN, deployed 11.12. (e587045)

- **Symptom:** Market Cap Classic Limited 3,68 Mio EUR, SorareTerminal nennt 9,60 Mio. Die Supply-Summen von In-Season und Classic Limited waren fast gleich (5,41 gegen 5,38 Mio Karten).
- **Ursache 1:** In `fetchData` ist `inSeason` der String `'true'` oder `'false'` (er wird in den GraphQL-Text eingesetzt). In der Supply-Rechnung stand `supply = inSeason ? ... : ...`, beide Strings sind wahr. Jede Classic-Zeile bekam den Bestand der aktuellen Saison. Yamal Classic Limited: 590 statt 2.319.
- **Ursache 2:** In-Season war die neueste Saison des SPIELERS. Bei Spielern ohne aktuelle Karten (letzte Saison 2017 bis 2025) landeten alte Karten in In-Season, rund 2,6 Mio Limited.
- **Fix:** `lib/supply.mjs` mit `supplyFor(cardSupply, scarcity, eligibility)`. In-Season = neueste Saison, wenn sie nicht aelter als die laufende ist (`currentSeasonStartYear`, Wechsel im Juli, Kalenderjahr-Ligen bleiben korrekt), Classic = alle uebrigen. Test `tools/analysen/2026-12-11_supply-test.mjs` mit echten Yamal-Zahlen (Rare Classic 281, SR Classic 29, deckungsgleich mit SorareTerminal).
- **Lektion:** Eine Variable, die fuer einen Query-String gebaut wird, nie als Boolean weiterverwenden. Und eine Summe pruefen, bevor man sie anzeigt: Classic (fuenf Saisons) kann nicht so gross sein wie In-Season (eine).

## BUG-067 - Super Rare In-Season seit September nie gerechnet: IN_SEASON_SHARE mit Komma (11.12.) - BEHOBEN, deployed 11.12. (e587045)

- **Symptom:** `super_rare / in_season`: 0 % der 21.572 Zeilen in den letzten 2 Tagen aktualisiert, kein Supply, 5.225 FMV mit Stand August auf der Seite (z. B. Yamal SR In-Season 5.754,85 EUR). Classic dagegen 100 % frisch.
- **Ursache:** Railway-Dienst "Updater SR" hat `IN_SEASON_SHARE=0,8` (Limited und Rare: `0.80`). `parseFloat('0,8')` ergibt 0, also `nIn = 0`, jede Batch "in-season 0 / classic 200" (Railway-Logs 11.12.).
- **Fix:** `parseShare()` in `lib/supply.mjs` akzeptiert Komma und Punkt, faellt bei Unsinn mit Warnung auf den Standard zurueck. Empfohlen zusaetzlich: Wert in Railway auf `0.80` setzen (nur Jonas).
- **Lektion:** Zahlen aus Umgebungsvariablen nie stumm parsen. Ein Wert, der ein Segment auf null setzt, muss im Log auffallen; hier stand es in jeder Zeile, nur hat niemand hingesehen.

## BUG-068 — Abgelaufene Sitzung: Kopfzeile zeigt weiter „eingeloggt", Trade History leer (11.12.) - BEHOBEN

- **Symptom:** Nach Ablauf der Sitzung stand oben weiter `◉ <SLUG>`, ohne Hinweis und ohne Weg zum Login. Die Trade History blieb für eingeloggte Nutzer leer.
- **Ursache:** `site-header.js` prüfte nur den gemerkten Slug `sorion_own`. Token-Erneuerung gab es dreimal getrennt (profile/portfolio/rewards). `loadTrades` rief das async `userHeaders()` ohne `await` auf (Rest von BUG-050).
- **Fix (`f1d1af0` in `sorion-ui`, live):** gemeinsame Sitzungsverwaltung `window.SorionAuth` in `site-header.js`, Hinweisbalken + „Sign in", die drei Seiten angebunden, `await` ergänzt.
- **Offen:** (a) Inline-Skripte in `index.html`, `accuracy.html`, `rewards.html` lesen den Token noch roh (Fehler werden abgefangen). (b) `Sorion_pro/UI` ist nicht mehr deckungsgleich mit `sorion-ui` (`site-header.js` fehlt dort) - nicht in Richtung `sorion-ui` kopieren. (c) Trade History mit echter Anmeldung nicht gegengeprüft.
- **Status:** ✅ deployed 2026-12-11

## BUG-069 - Fantasie-Angebote ziehen den FMV bei Rare/SR hoch, MLS 3,89 Mio EUR (12.12.) - FIX LIVE (v3.10, 12.12.), Nachkontrolle offen

- **Symptom:** Liga-Ranking auf der Startseite: MLS 3,89 Mio EUR (Platz 2: 42.200 EUR). Ursache ist EINE Karte:
  Jalen Neal, Super Rare In-Season, einziges Angebot 4.000.000 EUR, Verkaeufe um 17,56 EUR, FMV 3.880.000 EUR.
- **Ursache (Regression aus v3.8, 671d901, 11.10.; in v3.9 auf 0,97 verstaerkt):** Prinzip 9 mischt bei Rare/SR das
  guenstigste Angebot VOR der alten Schutzregel (Prinzip 2, BUG-010: Floor zieht nur nach unten) in den Verkaufswert.
  Danach vergleicht die Schutzregel den Floor mit einem Wert, der schon zu 97 % aus dem Floor besteht, und greift nie.
  Nachgerechnet mit 1 Verkauf zu 17,56 EUR und Angebot 4 Mio: vor v3.8 17,56 EUR, seit v3.9 3.880.000 EUR.
- **Warum nicht aufgefallen:** Der Backtest zu v3.8/v3.9 misst nur Karten, die verkauft wurden, und den Median. Eine Karte mit
  Fantasie-Angebot verkauft sich gerade nicht, sie kommt in der Messung nicht vor. Sichtbar wurde es erst am 12.12., weil
  SR In-Season seit September gar nicht gerechnet wurde (BUG-067, behoben 11.12.).
- **Umfang:** FMV ueber 5x Verkaufsschnitt: Rare classic 56, Rare in-season 12, SR classic 106, SR in-season 20 Zeilen.
  Limited ist praktisch nicht betroffen (Floor-Gewicht hoechstens 0,20).
- **Messung (fmv_accuracy, Manager-Verkaeufe Rare+SR seit 19.10., Verhaeltnis Angebot zu avg_sales_est, Median-Fehler des
  Angebots):** bis 1,5x 13 % · 1,5-2x 12 % · 2-3x 28 % · 3-5x 118 % · ueber 5x 485 %. Bis 3x traegt das Angebot, darueber nicht.
- **Fix (v3.10, a00ff4a, Freigabe Jonas "mach beides"):** Floor-Gewicht 0, wenn das Angebot ueber dem 3-Fachen des
  Verkaufsniveaus liegt. Verkaufsniveau = das HOEHERE aus unserem Verkaufswert und dem Schnitt der letzten 10 Verkaeufe.
  **Abweichung vom Vorschlag** (dort nur unser Verkaufswert): der ist bei duenner Basis oft veraltet, die Regel haette auch
  gute Angebote verworfen.
- **Walk-Forward (50.624 Manager-Verkaeufe, `tools/analysen/2026-12-12_fantasiepreis-backtest.mjs`), ab 20.11., 874 Faelle mit Angebot
  ueber 2x Wert, Median / P90 / Anteil ueber 100 % Fehler:** v3.9 31,3 / 175 / 14,8 · **v3.10 31,5 / 115 / 11,0** · nur gegen
  unseren Wert 38,6 / 93 / 9,6. Alle 21.239 Faelle: Median 21,1 unveraendert, grobe Fehler 7,4 auf 7,2 %.
  Einschraenkung: Bezugsgroesse nach Ansicht beider Zeitraeume gewaehlt, kein reiner Blindtest.
- **Dazu:** 24h/7d-Prozente ignorieren Fantasiepunkte der Historie (11.10. bis 13.12.), sonst "-99 %" in den Flop-Movers.
  Schnittkanten in `market_move` nur fuer Rare/SR (in-season 12.12. + 14.12., classic 12.12. + 17.12.), Limited unberuehrt.
- **Live-Werte NICHT von Hand korrigiert:** 481 Karten betroffen (Jalen Neal SR 3.880.000 -> 3,06 EUR). Der Updater rechnet
  in-season in der Nacht 12./13.12. neu, classic bis ~16.12. MLS stimmt erst nach `refresh_market_aggregates` (09:20 UTC).
- **Bleibt:** `price_history` enthaelt die alten Fantasiepunkte, Preisverlaeufe einzelner Karten zeigen dort eine Spitze.
- **Lektion:** Wer eine Schutzregel bewusst durchbricht, muss den Fall testen, fuer den es sie gibt. Ein Median-Backtest
  ueber Verkaeufe kann Fantasie-Angebote grundsaetzlich nicht sehen.
