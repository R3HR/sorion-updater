# SORION — Handoff & Status

> Zentrale Übergabedatei für alle Bots/Agents. **Vor jeder Arbeit lesen, nach jeder Arbeit aktualisieren — auch bei kleinen Sessions!**
> **Squad-Bot - Wegweiser zu allen Dateien: `C:\craft-log\squad-bot\README.md`** (Function, Migrationen, Tabellen, Cron-Jobs, Actions, Secrets, Kanal-Aufteilung, offene Punkte). Erster Anlaufpunkt bei Bot-Arbeit.
> **Squad-Leaderboard-Spezifikation (24.08., von Jonas; fortgeschrieben bis 24.09.): [SQUAD_LEADERBOARD.md](SQUAD_LEADERBOARD.md)** - vollstaendiges Regel- und Rechenwerk (Zyklen, Punkte, Strafen, Cap-Entscheidungsbaum, Ausgabeformate; seit 24.09. zusaetzlich Sets, Bloecke/Strikes und die aktuellen Discord-Formate, Kapitel 15-18). **Maßgeblich bei Widerspruechen zu aelteren Notizen hier.**
> **Lineup-Optimizer (Konzept 04.09., IDEA-006): [LINEUP_OPTIMIZER.md](LINEUP_OPTIMIZER.md)** — bestmögliche Aufstellungen je Gameweek aus Portfolio-Daten, Zielgröße erwartete Belohnung in EUR; nicht gebaut, Bauplan in 4 Stufen, Stufe 0 = Regelwerk je Wettbewerb (`so5-competitions`).
> Bugs → [BUGS.md](BUGS.md) · Crashes/Sicherheit → [INCIDENTS.md](INCIDENTS.md) · Vorgemerkte Konzepte → [IDEAS.md](IDEAS.md)
> **Monetarisierungsstrategie (20.08., externe Product-Lead-Analyse): [MONETARISIERUNG.md](MONETARISIERUNG.md)** — Freemium-Empfehlung (Pro 3,99 €/Monat um Rendite-Suite/Alerts/Historie), Validierung vor Bau (Fake-Door + Founding Supporter), 5 priorisierte nächste Schritte. Preise/Schwellen sind Hypothesen.
> **Produktvision & Roadmap (20.08., Product-Lead-Analyse): [ROADMAP.md](ROADMAP.md)** — Vision, North Star (wöchentlich wiederkehrende Kern-Nutzer), 4 strategische Ziele, priorisierte Roadmap (P0: Launch + Tracking-Fixes vor JEDEM neuen Feature), Backlog inkl. DO-NOT-BUILD-Liste. Lebendes Dokument — bei größeren Sessions gegen den Ist-Stand prüfen und fortschreiben. Dabei gefunden: **Tracking-Whitelist-Lücke** — `trade_history`-Events werden von der `track`-Function still als `pageview` verbucht → Ökosystem-BUGS BUG-013 (`C:/craft-log/docs/BUGS.md`), 🔴 offen.
> **Technischer Bauplan** (Architektur, Datenfluss, FMV-Formel, Rechtemodell): [bauplan.html](bauplan.html) — Neubau via `node docs/bauplan.build.mjs`
> Funktionsübersicht (fertige Seite, im Browser öffnen): [funktionsuebersicht.html](funktionsuebersicht.html) — Neubau via `node docs/funktionsuebersicht.build.mjs` (bettet die Original-Schriften ein)
> Ökosystem-Ebene (geteilte Infra, CraftLog, Sicherheits-Review mit OFFENEN Befunden): `C:/craft-log/docs/HANDOFF.md` — bei Backend-Arbeit BEIDE lesen!

## Projekt-Überblick

Sorion = **Trading-Tool** für Sorare (FMV-Marktdaten, Portfolio mit P&L, Manager-Scout). CraftLog = separates, simples Craft-Tool (nur Sorare-Login). Entscheidung 22.07.: kein Merge.

| Komponente | Ort | Deployment |
|---|---|---|
| Preis-Updater (FMV) | `update-scarcity.mjs` + `lib/fmv.mjs` (EINE Quelle im Repo-Root — Dubletten `limited/rare/sr/` am 28.07. entfernt) | Railway, 3 Services (Update Limited/Rare/SR), alle bauen aus dem Repo-Root via `railway-<s>.toml`, keine Root Directory. Cron `*/5 22-23,0-4,16-20 UTC`, Env: `SORARE_APIKEY`, `DELAY_MS=1000`, `BATCH_SIZE=200`, `IN_SEASON_SHARE=0.80` (Stand 18.08., live gemessen: 200 Karten/Lauf, 1.200 ms/Karte, 4:03 Laufzeit). `MAX_RUN_MS`=255000 als Zeitbremse — greift derzeit nicht |
| Market-Harvester | `harvest-market-players.mjs` | Railway, täglich 05:30, `HARVEST_HOURS=26`; Quellen: liveAuctions + liveSingleSaleOffers; triggert danach update-pool/update-prices |
| Seed (in-season Spieler) | `seed-all-players.mjs` | Railway, manueller Trigger |
| **Kader-Abgleich** | `sync-club-rosters.mjs` | Railway (`railway-rosters.toml`), Cron **täglich 07:00 UTC** (18.08. von 04:00 verlegt — lag im Updater-Fenster, zusammen ~183 der 200 req/min; freie Stunden 5–15 und 21, 05:30 belegt der Harvester). Transferperiode; nach Deadline Day 01.09. auf wöchentlich `0 7 * * 1` stellen, im Januar-Fenster zurück auf täglich — Entscheidung Jonas 30.07.). Zieht via `football.clubsReady` + `club.activePlayers` ALLE aktiven Spieler und legt fehlende Zeilen mit `updated_at=epoch` an (inkl. Name/Team/Liga/Land/Position). **Clubzahl schwankt** (Testlauf 247, erster echter Lauf 228) — ein Grund fuer den taeglichen Rhythmus. Fuegt nur hinzu, ueberschreibt/loescht nie |
| Sorion-UI (Markt/Portfolio/Profil/Legal) | **PUBLIC Repo `sorion-ui`** (`C:\craft-log\sorion-ui`), seit 22.12.2026 die EINZIGE Quelle (Entscheidung Jonas) | GitHub Pages → **sorion.pro**. Dort ändern und pushen. `Sorion_pro/UI/` enthält nur noch die interne Statistik-Seite (`stats.html`, `stats.bat`, Schriften). CDN-Cache ~10 Min (`?v=x` zum Sofort-Testen) |
| CraftLog-UI | `C:\craft-log\Craft_Log UI\` kanonisch; live aus Repo `R3HR/Craft_log` (Clone: `craft_log-repo`) | GitHub Pages → **craftlog.pro**, inkl. `auth/callback.html` (OAuth-Redirect) |
| Edge Functions (11) | `C:\craft-log\supabase\functions\` | `npx supabase functions deploy <name>` (CLI eingeloggt). sorare-oauth (Actions: user_cards, **user_trades**, login, exchange, refresh, userinfo, cards, link_sorare, card_pull, recent_crafts, **squad_board** neu 20.08.), add-missing-players, get-pool, update-pool, update-prices (Metadaten-only), get-analytics, sorare-proxy, delete-account, **track** (Analytics-Beacon), **sync-portfolio** (Portfolio-Spiegelung mit TTL-Sperre), **squad-poll** (Squad-Manager-Poller via pg_cron alle 10 min + 5-Min-Fenster um die Claim-Frist, neu 21.08.) |
| DB | Supabase `jxhdlcpdupmkpsoytzes` | `card_prices` (Key: slug×scarcity×eligibility; +`position`, +`league_country` seit 30.07.), `price_history` (+eligibility), `pool_cache`, `fmv_accuracy` (+View `fmv_accuracy_stats`), `market_daily` (Vollmarkt-Tagessnapshot), `manager_sync`/`manager_cards`/`manager_trades` (gespiegelte Portfolios), `analytics_events`, `profiles` (+`sorare_verified`), `watchlist`, `sorare_users` |

## Aktueller Stand (2026-08-22)

**Wochenbilanz 18.–22.08. (Kurzfassung, Details in den Bloecken unten und in BUGS/INCIDENTS):**
- **Marktseite serverseitig** (~100 KB statt 15 MB/Besuch), Aggregate als **Materialized Views** (2 Refreshs/Tag, Advisory-Lock), Hero-Zahlen aus Tages-Snapshots, Client mit Backoff-Retries + Wachhund. Kaltstart-Timeouts und "913 Spieler"-Zaehler-Verwirrung damit Geschichte.
- **Datenbank 515 → 225 MB** (price_history-Swap, tote Indizes weg, Wochen-Rollup + Accuracy-Putzdienst via pg_cron). Free-Tarif wieder mit Luft.
- **INC-005 (22.08.):** Mein Cache-Waermer vom 21.08. legte Supabase ~1,5 h lahm (IO-Drossel + ueberlappende Cron-Laeufe). Stillgelegt, durch MVs ersetzt, Lehre dokumentiert: keine periodische Last auf gedrosselte Instanzen, Cron-Jobs brauchen Ueberlappungsschutz, am Folgetag `cron.job_run_details` pruefen.
- **Accuracy** wiederhergestellt (INC-004), eigene Seite `accuracy.html` hinter Fusszeilen-Link (Formel bleibt geheim), Befund: FMV systematisch ~47 % zu niedrig bei Limited in-season → Backtest-Harness ist der naechste Schritt.
- **Impressum vollstaendig auf beiden Domains** — letzter Launch-Blocker geschlossen. Discord-Fahne, Handy-Tauglichkeit, Rarity-Akzente, Budget-Rahmen (~14 EUR/Monat laufend) dokumentiert.
- **Updater:** In-Season taeglich durch (gewichtete Queue, BATCH 200/DELAY 1000), Roster-Cron 07:00. Kein zweiter API-Key noetig.
- **Regel fuer ALLE Sessions seit SEC-004 (22.08.):** Neue Postgres-Funktionen starten PRIVAT (Default-Privileges geaendert). Eine RPC, die das Frontend anonym aufrufen soll, braucht zwingend `grant execute on function ... to anon, authenticated` — und interne Funktionen brauchen `revoke ... from public, anon, authenticated` (BEIDES, immer). Pruef-Abfrage steht in der SEC-004-Migration.
- **FMV-Backtest gelaufen (22.08.) — Ergebnis liegt vor, Entscheidung offen:** `tools/fmv-backtest.mjs` (Walk-Forward ohne Leakage: jeder Verkauf wird nur aus den AELTEREN vorhergesagt; alle Varianten auf identischen Daten, damit Selektionseffekte jede gleich treffen). 153 Karten, 2.433 Vorhersagen:
  | Variante | Median-Abw. | Bias | <20% | am Deckel |
  |---|---|---|---|---|
  | **heute** (cap 1,05 · blend 0,35) | 26,4 % | +21,2 % | 41 % | **76 %** |
  | cap 1,25 · blend 0 | 20,0 % | +9,4 % | 51 % | 53 % |
  | cap 1,50 · blend 0 | 17,6 % | +4,1 % | 54 % | 38 % |
  | **bestes** (kein Deckel · blend 0) | **16,0 %** | **−1,0 %** | 57 % | 0 % |
  Die Rangfolge ist streng monoton: je lockerer der Deckel, desto genauer. **Der Befund trifft eine PRAEMISSE, nicht nur einen Parameter:** SELL_CAP unterstellt „solange ein Angebot unter deinem Preis steht, verkauft deins nicht" — die Daten widerlegen das, Verkaeufe finden regelmaessig deutlich ueber dem Floor statt (andere Serials, andere Jahrgaenge, Kaeufer will genau diese Karte). **Entscheidung Jonas noetig**, weil sich damit die BEDEUTUNG des FMV aendert (Verkaufspreis-Schaetzung vs. „sofort verkaeuflich") und alle angezeigten Preise ~20 % steigen wuerden. Empfehlung: cap 1,50 · blend 0 als Mittelweg (fast die volle Genauigkeit, behaelt einen Riegel gegen Absurditaeten).
- **Offen (ohne Eile):** ~~FMV-Backtest-Harness~~ · Support-Link (Ko-fi, wartet auf Account) · Roster-Cron nach 01.09. auf woechentlich · 23.08. 16:30 Cron-Health-Check (Erinnerung gesetzt).


**Daten-Pipeline:**
- InSeason/Classic live; Saisonflip 25/26→Classic läuft ligaweise und wird automatisch mitvollzogen (Karten-Bewertung folgt `inSeasonEligible` der Karte)
- **FMV v3.2 (22.08.):** Zeit-Decay (In-Season HL 3d/Fenster 21d; `CLASSIC_PROFILE` HL 14d/90d), Floor nur noch als Anker NACH UNTEN, ohne Sales → FMV null („ein Ask ist kein Preis"). 0 Sales = Marktzustand, überschreibt Altwerte (BUG-011-Fix 26.07.). **Neu in v3.2: `SELL_CAP` 1,05 → 1,50 und `FLOOR_BLEND` 0,35 → 0,00.** Backtest-belegt: Median-Abweichung 26,4 → 17,6 %, Verzerrung +21,2 → +4,1 %. Die alte Sellability-Annahme ist durch Daten widerlegt (Verkäufe finden regelmäßig weit über dem billigsten Listing statt). **Folge: alle Werte stiegen einmalig ~20 %** — kein Marktereignis. `market_move` vergleicht seither nur Snapshots derselben Formel-Generation (Migration `2026-08-22_fmv_v32_change_guard.sql`), der 7d-Chip bleibt bis 29.08. leer. Nach jeder künftigen Formeländerung: `node tools/fmv-backtest.mjs 200` laufen lassen UND diese Sperre auf das neue Datum ziehen.
- Updater pflegt bei jedem Durchlauf das rarity-korrekte Kartenbild mit (Backfill hatte Bilder quer kopiert)
- Accuracy-Tracking läuft: jeder neue Sale wird gegen den vorher geschätzten FMV geloggt (`fmv_accuracy`), UI-Anzeige auf der Marktseite ab 10 Samples pro Zelle
- Vollabdeckung: Spieler existieren immer in allen 3 Scarcities × 2 Eligibilities; Quellen: Seed + Harvester (Auktionen+Listings) + CraftLog-Import + **jede Portfolio-/Scout-Ansicht speist unbekannte Spieler ein**
- **Spieler-Vollstaendigkeit gefixt (31.07.):** Der neue Club-Filter deckte auf, dass Kader unvollstaendig waren (Dortmund 18 von 38). Erster Lauf des Kader-Abgleichs: **228 Clubs, 7.195 aktive Spieler, 7.342 Zeilen fuer 1.245 neue Spieler angelegt** (DB 111k → 118,7k Zeilen); Dortmund 22 → 36 Zeilen. Es fehlten ausschliesslich Nachwuchs-/Reservespieler ohne Marktaktivitaet — deren Slugs sind nicht ableitbar (`felix-kalu-nmecha`). Laeuft ab jetzt taeglich 04:00 UTC.
- **Updater pflegt zusaetzlich Verein, Liga, Liga-Land und Position mit** (`anyPlayer.activeClub` + `anyPositions` im bestehenden Query, kein Zusatz-Call). Ein voller Sweep dauert 2–3 Tage; bis dahin gemischte Alt-/Neu-Liganamen.
- **„Players Tracked" sinkt während des Saisonflips — KEIN Bug (geklärt 27.07.):** Die Marktseite zählt nur Zeilen mit fmv/floor/sale. Seit dem BUG-011-Fix werden In-Season-Zeilen der neuen Saison ehrlich geleert (keine Sales, oft kein Listing) statt Altwerte zu konservieren → ~19,8k sichtbar von 53,7k In-Season-Zeilen (27.07.). Die Spieler sind alle noch in der DB; die Zahl steigt von selbst, sobald 26/27-Karten gehandelt/gelistet werden. Classic wächst parallel (45k sichtbar).

**Sorion-UI (alles live auf sorion.pro):**
- Markt: **seit 19.08. serverseitig** — der Server liefert genau eine Tabellenseite (50 Zeilen), Aggregate aus den RPCs `market_overview`/`market_facets`/`market_leagues`, Movers und Trefferzahl als eigene Kleinabfragen. **~100 KB statt ~15 MB pro Besuch** (Faktor 150; Egress-Limit damit ~50.000 statt ~340 Besuche/Monat). Wichtige Details: "Players Tracked" behaelt bewusst die alte Definition (FMV ODER Floor ODER Sale — sonst spraenge die Zahl); die Trefferzahl-Zaehlung laeuft GETRENNT von der Seitenabfrage (`Prefer: count=exact` an der or()-Sichtbarkeitsregel lief in den Timeout, 5,0 s → 500) und wird je Filter gecacht nachgereicht; Suche debounced 300 ms; veraltete Antworten werden per Sequenznummer verworfen. Ausloeser war Jonas' Beobachtung „nur noch 913 Spieler getrackt" — das war der alte Zaehler, der beim 30-Sekunden-Laden hochzaehlte. In-Season/Classic-Toggle, ehrliche 24h/7d-Prozente, 7d-Marktbewegungs-Chips an den Avg-FMV-Boxen (Vollmarkt-Snapshots aus `market_daily`, deckungsgleich mit der angezeigten Avg-Zahl), Accuracy-Zeile, Movers, Platzhalterbild für Karten ohne Foto
- Portfolio (öffentlich per Manager-Slug, kein Login): P&L pro Karte (Kaufpreis via tokenOwner), Karten-Detail-Modal (Position/Markt/7d/30d-Trend+Sparkline), Filter (Rarity, Eligibility, Herkunft, Winners/Losers) + Sortier-Button-Leiste, 10-Min-Cache, FMV-Batches mit Retry
- **Filter (31.07.):** Club (Eingabe mit Vorschlagsliste), **Land → Liga** (verschachteltes Menue mit Flagge + Anzahl), Position (GK/DF/MD/FW — Gruppe erscheint erst, wenn die Spalte gefuellt ist). Kombinierbar mit Rarity/Eligibility/Suche. **Land ist Pflicht bei mehrdeutigen Liganamen** (24 erkannt: „Bundesliga" DE+AT, „Premier League" in 9 Laendern) — sonst wuerden fremde Klubs mitgefiltert; bei eindeutigen Namen bleiben Zeilen ohne Land erhalten.
- **Liga-Ranking (31.07.):** rechte Spalte neben Hero/Movers, buendig abschliessend (Inhalt absolut positioniert, sonst blaeht die Liste die Rasterzeile auf). Ligen nach FMV-Summe, gruppiert nach **Land+Liga**, mit eigenem Rarity-Umschalter (ALL/L/R/SR) — Titel nennt den Stand. Klick filtert die Tabelle. Bewusst FMV-Summe statt FMV×Stueckzahl (`available_supply` deckt nur ~40 % ab).
- Scrollbalken seitenweit im Sorion-Lila statt grau/weiss (Firefox + Chromium)
- **Trade History (01.08.):** Neuer Tab im Portfolio mit den REALISIERTEN Trades eines Managers. Quellen sind oeffentlich (kein Login): `soldSingleSaleTokenOffers` (Karte in `senderSide.anyCards`, Preis in `receiverSide.amounts`), `boughtSingleSaleTokenOffers`, `wonTokenAuctions` — gebuendelt in der neuen Action **`user_trades`** der Function `sorare-oauth` (kind: sold|bought|won; **Seitengroesse 30 ohne SORARE_APIKEY**, sonst Complexity 606 > 500). Zuordnung ueber den Karten-Slug, Einstand = letzter Kauf VOR dem Verkauf. Tabelle je Trade + Gesamtuebersicht (Einsatz, realisierter Gewinn, Gebuehren, Trefferquote), gesteuert vom NET/GROSS-Toggle. Verkaeufe ohne Kaufbeleg (Reward/Craft/Tausch) werden separat ausgewiesen statt als Gewinn gebucht.
- **Sorare-Marktgebuehr (31.07.):** Sorare zieht beim Verkauf ~5 % ab (Screenshot Jonas: "Marktgebuehr inkl. Steuerabgaben, falls zutreffend" -> "Du erhaeltst"). Unsere Sale-Preise und der FMV sind **brutto**; die Gebuehr steckt NICHT in der API (die `Fee`-Typen im Schema sind Blockchain-/Auszahlungsgebuehren). Zentrale Konstante `MARKET_FEE = 0.05` in portfolio.html. Portfolio hat einen Toggle **NET -5% / GROSS** (Standard NET, Label nennt die Basis; wirkt auf Kacheln, Sortierung, Stats), das Karten-Detail zeigt Erloes, **Break-even-Ask (Kauf / 0,95)** und Gebuehrenbetrag. **FMV bleibt bewusst brutto** (sonst nicht mehr mit Floor/letztem Sale vergleichbar); Accuracy-Tracking unberuehrt. **Noch nicht umgestellt:** Top/Flop der Manager Search (Markt- und Portfolioseite) rechnen weiter brutto — und ein spaeterer Calculator muss dieselbe Konstante nutzen.
- Manager Search (Scout): Nav-Punkt auf Markt- UND Portfolio-Seite — Kompakt-Bilanz (Stats + Top/Flop 3 Kauf→FMV) vor dem Voll-Portfolio
- Accounts: Signup (Double-Opt-In via Resend, Absender noch @craftlog.pro), Login, Reset, E-Mail-Wechsel, Profil (Sorare-Slug → Portfolio), DSGVO-Export + Konto-Löschung (`delete-account`). Header: `◉ <slug>` → Profil
- Einheitliches SORION_-Textlogo (blinkender Cursor), Startseite 38px
- Sprachen: Markt+Portfolio Englisch, Profil Deutsch — i18n später als eigenes Projekt, neue Texte auf Englisch (außer legal.html)

**Sicherheit:** SEC-001 geschlossen (neue sb_-Keys, Legacy disabled, alter Key verifiziert tot). Sorare-OAuth läuft mit dem alten, nie geleakten Secret; die App liegt auf einem unbekannten Account (TODO: neue App beantragen).

**Handel & Kosten (01.–02.08.):**
- **Sorare-Marktgebuehr (5 %)** wird beruecksichtigt: NET/GROSS-Umschalter im Portfolio (Standard netto), Break-even-Ask im Karten-Detail (`Kauf / 0,95`, NICHT `Kauf x 1,05`). Zentrale Konstante `MARKET_FEE` in portfolio.html. **FMV bleibt bewusst brutto** — sonst nicht mehr mit Floor und letztem Sale vergleichbar; Accuracy-Tracking unberuehrt.
- **Trade History** mit realisierten Trades (Kauf/VK brutto+netto, Haltedauer, Gewinn) und Gesamtuebersicht. **Toggle „Free cards"** blendet Verkaeufe ohne Kaufbeleg ein (Reward/Craft/Tausch): Einstand „—", P&L 0, ihr Erloes wird separat ausgewiesen und geht NICHT in Rendite-% und Trefferquote ein (Division durch null Kapital).
- **Verkaufsdatum** `last_sale_at`: Die Marktseite zeigt jetzt das Alter des letzten Verkaufs („3d ago", frisch gruen, alt gedaempft). Vorher war unklar, ob „LAST SALE 6,72 €" von gestern oder von vor drei Wochen stammte.

**Verbrauch & Speicher (01.–02.08.) — der groesste Umbau des Tages:**
- **Portfolios werden gespiegelt** (`manager_*`-Tabellen + Function `sync-portfolio`). Anzeigen kostet **0 Sorare-Anfragen** (vorher 6–16 pro Aufruf, bei jedem Neuladen erneut). Die Sperre haengt am MANAGER-SLUG: ein Manager wird hoechstens 1x/24 h geholt, egal wie viele — auch anonyme — Leute ihn ansehen. Eigener Sync-Knopf: 10-Minuten-Cooldown, nur fuer den eingeloggten Besitzer (Abgleich gegen `profiles.sorare_slug`, sonst 403).
- **`price_history` nur noch bei Preisaenderung** statt taeglich pro Karte. Vorher ~100.000 Zeilen/Tag (~3 Mio/Monat), fast alles Wiederholungen. Der Updater laedt die Historie jetzt EINMAL (45-Tage-Fenster) und leitet daraus sowohl die Schreibentscheidung als auch die 24h/7d-Prozente ab — **eine DB-Abfrage weniger** pro Karte.
- **Datenbank war ueber dem Free-Limit** (531/500 MB). Zwei verwaiste Indizes auf `price_history` entfernt (stammten vom 30./31.07., Zweck entfallen) → **422 MB**. Wichtig: `drop index` loescht keine Daten, und der Platz wird sofort frei — `vacuum full` ist dabei unnoetig und sperrt nur.
- **Marktseite serverseitig vorbereitet:** RPCs `market_leagues`, `market_facets`, `market_overview` + Index angelegt. Ziel: 15 MB und 199 Anfragen pro Besuch → ~50 KB. **Frontend-Umbau steht noch aus.**

**Konten (01.08.):**
- **Sorare-Verknuepfung** (`link_sorare`): Der Sorare-Login ist KEIN zweiter Kontotyp, sondern der Nachweis fuer den Managernamen — ein Premium-Modell braucht EINE Konto-Identitaet. Prueft Sorion-JWT UND Sorare-Token, 409 bei fremd verknuepftem Slug, setzt `sorare_verified`. Von Jonas getestet: funktioniert, **die bestehende OAuth-App deckt beide Domains ab**.
- **Header-Fehler behoben:** Beim Ansehen fremder Portfolios uebernahm der Header den fremden Manager, und `sorion_manager` wurde ueberschrieben — „Portfolio" landete danach beim Fremden. Identitaet (`sorion_own`) und Ansicht sind jetzt getrennt.
- **DSGVO nachgezogen:** `delete-account` ruft `purge_manager_data(slug)` (haengt am Slug, CASCADE greift dort nicht), Export enthaelt `portfolio: { sync, cards, trades }`, legal.html Abschnitt 5b beschreibt die Spiegelung.

**Messung (30.–31.07.):** Eigenes cookiefreies Analytics statt Plausible (Abo abgelaufen). Beacon-Function `track`, Auswertung nur fuer Admin (`is_analytics_admin`, Mail `jonas.rehr@outlook.de`), Dashboard `UI/stats.html` **nicht im oeffentlichen Repo**. Custom Events: manager_search, portfolio_view, card_detail, elig_toggle, scarcity_switch, signup_done, login_done, trade_history.

**Kapazitaet — gemessen 02.08.:** Gleichzeitigkeit ist NICHT das Problem (8 Besucher parallel → 2,4 s, null Fehler). Der Flaschenhals ist der Traffic: Marktseite ~15 MB pro Besuch → auf dem Free-Tarif (5 GB) nur ~340 Aufrufe/Monat. Portfolio dagegen 25 KB. Deshalb ist der serverseitige Umbau der Marktseite die wichtigste offene Aufgabe vor jeder Promotion.

**Durchsatz des Preis-Updaters (18.08.) — kein zweiter API-Key nötig, live gemessen:**
- **Ausgangsfrage:** Hilft ein zweiter Sorare-API-Key (200 req/min), um Limited tagesaktuell zu bekommen? **Nein.** Gemessen lief der Updater bei 31 req/min je Service, drei Services = 93 von 200 erlaubten. Wir waren nie rate-limitiert, sondern **selbst gedrosselt** — durch `DELAY_MS` und das 12-h-Cron-Fenster.
- **Der Denkfehler, der fast teuer wurde:** Zuerst gerechnet „120 Karten x 1,5 s sleep = 3 min, also passt BATCH_SIZE=190". Falsch — pro Karte kommen ~200-430 ms Netzwerk dazu (Sorare-Call + zwei Supabase-Writes). Der sleep ist NICHT die Taktzeit. 190 haette den 5-min-Slot gesprengt, Railway haette den naechsten Tick UEBERSPRUNGEN und der Durchsatz waere *gesunken*.
- **Loesung statt Raten:** `MAX_RUN_MS` (255 s) als harte Zeitbremse. `BATCH_SIZE` ist damit nur noch eine Obergrenze; nicht bearbeitete Zeilen behalten ihr `updated_at` und kommen beim naechsten Tick zuerst dran (die Batch ist nach Alter sortiert). Der Lauf loggt jetzt Laufzeit und ms/Karte.
- **Gewichtete Queue** (`IN_SEASON_SHARE=0.80`): Vorher zog die Queue stur die aeltesten Zeilen — In-Season und Classic bekamen gleich viele Slots, obwohl Classic eine FMV-Halbwertszeit von 14 Tagen hat. Zwei getrennte Queries + Auffuellung, falls eine Sorte ihr Kontingent nicht ausschoepft. Der Index `(scarcity, updated_at)` traegt den Eligibility-Filter mit (580-920 ms).

| gemessen 18.08. | vorher | nachher |
|---|---|---|
| Karten/Lauf | 120 | **200** |
| ms/Karte | 1.760 | **1.200** |
| Laufzeit | 3:30 | 4:03 (Slot: 5:00) |
| In-Season-Anteil | 50 % | **80 %** (exakt 160/40) |
| In-Season voll durch | alle 2,4 Tage | **alle 0,89 Tage** |
| Classic voll durch | alle 2,4 Tage | alle 3,5 Tage |
| Anfragen/min (3 Services) | 93 | 148 von 200 |

- **Env in Railway** (je Service Updater Limited/Rare/SR): `DELAY_MS=1000`, `BATCH_SIZE=200`, `IN_SEASON_SHARE=0.80`. `MAX_RUN_MS` = Default 255000.
- **Railway ist schneller als lokal gemessen:** 1.200 statt vorhergesagter 1.430 ms/Karte — die Latenz zu Supabase ist von Railway aus geringer. Deshalb greift die Zeitbremse gar nicht (`Skipped: 0`), BATCH_SIZE ist die bindende Grenze.
- **Club_Rosters von 04:00 auf 07:00 verschoben:** 04:00 lag im Updater-Fenster, zusammen ~183 der 200 req/min. Freie Stunden sind 5-15 und 21; 05:30 belegt der Harvester (**eigenes Railway-Projekt**, gleicher Key).
- **Ein zweiter Key wuerde erst zaehlen**, wenn ALLE 122k Zeilen taeglich sollen: 85 req/min ueber 24 h bzw. 170/min im 12-h-Fenster.

**FMV-Genauigkeit — Befund 20.08. (Jonas: „30 % Abweichung empfinde ich als viel"):**
Erste Auswertung der wiederhergestellten fmv_accuracy (14.968 Zeilen vom ersten Tag, 1.000-Zeilen-Stichprobe signiert analysiert):
- **Der Fehler ist GERICHTET, nicht zufaellig:** Limited in-season verkauft sich im Median **+46,7 % UEBER unserem FMV, 87 % aller Sales liegen drueber**. Schlimmster Bereich: FMV 1–5 EUR → Median **+71,5 %**. Teure Karten (>20 EUR) nur +11 %. Classic limited nur +6,5 % → das Problem haengt an in-season.
- **Hauptverdaechtige (in dieser Reihenfolge):** (1) `SELL_CAP = Floor x 1,05` — FMV wird am NIEDRIGSTEN Ask gedeckelt, Verkaeufe liegen naturgemaess darueber → eingebaute Unterschaetzung, im Billigsegment brutal. (2) `FLOOR_BLEND 0,35` zieht zusaetzlich Richtung Floor. (3) Saisonstart = steigender Markt (Avg +53 % seit Flip); ein nachlaufender Schaetzer (HL 3d) hat im Aufwaertstrend systematisch positiven Bias — Classic (stabiler Markt) zeigt entsprechend kaum Bias. (4) Serial-Premiums maesten den rechten Rand (P95 ~+300 %).
- **Vorsicht:** Tag-1-Daten in einer heissen Marktphase — NICHT blind kalibrieren. Beschlossener Weg: **Backtest-Harness** (Offline-Script im Updater-Repo: spielt FMV-Varianten gegen echte Verkaufssequenzen durch — Cap 1,05/1,25/ohne, Floor-Blend 0,35/0,20/liquiditaetsgewichtet — und misst Median-Fehler + Bias je Variante). Erst dessen Zahlen entscheiden die Formelaenderung. Accuracy parallel ~1 Woche weitersammeln.
- **UI-Entscheidung Jonas (20.08.): Accuracy runter von der Marktseite.** „Wir werden nie einen wunderschoenen Wert hinbekommen" — die drei Boxen sind jetzt eine eigene Seite `accuracy.html` hinter dem Fusszeilen-Link „FMV Accuracy": Transparenz fuer Suchende, kein Aushaengeschild. Die Seite erklaert die MESSUNG (Median-Gap zu echten Sales, 48h/30d) und warum FMV besser ist als Floor/Durchschnitt — **verraet aber bewusst KEINE Formel-Zutaten** (zweite Vorgabe Jonas: Rezept bleibt geheim, siehe Security-Prep 27.07.). SEASON/CLASSIC-Labels stehen dort direkt am Wert.

**DB-Diaet abgeschlossen (20.08.): 515 → 225 MB.** price_history per Tabellen-Swap dedupliziert (1,69 Mio → ~520k Zeilen, 346 → <100 MB), tote Indizes weg (pkey 37 MB/0 Scans u. a.), Wochen-Rollup `price_history_rollup(90)` laeuft montags 06:30 via pg_cron (greift ab ~Ende Oktober). Drei Editor-Fallen dokumentiert in BUG-018 — die wichtigste: **Migrationen im SQL-Editor immer „ohne RLS" ausfuehren.** Free-Tarif hat damit wieder ~275 MB Luft.

**INFRASTRUKTUR-ENTSCHEIDUNG 25.08.: Supabase Pro.** Nach zwei Totalausfaellen in drei Tagen (INC-005, INC-006) und trotz erheblicher Optimierung (Marktseite 15 MB → 100 KB, DB 515 → 225 MB, Materialized Views, Updater-Fenster halbiert). INC-006 hat bewiesen, dass KEIN Programmierfehler dahintersteckt, sondern das erschoepfte Burst-Budget der NANO-Instanz (Kante bei 04:55: 0,14 s → 43,9 s ohne Uebergang, exakt am Ende des naechtlichen Updater-Fensters). Neuer Kostenrahmen: ~37 EUR/Monat statt ~14 (Railway 6 $ + Domains ~100 EUR/Jahr + Supabase Pro 25 $). Monatlich kuendbar — bei erfolgreicher Index-Bereinigung ist ein Rueckschritt zu pruefen.

**Budget-Rahmen (20.08., Jonas):** Laufende Kosten heute: Railway 6 $/Monat (Updater-Crons) + ~100 EUR/Jahr Domains (sorion.pro + craftlog.pro) = **~170 EUR/Jahr, ~14 EUR/Monat**. Mit Supabase Pro (25 $/Monat) waeren es **~38 EUR/Monat, ~450-470 EUR/Jahr** — eine bewusste Ausgabe, solange die Seite nichts verdient. Deckungsmarken fuer Monetarisierung: laufend ~14 EUR/Monat (~7 Nutzer a 2 EUR), Vollstack ~38 EUR/Monat (~19 Nutzer a 2 EUR). Regel fuer alle kuenftigen Sessions: **kostenlose Loesungen zuerst ausschoepfen** (Indizes, Snapshots, Diaet, Rollup — siehe BUG-015 bis -017), das Upgrade an messbare Signale koppeln (Fehlergraph rot trotz Fixes, 500-MB-Marke trotz Diaet nicht haltbar), und bei neuen Features die Folgekosten (Egress/Compute/Speicher) benennen. Gemessene Einordnung: Free-Tarif traegt den JETZIGEN Stand; Pro traegt das 100- bis 500-Fache des heutigen Traffics und 3,5-10+ Jahre Datensammlung (je nach Rollup).

## Squad-Manager (IDEA-003) — Vorarbeiten 20.08.

- **Konzept:** [IDEAS.md](IDEAS.md) → IDEA-003 (Leaderboard nach Ø-Punkten, Aufstellungs-Snapshots, Player-Cap-Überwachung). Feature landet auf **sorion.pro** (Entscheidung Jonas 20.08.), Weg über OAuth.
- **API-Wissen** (Squad-Typen, was öffentlich geht, kein Abgabe-Zeitstempel): Ökosystem-HANDOFF `C:/craft-log/docs/HANDOFF.md` → „API-Wissen: Squads".
- **Erledigt:** (1) Neue Action `squad_board` in `sorare-oauth` (deployed, Negativ-Test ✅) — liefert Squad-Stammdaten + Squad-Board-Steps inkl. `squadLeaderboardLineups`. (2) Sorion-OAuth-Flow bewahrt jetzt das Sorare-Token auf (`callback.html` → `sorare_access_token`/`sorare_refresh_token` in localStorage; Logout in `profile.html` räumt beide) — vorher wurde es nach `link_sorare` verworfen. Deployed nach sorion.pro (Commit `f1f8c8b` in sorion-ui).
- **✅ Erster Live-Test 20.08. (Jonas' Token, Squad „Handpicked", 10/10, Captain jr3hr):** Funktioniert. Board = **Level-Steps** mit Punktezielen (700→980→1060→1140→1280), Staten CLAIMED/CLAIMABLE/PRE_MATCHDAY_LOCKED/LOCKED; pro abgeschlossenem Step komplettes 10er-Ranking. **Squad-Lineups sind `ThresholdPickerTaskLineup`** (Task-Lineup, NICHT So5Lineup — deshalb war das erste Appearance-Fragment leer). Action um `... on TaskLineupInterface { aasmState score taskAppearances { captain locked lockedAt score player anyCard } } }` erweitert + deployed. `lockedAt` = Deadline pro Karte → perfekt für den Snapshot-Poller. **`nextMatchdayAt` = 21.08. 07:00Z (09:00 dt.)** — Squad-Spieltag ≠ Classic-GW-Start (16:00)!
- **✅ Re-Test 20.08. mit TaskLineup-Fragment: voller Erfolg.** Pro Lineup kommen Spieler (Slug), Karte (Step 700 lief mit common-Karten), Captain, Einzel-Scores, `aasmState` und **`lockedAt` pro Karte** (= Anpfiff des jeweiligen Spiels — Lock ist pro Spieler, nicht global; Poller muss vor dem frühesten Anpfiff laufen).
- **✅ Player-Cap-Auswertung rückwirkend verifiziert (Konsolen-Auswertung über `taskAppearances`):** Step 700: **Messi 6× aufgestellt (Cap 4 gerissen)** — MaisonPanda, FFGAJ, ParisBoemboem, Sorare_Jens, McBeast, JR3HR. Step 980: kein Verstoß, aber 4 Spieler exakt am Limit (Ginter, Kökçü, Nübel, Trossard). Wer chronologisch der 5./6. war, ist rückwirkend nicht feststellbar → dafür braucht es den Snapshot-Poller.
- **✅ Sichtbarkeits-Frage BEANTWORTET (21.08. live):** `PRE_MATCHDAY_LOCKED` heißt „Aufstellen noch nicht möglich" — der Step öffnet erst zum Matchday-Start (09:00). VOR 09:00 kann also niemand aufstellen (Snapshots 00:07 + 09:02: 0 Lineups). **Sobald ein Lineup gesetzt ist, ist es SOFORT per API sichtbar** (09:15, Minuten nach Jonas' Aufstellung: Step-State `LINEUP_SET`, `lineups=1 [JR3HR]`) — lange vor den per-Karte-Locks (Anpfiff). → **Der Poller kann die Aufstellungs-Reihenfolge live erfassen; der 5. Manager beim Player-Cap ist identifizierbar.** Sorare Inside („Squad Insights": Player/Team/Captain-Exposure, Manager-Häkchen, Risk Flags) bestätigt die Live-Sichtbarkeit — zeigt aber weder Reihenfolge noch Ø-Punkte-Historie: das bleibt Sorions Mehrwert.
- **Test-Infrastruktur 21.08. (lokal), Poller v2:** Script `C:\craft-log\tools\squad-snapshot.mjs` (Snapshot + Kurzlog nach `C:\craft-log\_squad_snapshots\`; Token in `~\.claude\secrets\sorare_token.json`, Refresh automatisch). Scheduled Tasks (Claude-App, laufen NUR bei offener App; verpasste Läufe werden nur einmalig nachgeholt): Snapshots **alle 15 Min rund um die Uhr** (Vorgabe Jonas 21.08.: Spiele können nachts liegen, MLS ~04:30 — feste Endzeit wäre falsch). Poller stoppt NICHT zeitgesteuert, sondern über Marker `SNAPSHOT_DONE`, sobald ≥9/10 Lineups **gesperrt** sind — ein Lineup gilt als gesperrt, sobald EIN `taskAppearance` `locked` ist (erster Anpfiff = keine Umstellung mehr). Beim DONE-Lauf fährt derselbe Task direkt die Abschluss-Auswertung (First-seen-Reihenfolge inkl. Umstellungen, Cap-Check, schreibt hierher, deaktiviert sich). Die frühere fixe 21:10-Auswertung („squad-tag-auswertung") ist GELÖSCHT. Reaktivierungs-Task täglich 08:45. Hinweis: Die 09:05-Morgen-Auswertung lief, hat aber nichts geschrieben (vermutlich Permission-Stopp im Scheduled-Run) — Befund manuell dokumentiert.
- **✅ Holo/Skin wird jetzt erfasst (21.08., deployed):** Holo ist KEINE Rarity, sondern ein Skin (`enum Skin { STANDARD HOLO SHINY FULL_ART }`; alle Squad-Karten sind `rarityTyped: common`). `squad_board`-Query um `anyCard.skinEdition { skin skinName bonus }` erweitert — live verifiziert: JR3HR spielt Raya als HOLO (bonus 1.1), ParisBoemboem Shiny-Raya + Shiny-Ødegaard (bonus 1.05). Snapshots vor dem Deploy (21.08. ~09:43) enthalten das Feld nicht rückwirkend.
- **Cap-Rätsel Step 700:** Messi 6× trotz „Cap 4“ — entweder galt die Regel dort noch nicht oder sie greift erst ab einem bestimmten Step. Squad-intern klären.
- **✅ CLOUD-POLLER LIVE (21.08., Entscheidung Jonas):** Edge Function **`squad-poll`** + `pg_cron` `*/15 * * * *` (Job `squad-poll-15min`) → läuft unabhängig von Jonas' Rechner, auch nachts (MLS-Locks ~04:30).
  - **Tabellen** (Migration `migrations/2026-08-21_squad_manager.sql`, eingespielt via `supabase db push`; alle RLS ohne Policies = nur Service-Role): `squad_tokens` (1 Zeile; Tokens in DB statt Secret, weil Sorare Refresh-Tokens ROTIERT — Function schreibt frische Werte zurück), `squad_snapshots` (Roh-Snapshot je Poll des offenen Steps, TTL 24 h, löscht die Function selbst), `squad_lineup_log` (dauerhaft: Step×Manager×Spieler mit first/last_seen_at, removed_at, captain, skin, locked → First-seen-Reihenfolge für den Player-Cap), `squad_step_scores` (dauerhaft: Punkte/Ranking je Step×Manager → Ø-Leaderboard).
  - **Auth:** `verify_jwt = false` + Header `X-Cron-Secret` gegen Secret `SQUAD_CRON_SECRET` (Muster wie CRON_SECRET; Klartext NUR bei Jonas lokal in `~\.claude\secrets\squad_cron_secret.txt` + im pg_cron-Job; Migration im Repo enthält Platzhalter `__SQUAD_CRON_SECRET__`). Actions: `poll` (Default), `seed_tokens`, `status`. Negativ-Test 403 ✅.
  - **Erster Poll 21.08. 10:01 verifiziert:** 110 lineup_log-Zeilen (inkl. Gratis-Backfill der fertigen Steps 700/980 — Messi-6×-Beleg jetzt dauerhaft in DB), 22 score-Zeilen, Snapshot geschrieben. Achtung: `first_seen_at` der Backfill-Steps = Poll-Zeitpunkt, nicht echte Reihenfolge.
  - **UI-Zugriff später NICHT per Direkt-Read** (RLS zu!), sondern über eigene Function/RPC.
- **Lokale Scheduled Tasks (Claude-App):** nach Verifikation des ersten pg_cron-Laufs deaktiviert — Cloud übernimmt. First-seen des heutigen Steps aus der lokalen Phase: 1. JR3HR ~09:10, 2. ParisBoemboem ~09:43 (lokale Snapshots in `C:\craft-log\_squad_snapshots\` bleiben als Beleg).
- **✅ Neue Action `cap_report` in `squad-poll` (21.08., deployed):** je Spieler alle Manager in First-seen-Reihenfolge inkl. **Skin + Karten-Slug** (`{action:'cap_report', limit?:4, step_id?}`), auch entfernte Einträge. **Erster aufgeklärter Cap-Fall (Step 1060): Gouiri 5×** — 5. war `sorare_jens` 14:45 dt., ABER mit **HOLO** (wertvollste Version im Konflikt; davor 3× STANDARD jr3hr/andreihaha/ffgaj + SHINY mcbeast). Grenzen: 15-min-Raster (gleicher Snapshot = nicht ordnbar), first_seen vor Cloud-Start trägt den Backfill-Zeitpunkt (10:01).
- **⚠️ Squad-Regel präzisiert (Jonas, 21.08.) — Cap ist wertigkeitsbasiert, nicht rein zeitlich:** Eine Chroma-Version (Skin > Standard) darf den 5. Slot **claimen**; am Ende bleibt die **wertvollste Karte** stehen, sofern genug Basics (Standard) im Konflikt sind — weichen muss der niedrigste Skin (bei Gleichstand: zuletzt gekommen / wer nicht geclaimt hat). Gouiri-Fall: Jens' Holo bleibt, sein Versäumnis war nur das fehlende Claimen; einer der 3 Basic-Halter muss weichen — laut Jonas trifft es ihn selbst (jr3hr). Die genaue Weich-Reihenfolge unter gleichwertigen Basics (ältester? jüngster? Absprache?) beim UI-Bau mit Jonas klären. **Gelebter Präzedenzfall Raya:** ffgaj kam 12:15 als 5. (SHINY), der einzige Basic-Halter mcbeast nahm seinen um 13:30 raus → 4. Skin-Rangfolge aus API-`bonus`: STANDARD 1 < SHINY 1.05 < HOLO 1.1 (< FULL_ART). → Die UI-Cap-Ampel muss zweistufig sortieren: Skin-Wert desc, dann first_seen asc, und „wer muss weichen“ ausweisen.
- **✅ Discord-Bot live (22.08.):** Webhook „Pick" in `#🚨alert🚨`, Meldungen auf **Englisch** (Squad ist international). Events: Aufstellung gesetzt · ⚠️ Cap erreicht (mit „wer muss noch stellen") · 🚨 Verstoß inkl. Reihenfolge, Bonus je Karte und Begründung wer weichen muss · ✅ Konflikt gelöst. Dedup über `squad_notifications` (event_key als PK → jede Meldung genau einmal). Secret `DISCORD_WEBHOOK_URL`.
- **✅ Cap-/Claiming-Regel final (22.08., offizieller Squad-Regeltext):** Ein Spieler darf von max. 4 Managern aufgestellt werden. Stellt ein **5.** auf, gilt: Er **behält** seine Karte, wenn (a) sein Bonus höher ist als der eines der ersten vier UND (b) er das **vor 19:00 am Lock-Tag** in `#📈-lineups` postet und den Betroffenen @mentioned — dann weicht **der Gemeinte**. Ohne gültigen Claim (kein Post, zu spät, oder Bonus nicht höher) muss **der 5. selbst** einen anderen Spieler aufstellen, unabhängig von der Seltenheit. **Bonus = Gesamtbonus abzüglich Captain** (fix +50 %, verifiziert als `captainBasisPoints`=5000); Bestandteile Skin/Collection/XP — Skin allein genügt nicht (Messi 22.08.: jr3hr Holo+Collection **+15 %**, paris/mcbeast Shiny +10 %, ffgaj Standard +3 %). ⚠️ **Den Claim-Post kann der Bot NICHT prüfen** (Webhook sendet nur) — die Meldung zeigt deshalb beide möglichen Ausgänge. Automatische Prüfung bräuchte einen echten Discord-Bot mit Leserecht auf `#📈-lineups`.
- **✅ Claim-Deadline-Erinnerung (22.08.):** An Spieltagen um **18:30 Berliner Zeit** postet der Bot `@everyone` mit dem Hinweis, dass Claims nach 19:00 ungültig sind — inklusive der **konkret offenen Konflikte** (wer wen claimen müsste, oder dass kein gültiger Claim möglich ist) und der Spieler, die bereits bei 4/4 stehen. Umsetzung im Poller selbst (läuft `*/15`, trifft 18:30 exakt) statt als eigener Cron — damit ist die Sommer-/Winterzeit automatisch korrekt (`Europe/Berlin`). Guard: nur bei offenem Step und **solange noch nichts gesperrt ist**; Dedup über `claimdeadline:<step>:<YYYY-MM-DD>` (genau eine Erinnerung pro Tag). `allowed_mentions.parse=['everyone']` für den echten Ping.
- **✅ Bot IST der Claim (Entscheidung Jonas 22.08.):** Der Bot-Post in `#📈-lineups` **gilt als Claim** — der Manager muss nichts mehr selbst posten („alles andere wäre doppelt gemoppelt"). Damit ist der Fall eindeutig entscheidbar: 5. Kopie mit höherem Bonus **vor 19:00** → gültiger Claim, der Schwächste der ersten vier wird angepingt und muss tauschen. Höherer Bonus, aber **nach 19:00** → „Too late to claim", der Späte stellt um. Kein höherer Bonus → „no claim possible", der Späte stellt um. Ziel-Channel über Secret `DISCORD_LINEUPS_WEBHOOK_URL` (Fallback: Haupt-Webhook). **Anzeigename:** kein `username`-Override im Code (22.08. entfernt) - es gilt der in Discord am Webhook hinterlegte Name (aktuell beide 'Coordinator Bot'). Umbenennen also direkt in Discord, ohne Deploy.
- **INTERN, nicht kommunizieren (Jonas 22.08.):** Auf die 19:00-Frist liegt eine **stille Toleranz von 10 Minuten** (`CLAIM_GRACE_MIN` in `squad-poll`). Grund: Sorare liefert keinen Abgabe-Zeitstempel, wir sehen nur den ersten Poller-Kontakt (im Claim-Fenster bis zu 5 Min spaeter) - ohne Puffer wuerde jemand faelschlich als 'zu spaet' gelten. Alle Discord-Texte nennen weiterhin ausschliesslich 19:00, damit die gefuehlte Frist nicht auf 19:10 wandert.
- **WICHTIG - Claim-Frist haengt am Anpfiff, nicht nur an 19:00 (Befund Jonas 22.08.):** Ein Lineup ist gesperrt, sobald die ERSTE Karte darin anpfeift. Wer tauschen soll, braucht davor noch **30 Minuten** (`SWAP_MIN`). Effektive Frist gegen Manager X = frueher von (19:00 + stille Toleranz) und (Anpfiff von X minus 30 Min). **Klarstellung Jonas 22.08.: Die Anpfiff-Regel macht die Frist nur FRUEHER, nie spaeter - 19:00 bleibt harte Obergrenze** (entspricht dem Regeltext 'no later than 7 PM'). Bei einem 21:30-Anpfiff gilt also weiterhin 19:00, bei 13:30-Anpfiff dagegen 13:00. Gemessen am 22.08.: 6 Manager sperrten schon **13:30** (Frist 13:00), maisonpanda 21:30, sorare_jens **01:30 nachts** - eine pauschale 19:00-Frist waere fuer die einen zu spaet und fuer die anderen zu frueh gewesen. Quelle: `taskAppearances.lockedAt` (= Anpfiff des jeweiligen Spiels), seit 22.08. als Spalte `locked_at` gespeichert.
- **Erinnerung ist dynamisch UND bedingt:** feuert 30 Min vor der FRUEHESTEN echten Frist des Steps (nicht mehr fix 18:30) und nennt Fristzeitpunkt und ersten Anpfiff. **Sie kommt nur, wenn es etwas zu tun gibt** (Vorgabe Jonas 22.08.): offener Konflikt (5. Kopie) ODER ein Spieler steht bereits bei 4/4, waehrend noch jemand aufstellen muss - dann waere der Naechste automatisch der 5. Stehen alle Spieler unter dem Cap, gibt es keinen @everyone-Ping.
- **Zeitliche Genauigkeit an der Frist:** Zusätzlicher Cron `squad-poll-claimwindow` (`*/5`), der über `window:'claim'` außerhalb **17:30–19:15 Berlin** sofort verworfen wird → Unschärfe am 19:00-Stichtag nur noch 5 statt 15 Minuten, ohne den ganzen Tag häufiger zu pollen (Lehre aus INC-005).
- **Echte @-Pings:** Tabelle `squad_discord_users` (sorare_slug → discord_id) + Action `set_discord_ids` (`{map:{slug:id}}`). Ohne hinterlegte ID fällt die Meldung auf reinen Text `@slug` zurück (kein Ping). **✅ Alle 10 IDs hinterlegt (22.08.)**, Quelle/Pflege: `~\.claude\secrets\discord_ids.txt`, Einspielen per `set_discord_ids`. Ping live getestet. Zweiter Webhook `DISCORD_LINEUPS_WEBHOOK_URL` → Channel `1528702115005071430` (Claims), Alerts weiterhin im Haupt-Channel.
- **Stolperfalle beim Testen:** Discord antwortet auf Requests mit Pythons Standard-User-Agent (`Python-urllib/*`) mit **403**. Lokale Testskripte brauchen einen eigenen `User-Agent`-Header; `curl` und die Edge Function (Deno-fetch) sind nicht betroffen.
- **Leaderboard-Auswertung (22.08.) - NUR auf Abruf, der Bot postet es NICHT** (Vorgabe Jonas: das Leaderboard pflegt er selbst in Claude Cowork, eigener Kanal). Action `leaderboard` rechnet den offiziellen Season-Modus: Platzierungspunkte je Game Week (1.=10, 2.=9, 3.=8, 4.=6, 5.=5, 6.=4, 7.=3, 8.=2, 9.=1, 10.=0), **Stage-Bonus = Stage-Nummer fuer die Raenge 1-3** einer geschafften Stage (nur die drei zaehlen zum Squad Score - bestaetigt: Step 700 totalScore 1212,7 = Summe der Top 3), **-5 fuer fehlendes Lineup** (Abmeldungen kann der Bot nicht kennen -> per `excuse:["step_id:slug"]` erlassbar), `seed:{slug:punkte}` fuer Altbestand. Die 5 Board-Steps (700/980/1060/1140/1280) SIND die Stages 1-5.
- **Stage-Nummern je Board (Fix 22.08.):** `board_id` wird jetzt in `squad_step_scores` mitgeschrieben. Ohne das waeren die Stage-Nummern beim naechsten Board von 1..10 weitergelaufen statt zweimal 1..5 - der Stage-Bonus haette still falsch gerechnet. (Die 'STAGE CLEARS'-Zeile im Board von Jonas zeigt, dass es im Set schon ~5 Boards gab.)
- **!! OFFEN & WICHTIG (23.08. mit Jonas): Der Cap-Tie-Break nutzt die FALSCHE Rangfolge.** Bei gleichem Bonus entscheidet laut Regel der Leaderboard-Platz. `lbPos` in `squad-poll` rechnet dafuer aktuell den **Durchschnitt aus unseren gespeicherten Steps** - das offizielle Board rankt aber nach **Punkten** (Platzierung + Stage-Bonus - Strafen) ueber das ganze Set. Die Reihenfolgen weichen ab (z. B. Namiunk_022: Platz 6 nach Punkten, Platz 9 nach Ø). Folge: Bei einem Gleichstand-Claim kann der Bot den Falschen benennen. Zu tun: (a) `lbPos` auf die Punktewertung der `leaderboard`-Action umstellen, (b) Seeding der Set-Historie, sonst bleibt die Rangfolge unvollstaendig. Jonas erklaert am 23.08. die Regel-Details.
- **Offen fuers Leaderboard:** (1) Seeding ohne Doppelzaehlung - unklar, welche Stages im 21.08.-Stand schon enthalten sind. (2) Laufende Game Weeks sind vorlaeufig (Platzierungen aendern sich bis zum letzten Anpfiff).
- **✅ Captain-Ausnahmen (23.08.):** Tabelle `squad_overrides` + Action `override` (`{op:'add'|'list'|'remove', kind, value, step_id?, note?}`). Vier Arten: **`position_exempt`** (Position vom Cap ausnehmen - Anlass: zu wenige Torhueter fuer den GK-Cap), **`player_exempt`** (einzelner Spieler), **`cap`** (abweichende Cap-Zahl fuer den Step), **`excuse`** (Manager, kein -5 fuers fehlende Lineup). `step_id = null` macht daraus eine Dauerregel. Wirkt auf Cap-Meldungen, Claims UND die Erinnerung. Jonas nennt die Ausnahme, ich setze sie - ein Discord-Slash-Command braeuchte einen echten Bot statt des Webhooks.
- **⚠️ Neuer Step-State `FAILED` (23.08. erstmals gesehen):** Stage 5 des ersten Boards wurde verpasst. `isActive` schloss zunaechst nur CLAIMED/CLAIMABLE aus - der Bot haette fuer den toten Step weiter gemeldet. Jetzt `DONE_STATES = [CLAIMED, CLAIMABLE, FAILED]`. Stage-Bonus zaehlt FAILED korrekt nicht als geschafft.
- **Board-Wechsel live bestaetigt (23.08.):** Neues Board gestartet, Stage-Nummern laufen korrekt wieder bei 1 los statt durchzuzaehlen - der `board_id`-Fix von gestern hat sofort getragen.
- **✅ Saison-Stand geseedet (24.08.):** Jonas' History liegt in `C:\craft-log\_squad_snapshots\Bot Data\` (runden.csv = 21 Runden je Manager, leaderboard-daten.json = Stand/Strafen/Meta, handpicked-leaderboard.md = Arbeitskopie). **Regelwerk gegen die History verifiziert: 21 Runden nachgerechnet, 0 Abweichungen** - Placement Points, Stage-Bonus (nur bei cleared, nur Top 3), Strafen, Ø inkl. 0-Runden und Beitrittsrunden (McBeast/Sorare|MA ab R2 = 20 Runden) stimmen exakt mit Punkten UND Durchschnitten des offiziellen Boards ueberein.
- **Neue Tabellen:** `squad_season_state` (Punkte, score_sum, rounds_played, joined_at_round, unexcused_missed je Manager - geseedet bis R21) und `squad_rounds` (Rundenergebnisse ab API-Tracking). Actions: `seed_season`, `season` (Ausgabe sortiert nach Regel 8: Punkte, dann Ø).
- **✅ Widerspruch Claim-Verfahren GEKLAERT (Squad-Ansage 24.08.):** Der **Bot claimt automatisch** - manuelle Posts entfallen, Spec 6.3 ist insoweit ueberholt (dort vermerkt). Bestaetigt wurden ausserdem: Claims nach **Bonus %** statt Seltenheit, bei Gleichstand die **Leaderboard-Platzierung**, Frist 19:00 bzw. **30 Min vor dem Anpfiff des Betroffenen** (Beispiel B der Ansage entspricht exakt der gebauten Logik: maßgeblich ist der Anpfiff des Tauschpflichtigen, nicht der des Spielers). Cap-Strafe ab 24.08. **-5**.
- **✅ Tie-Break korrigiert (24.08.):** `lbPos` nutzt jetzt den offiziellen Stand aus `squad_season_state` (Punkte, dann Ø) statt des Ø aus den gespeicherten Steps. Vorher haette der Bot bei Bonus-Gleichstand den Falschen benannt (z. B. Namiunk_022: offiziell Platz 10, nach Ø waere er 9. gewesen).
- **OFFEN (Rest):** SQUAD_LEADERBOARD.md 6.3/6.4c verlangt einen **manuellen** Post des Managers; ohne gueltigen Claim zahlt **jeder** ab Position 5 eine eigene Strafe (belegt in den Altfaellen R17: MaisonPanda -2 als 5., Sorare_Jens -2 als 6.). Jonas' muendliche Entscheidung vom 22.08. lautete dagegen: **der Bot-Post GILT als Claim**. Aktuell ist Letzteres gebaut (Auto-Claim, keine Strafverbuchung). Muss geklaert werden - falls die Spec gilt, braeuchte der Bot **Lesezugriff auf #Lineup** (Webhook kann nur senden -> echter Discord-Bot noetig).
- **Neue Action `overview` (24.08.):** Cap-Lage der laufenden Runde auf Knopfdruck - wer tauschen muss (inkl. Claimer, Bonuswerte und Frist), wer keinen gueltigen Claim hat, wer am Limit steht, welche Ausnahmen gelten. Nutzt dieselbe Kettenlogik wie die Live-Meldungen. `{post:true}` schickt sie in den Lineups-Channel. Erstmals genutzt am 24.08.
- **Vorgemerkt (nicht in Arbeit): Captain-Seite auf sorion.pro** fuer die Sonderregeln - Details und Begruendung in [IDEAS.md](IDEAS.md) IDEA-004. Sie ist zugleich der Bruecken-Baustein zur Mandantenfaehigkeit (fremde Squads koennen sich Regeln nicht von Claude setzen lassen).
- **✅ Lesender Zugang fuer den Cowork-Chat (24.08.):** `GET .../squad-poll?key=<SQUAD_READ_TOKEN>&action=report` liefert die komplette Rundenauswertung als JSON - Scores je Manager, Platzierung, Placement Points, Stage-Bonus, Squad Score (Top 3), cleared/failed, Cap-Verstoesse (Ausnahmen beruecksichtigt) und den Saison-Stand. **Ersetzt die taeglichen Screenshots.** Eigener Token `SQUAD_READ_TOKEN` (Klartext in `~\.claude\secrets\squad_read_token.txt`), **rein lesend**: GET erlaubt nur `report`, `season`, `leaderboard` - kein Schreiben, kein Discord-Post. Ohne Key 403.
- **Achtung bei der Nutzung:** Waehrend `state=LIVE` aendern sich die Scores noch. Fuer die Auswertung erst abrufen, wenn die Runde durch ist (state CLAIMED/CLAIMABLE/FAILED).
- **Kanal-Aufteilung (Vorgabe Jonas 25.08.):** `#📈-lineups` enthaelt **nur handlungsfordernde Einzeiler** ("@X - you have to swap out Y" / "...line up a different player") mit Ping. **Alles andere geht in den Alert-Channel**: die Detail-Karte zum Claim (Bonuswerte, Begruendung, wer noch drin ist), Aufstellungs-Meldungen, Cap-erreicht, Fristerinnerung, Entwarnungen, Fix-Meldungen und die Uebersicht. Umsetzung: je Claim zwei `notifyOnce`-Aufrufe (`claim:...` = Einzeiler nach LINEUPS_WEBHOOK, `detail:claim:...` = Embed nach WEBHOOK).
- **Entwarnung repariert (25.08.):** Der Block suchte noch nach `viol:`-Schluesseln, die es seit dem Umbau nicht mehr gibt - er lief ins Leere. Jetzt liest er die `claim:`-Meldungen, zieht das Ziel aus dem Schluessel und postet einmalig, sobald dieses Ziel den Spieler nicht mehr aufgestellt hat. **Namen in GROSSBUCHSTABEN fett, ohne @** (Bestaetigung, kein Ping). Text unterscheidet jetzt korrekt zwischen "back within the cap" und "still over the cap - one more copy has to go" (vorher stand faelschlich "back within the cap (5/4)").
- **Erinnerung hat zwei Varianten (26.08.):** Bei Handlungsbedarf wie bisher `@everyone` mit Konfliktliste und Pings an Nachzuegler. **Ist alles in Ordnung**, kommt jetzt eine ruhige Meldung **ohne Ping**: "All good - no changes needed" plus der Hinweis, dass bis zur Frist noch umgestellt und **geclaimt** werden darf, dazu die Liste der Spieler am Limit. So weiss der Squad, dass geprueft wurde, statt zu raten, ob der Bot stumm ist - ohne Ping ohne Anlass. Beide Varianten bekommen ein Meme.
- **Erinnerung pingt jetzt auch die Nachzuegler (25.08.):** Abschnitt "No line-up yet - please submit" mit echten @-Pings fuer jeden Manager ohne Aufstellung. Sie feuert ausserdem **auch dann**, wenn es gar keinen Cap-Konflikt gibt, aber noch Aufstellungen fehlen (vorher nur bei Konflikt oder Spieler am Limit). Anlass: Sorare | MA hat am 25.08. erst kurz vor Schluss gestellt.
- **Meme-Pool fuer die Erinnerung (25.08.):** Tabelle `squad_memes` + Action `memes` (`{op:'add'|'list'|'remove'|'toggle', urls?, id?, active?}`). Der Bot haengt an jede Claim-Erinnerung **ein zufaellig gewaehltes aktives Meme** an. Aktuell 10 Stueck (Klipy-Links von Jonas). **Zwei getrennte Sammlungen** (Spalte `kind`, Vorgabe Jonas 26.08.): `reminder` (12 Memes, Handlungsbedarf) und `allclear` (10 Memes, Entwarnung) - sie duerfen sich nicht mischen. **Keine direkte Wiederholung:** das zuletzt gezogene Meme faellt aus der Auswahl (Spalte `last_used_at`), ausser es ist das einzige. Rein kosmetisch - ist der Pool leer, bleibt die Erinnerung unveraendert. **Achtung:** Die Anbindung an die Erinnerung fehlte zunaechst - eine Ersetzung hatte still nicht gegriffen, die Memes lagen in der DB, wurden aber nie gezogen (gefixt 25.08.). **Hinweis:** Klipy-Links betten sich in Discord nicht zuverlaessig als Vorschau ein; Tenor/Giphy oder direkte `.gif`-Adressen rendern besser. Falls die GIFs nur als blauer Link erscheinen, dort tauschen.
- **Neue Action `fix_note`:** postet eine kurze Fix-Meldung (was behoben, was war falsch, wie rechnet es jetzt) in den Alert-Channel. Dedup ueber `fix:<id>`.
- **✅ Saison-Stand aktualisiert auf R23 (26.08.):** Der Tie-Break rechnete noch mit dem Stand nach R21 - seither gespielte Runden fehlten, weil die Fortschreibung nie gebaut wurde. Neue Werte stammen aus der Leaderboard-Engine in `C:\craft-log\squad-bot\leaderboard\` (Gegenprobe: **alle 23 Runden reproduziert**). Auswirkung war real: Sorare | MA #2→#4, Sorare_Jens #3→#2, McBeast #8→#6, FFGAJ #5→#7.
- **⚠️ WARNUNG zur Leaderboard-Engine:** Ihr `README_1.md` sagt, `index.ts` gehoere nach `supabase/functions/squad-poll/`. **Das wuerde den laufenden Bot loeschen** - die neue Datei hat 290 Zeilen und enthaelt NICHTS von Claims, Cap-Kette, Discord-Meldungen, Fristen oder Poller (27 entsprechende Stellen in der laufenden 1204-Zeilen-Function, 0 in der neuen). Empfehlung: als **eigene Function** deployen (z. B. `squad-board`), `squad-poll` bleibt der Claim-/Cap-Bot. Beide koennen dieselbe DB nutzen.
- **Zweites Datenmodell:** Die Engine bringt eigene Tabellen mit (`managers`, `rounds`, `round_results`, `penalties`, `lineup_entries`, `cap_instructions`, `cap_overrides`) - inhaltlich parallel zu den bestehenden `squad_*`-Tabellen. Vor dem Einspielen klaeren, welches Modell fuehrend ist, sonst laufen zwei Wahrheiten nebeneinander.
- **Neu in der Engine, noch nicht im Bot:** Blockregel des neuen Sets ab 08.09. (14-Tage-Bloecke, Mindestbeteiligung 60 %, Strikes) und `first_poll`-Kennzeichnung fuer unzuverlaessige Zeitstempel (in R23 hatten drei Manager denselben first_seen = erster Poll des Tages).
- **Neue Actions in `squad-poll`:** `cap_report` (Cap-Lage je Spieler mit Reihenfolge, Skin, Bonus, Captain) und **`bonus_report`** (exakte Bonus-Aufschlüsselung je Karte über `currentUser.step(id)` + `powerBreakdown` — eigene schlanke Query, weil die Board-Query mit powerBreakdown Sorares Komplexitätslimit von 30.000 reißt; `top: 20`→`10` gesenkt — **10 ist Sorares harte Obergrenze fuer Squad-Mitglieder** (`Squad.maxMembersCount`), also keine Einschraenkung, sondern der exakte Vollausbau).
- **✅ Saison-Stand dauerhaft geloest (27.08., BUG-030):** Der Punktestand wird **nicht mehr gespeichert**, sondern bei **jedem Abruf** aus den Rohdaten gerechnet (`computeStandings()` in `squad-poll`). Quellen: `squad_history_rounds`/`squad_history_results` (R1-R23, unveraenderlich geseedet), `squad_step_scores` verknuepft ueber `squad_step_rounds` (Rundennummer wird beim Rundenende **automatisch** vergeben, einmalig je Step) und `squad_penalties`. **Alle drei Verbraucher lesen dieselbe Berechnung:** `season`, `report.standings` und der Tie-Break im Poller - Abweichungen wie bei BUG-022/023/024 sind damit strukturell ausgeschlossen. `squad_season_state` und `seed_season` sind abgeloest (Tabelle bleibt als Archiv, Action gibt 410).
- **Verifiziert (27.08.):** Berechnung ohne laufende Runden reproduziert R23 exakt (Paris 152 P / Ø 353,25). Nach Zuordnung von R24: Paris 164 P - erwarteter Wert. Poll-Lauf danach vergab **keine** neuen Nummern (idempotent). Neue Actions: `steps` (Diagnose Step->Runde), `seed_history`, `map_round`, `penalty`.
- **Gegenprobe gegen das offizielle Board (27.08., Stand nach R24):** Jonas hat die offizielle Tabelle geliefert - **alle 10 Manager deckungsgleich** in Punkten und Ø, dazu **Stage Clears 6/5/5/3/1** und **Squad Ø 1168,63** exakt. Auch die Auf-/Absteiger-Spalte stimmt (FFGAJ ▲1, MaisonPanda ▲1, McBeast ▼2, Namiunk_022 ▲1, Enexxx ▼1). Damit ist die zustandslose Berechnung gegen 24 Runden verifiziert, nicht nur gegen die geseedete Historie.
- **Neu in `season`:** `squadAvg` (Ø des Squad Scores ueber alle gewerteten Runden), `lastRound` und je Manager `move` (Rangaenderung gegenueber dem Stand vor der letzten Runde; > 0 = aufgestiegen). `move` entsteht aus einem zweiten, identisch gerechneten Durchlauf ohne die letzte Runde - keine gespeicherte Vorrunden-Tabelle.
- **Was das am Rundenende bedeutet:** nichts zu tun. Sobald ein Step auf CLAIMED/CLAIMABLE/FAILED springt, bekommt er seine Nummer und faellt in die Wertung. Kein Nachpflegen, kein Seed, kein Screenshot.
- **✅ Phantom-Entwarnungen behoben (27.08., BUG-031):** Die "you don't have to swap X any more"-Meldung leitete den Empfaenger aus dem Dedup-Schluessel ab. Bei **abgelehnten** Claims endet der aber ebenfalls auf den Ziel-Manager, obwohl dort der **Claimer** angeschrieben wird - also bekamen Unbeteiligte eine Entwarnung. Jetzt entscheidet die gespeicherte Nutzlast (`target` vorhanden = gueltiger Claim). Wer selbst getauscht hat, bekommt nur die gruene Meldung.
- **Kanal-Aenderung (27.08.):** **Beide** Fristmeldungen gehen jetzt in den **Lineup-Kanal** - die Entwarnung ("All good - no changes needed", ohne Ping) *und* die Variante mit Handlungsbedarf (@everyone + Konfliktliste + Meme). Begruendung Jonas: "im alert hat sie keiner wahrgenommen". Der Alert-Kanal behaelt die Detailkarten, Tausch-Bestaetigungen und Uebersichten.
- **Testauslauf (27.08.):** `poll` mit `{"test_reminder": true}` schickt die Fristmeldung sofort - **derselbe Code, dieselben Live-Daten**, nur ausserhalb des Zeitfensters und mit eigenem Dedup-Schluessel (`claimdeadline-test:<step>:<timestamp>`). Der echte Abendlauf bleibt unberuehrt, der Test ist beliebig oft wiederholbar. Damit laesst sich pruefen, was abends tatsaechlich rausgeht, statt eine Kopie von Hand zu posten.
- **✅ Live-Punktestand (27.08.):** Neue Action `live` (auch lesend ueber den Read-Token). Sie liest die Scores, die der Poller ohnehin alle 10 min in `squad_step_scores` mitschreibt, und liefert: Punktestand je Manager mit Live-Platzierung und vorlaeufigen Platzierungspunkten, Squad Score (Top 3), Abstand zum Ziel, Anzahl der Manager ohne Punkte (= noch nicht gespielt) sowie eine **Projektion der Saisontabelle** ("waere jetzt Schluss"). Die Projektion nutzt `computeStandings(extra)` - die laufende Runde wird nur versuchsweise mitgerechnet und **nirgends gespeichert**.
- **Einschraenkung der Projektion:** Solange Manager bei 0 stehen, ist die Reihenfolge unter ihnen willkuerlich (gleicher Score), und die Platzierungspunkte darunter sind entsprechend vorlaeufig. Aussagekraeftig wird die Projektion erst, wenn alle Spiele laufen bzw. gelaufen sind.
- **✅ Liveticker (27.08., IDEA-005):** Eigener Discord-Kanal, meldet **Ueberholvorgaenge im Tagesergebnis** der laufenden Stage (nicht das Saison-Leaderboard). Laeuft im bestehenden Poll mit - kein zusaetzlicher Sorare-Aufruf, keine zusaetzliche Schreiblast. Schwelle: ab 5 Managern mit Punkten. Sortierung deterministisch (Punkte, dann Slug), sonst melden Punktgleichstaende Phantom-Wechsel. Webhook als Secret, siehe **SEC-005** (Rotation empfohlen).
- **✅ Erster vollstaendiger Durchlauf (27.08., R25):** Ziel 1140 sicher erreicht, 🎯-Meldung mit Meme um 23:10 Berlin, Runde danach **automatisch** als R25 gewertet. Saisonstand jetzt 25 Runden: ParisBoemboem 176 P (Ø 360.24) vor Sorare_Jens 150 und andreihaha 148; MaisonPanda ▲1 auf 6, FFGAJ ▼1 auf 7. Squad Ø 1174.48, Stage Clears 6/5/5/4/1. **Kein manueller Eingriff noetig.**
- **⚠️ Cowork-URLs haben ein Pfad-Suffix (27.08., BUG-032):** `.../squad-poll/v2?key=…&action=report`. Der Abrufweg des Cowork-Bots hatte die Antwort **14 Stunden** zwischengespeichert und Query-Parameter dabei ignoriert. Ein anderer PFAD ist fuer den Cache eine neue Ressource - dieselbe Function, kein zweiter Deploy. Faellt es erneut auf: Suffix hochzaehlen. Fertige URLs in `_squad_snapshots\Bot Data\cowork-urls.txt`. Neu: `report` liefert `generatedAt`, damit veraltete Antworten sofort auffallen.
- **⚠️ INC-007 (29.08.):** Der Bot war ~12 h stumm - `appDone` wurde oberhalb seiner Definition benutzt, jeder Poll mit offener Runde brach mit HTTP 500 ab. Behoben; zusaetzlich liegt der **komplette Ticker-Block jetzt in try/catch**, damit ein Fehler im Beiwerk nie wieder die Cap-/Claim-Logik mitreisst. **Merke:** Deploys ausserhalb der Spielzeit testen den Pfad "offene Runde" nicht.
- **✅ Sorare-Aussetzer abgefangen (31.08., BUG-035):** Sorare lieferte jr3hrs Aufstellung von 11:30 bis 15:40 nicht mehr aus. Der Bot deutete das als fuenf Auswechslungen und meldete zwei Tausche, die nie stattfanden. Jetzt gilt: Fehlt ein Manager **komplett** im Board, bleiben seine Zeilen unangetastet und es wird nichts gemeldet. Der Bot selbst lief die ganze Zeit fehlerfrei durch.
- **✅ Startelf-Warnung VOR Anpfiff (04.09., IDEA-006):** `Game.homeFormation/awayFormation { startingLineupAvailable startingLineup bench }` liefert die veroeffentlichte Elf, sobald der Anbieter sie hat (~1 h vor Anpfiff). Der Poller pingt im Lineup-Kanal, wenn ein Spieler des Squads auf der Bank oder nicht im Kader steht - **nur Manager, deren Aufstellung noch nicht gesperrt ist** (Sorare sperrt die ganze Aufstellung mit der ersten angepfiffenen Partie, Karte `locked`). Kann niemand mehr tauschen, gibt es keine Meldung. Einmal je Spieler und Runde (`s11:<step>:<player>`). Gegenprobe 04.09.: Dembele (jr3hr) Bank, aber jr3hrs Sulc spielte bereits -> korrekt keine Meldung. Action `availability` (auch lesend) zeigt starter/bench/not_in_squad/pending + `canSwap`. **Fundweg fuer kuenftige Feldfragen:** Introspection ist abgeschaltet, aber das komplette Schema liegt unter `https://api.sorare.com/graphql/schema` (39.180 Zeilen) - ZUERST dort suchen statt Feldnamen zu raten. Ebenfalls dort: `Player.playingStatus` (genereller Status, nicht fixture-bezogen), `PlayerGameStats.footballPlayingStatusOdds`, `projectedScore(so5LeaderboardSlug)` (die "35 Punkte" der App).
- **✅ 0-Runden im Durchschnitt (05.09., BUG-037):** Wer in einer live erfassten Runde nicht aufgestellt hat, zaehlt jetzt mit 0 Punkten (Regel 8). Strafe -5 dafuer bleibt Captain-Entscheidung ueber `penalty`; fuer R29 (Sorare | MA) eingetragen. Neue lesende Action `rounds` (Einzelscores je Runde, `?round=N`), `steps` lesend freigegeben. Cowork-Bot nutzt inzwischen Pfad-Suffix /v4 - jedes Suffix ist erlaubt.
- **Befund 05.09. "Der Bot stand" - war Sorares API:** Cron und Function liefen luckenlos (pg_cron `succeeded`, HTTP 200 `ok:true` um 07:00, 07:10, 07:20, 07:30 UTC). Die Antworten enthielten aber **nur das alte Board** (R27-R30); das neue Board (Ziel 700) tauchte in `currentUser.boards(mode: SQUAD, ...)` erst um **07:40 UTC = 09:40 Berlin** auf - mit da schon 3 Aufstellungen. Die App zeigt ein neues Wochen-Board also frueher als die API. **Gemessene Wechselzeiten** (erstes Sehen des neuen Boards durch den 10-min-Cron, Berlin): 24.08. **09:10**, 29.08. **10:20**, 05.09. **09:40** - unregelmaessig, immer nach 09:00. `endDate` ist an allen Boards null, ein Cutover-Zeitpunkt ist nicht ablesbar. `nextMatchdayAt` (= 09:00 Berlin) gilt nur fuer Stages INNERHALB eines Boards; die sind als LOCKED-Steps schon vorher sichtbar und werden puenktlich erfasst. Betroffen ist ausschliesslich der Board-Wechsel nach einer verlorenen Stage. Folge: In diesem Fenster ist `first_seen` fuer alle bis dahin gesetzten Aufstellungen identisch - die Reihenfolge fuer den Cap-Streit ist dann nicht bestimmbar, es entscheidet faktisch der Bonus. Naechste Beobachtung 12.09. Beleg abrufbar ueber die neue Action **`cron_runs`** (pg_cron-Laeufe + pg_net-Antworten inkl. Body, ~6 h Vorhalt; RPCs `squad_cron_runs`, `squad_http_responses`, `squad_cron_jobs`).
- **pg_net-Timeout 5 s -> 30 s (05.09.):** Die Function braucht 4-7 s; am 05.09. 07:40 UTC lief der Cron-Aufruf in den 5-s-Timeout (Function lief trotzdem zu Ende, darauf ist aber kein Verlass). Beide Jobs per `cron.alter_job` auf `timeout_milliseconds := 30000`, verifiziert.
- **✅ Slug-Aliase (05.09., BUG-039):** Jonas hat sich bei Sorare umbenannt (JR3HR -> R3HR), Sorare vergab einen neuen Slug, der Bot sah einen elften Manager und zaehlte seine Spieler doppelt fuer den Cap. Jetzt `squad_slug_aliases` + Kanonisierung an der Eingangstuer. **Kanon ist auf Wunsch von Jonas `r3hr`** (Migration 20260905123000 zog alle Tabellen inkl. Notification-Schluessel um); `jr3hr` in aelteren Eintraegen = derselbe Manager. **Ablauf bei jeder Umbenennung:** Alias eintragen, `purge_manager all_steps`, Poll.
- **✅ Neues Set geprueft (08.09.):** Alle 14 Actions laufen fehlerfrei am neuen Board (…c60874bcba98). Unveraendert: Board-Struktur (5 Stages, Ziele 700/980/1060/1140/1280), Cap 4, Kapitaenszuschlag +0.5 (an drei Karten nachgerechnet), Fristenlogik. Die Board-Abfrage ist **unabhaengig vom `rarity`-Parameter** - jeder Wert liefert dasselbe eine Board, das alte `rarity: limited` schadet also nicht.
- **⚠️ Bonus-Spanne kollabiert (neues Set):** Gespielt wird jetzt mit **common**-Karten (vorher limited). Boni liegen bei **1-5 %** statt 5-70 %, Ausreisser nur ueber Skins (HOLO 23 %, Full Art 34 %). Laut `bonus_report` kommt praktisch der gesamte Bonus aus `collectionBasisPoints`. (Nicht wegen XP - Commons haben nie XP, Anmerkung Jonas.) **Folge:** Bonus-Gleichstaende sind der Normalfall - bei 7 von 10 Aufstellungen hatten bereits 4 von 7 mehrfach gesetzten Spielern identische Boni. Damit entscheidet fast jeden Cap-Streit die **Leaderboard-Position** (Regel 6.2), nicht mehr die Kartenqualitaet.
- **❓ Offen, dringend:** Laeuft der Saisonstand ueber das neue Set weiter (aktuell 32 Runden, ParisBoemboem 238 P) oder wird geschnitten? Wegen der vielen Gleichstaende entscheidet der Tie-Break jetzt fast jeden Cap-Fall - mit Punkten aus dem alten Set waere das falsch. Ausserdem ist `_squad_snapshots\Rules New Set.txt` weiterhin **leer** (0 Byte): Aendern sich Cap-Hoehe, Strafen oder Blockregel mit dem neuen Set, arbeitet der Bot weiter nach dem alten Regelwerk.
### Auftrag Cowork-Bot vom 08.09.2026 — abgearbeitet (Squad-Bot)

- **P0.1 Sets als eigenes Konzept.** Tabelle `squad_sets` (id, name, board_id, started_on, ended_on, set_start_monday); `set_id` + `set_round_no` in `squad_history_rounds`/`squad_step_rounds`, `set_id` in `squad_penalties`. `round_no` bleibt **global** fortlaufend (Strafen, Dedup-Schluessel, Historie haengen daran), `set_round_no` zaehlt je Set ab 1. Set 1 = R1-R32 (21.07.-07.09.), Set 2 "Hyperglitch" ab R33 (08.09.). `computeStandings()` filtert nach Set; `assignRound()` schreibt Set und Set-Rundennummer mit. **Ein Boardwechsel legt KEIN Set an** - in Set 1 wechselte die board_id dreimal mitten im Set; Sets nur ueber `set_admin` (op open/close).
- **P0.2 Lese-Freigabe.** Die 403er kamen NICHT vom Token: `standings` und `blocks` existierten als Actions gar nicht, `rounds` war seit 05.09. frei. Neu gebaut und freigegeben: `report, standings, season, blocks, rounds, sets, leaderboard, live, availability, steps, strikes, cap_instructions`.
- **P0.3 Zwei Cap-Strafen R32 nachgetragen** (namiunk_022 -5 "Cap: Joan García", sorare-ma -5 "Cap: Lamine Yamal", beide set_id 1). Set-1-Endstand jetzt deckungsgleich mit dem veroeffentlichten Stand: ParisBoemboem 238 (Ø 370,86), Namiunk 145, Sorare | MA 156, 32 Runden. **Einzige Abweichung: Squad-Ø 1201,96 statt 1201,95** (0,01 Rundung).
- **P1.4 Blockanker aus der Datenbank**, nicht aus der Umgebung: `blocks` liest `squad_sets.set_start_monday` (Set 2 = 2026-09-07, Set 1 = 2026-07-20). Damit stimmt der Anker auch fuer Altsets.
- **P1.5 Strikes persistent.** Tabelle `squad_strikes` (set_id, manager_slug, block_index, kind, reason, expires_after_clean_block); `carry` als Aufrufparameter entfaellt. Eingetragen: enexxx, Set 2, block_index 0, kind `probation`, Uebertrag aus Set 1. Pflege ueber `action=strikes` (op add/list/remove) - **Buchung nur durch den Captain**, `blocks` liefert lediglich `proposedStrikes`.
- **P1.6 Cap-Zaehler je Set.** Neue Spalte `squad_penalties.kind` ('cap' | 'missed_lineup' | 'other'); `standings[].capViolations` zaehlt nur Strafen mit `kind='cap'` **des laufenden Sets**. Set 2 startet fuer alle bei 0 (Captain-Entscheidung 08.09.).
- **P1.7 Blockregel vollstaendig.** `blocks` weist je Manager alle drei Bedingungen **einzeln** aus (`conditions.blockPointsBelowLine`, `.seasonPointsBelowLine`, `.stageCapableUnderHalf` mit Wert, Linie und `failed`), dazu `strikeEarned` als Und-Verknuepfung. Seit 16.09. traegt jede Bedingung zusaetzlich `gap` (Abstand zur Vorgabe, positiv = Puffer, negativ = fehlt), die dritte ausserdem `needed` (kleinste ganze Rundenzahl, die die halbe Blocklaenge erfuellt: 7 Runden -> 4). Grund: Ohne die Differenz sieht ein Manager nur bestanden/nicht bestanden und kann nicht einschaetzen, wie weit er von einem Strike entfernt ist. **Ebenfalls seit 16.09. (Entscheidung Captain):** Im ERSTEN Block eines Sets ist der Saisonwert **Blockpunkte + Endstand des Vorsets** (`conditions.seasonPointsBelowLine.source = block_plus_previous_set`, dazu `previousSetPoints`; Blockfelder `seasonSource`/`seasonSourceSetId`). Vorher war der Saisonwert im ersten Block mit dem Blockwert identisch, die zweite Bedingung also eine Kopie der ersten. **Ab Block 2 faellt das Vorset raus**, dann zaehlt allein der laufende Saisonstand des Sets. Manager ohne Eintrag im Vorset (Neuzugang) haben `value: null` und reissen die Bedingung nicht. Block 1 von Hyperglitch nach 7 Runden: Ø **206,3**, Linie **165,04**; nur enexxx liegt darunter (143), McBeast (187) und Sorare | MA (182) sind damit KEINE Strike-Kandidaten mehr. Stage-faehig = eigener Score >= `round.target / 3`. Gegenprobe Set 1: Saison-Ø **167,3**, Linie **133,8** - exakt die Werte aus der Strike-Begruendung fuer enexxx.
- **P2.8 overCap nach Bonus statt Zeitstempel.** `managers` absteigend nach Bonus sortiert (bei Gleichstand Leaderboard-Platz), `bonusPct` ist eine **Zahl** (5 statt "5%"), zusaetzlich `bonusLabel`, `captain`, `leaderboardRank` und `suggestedPenalty { manager, reason, explain }` mit `lowest_rarity` bzw. `rarity_tie_higher_rank`. **Wichtig:** Der Punktestand wird jetzt VOR `overCap` berechnet - sonst stand der Tie-Break auf 999.
- **P2.9 `squad_cap_instructions` wird befuellt.** Beim Senden einer Tauschanweisung entsteht eine Zeile (round_number = Set-Runde, round_no global, set_id, step_id, player_name, told_manager, sent_at, deadline_at); `resolved` wird gesetzt, sobald der Spieler tatsaechlich getauscht wurde. Nur fuer **neue** Anweisungen - bereits gesendete lassen sich nicht rueckwirkend belegen.

**Antwort-Vertrag (ab 08.09.):** `schemaVersion` und `generatedAt` stecken in **jeder** Antwort (zentral im `json()`-Helfer). **schemaVersion 2** = standings/report sind set-bezogen, neues Feld `set`, `bonusPct` numerisch, `overCap.managers` nach Bonus sortiert. Version 1 = implizit alles davor. Stabil laut Vertrag: `generatedAt`, `round.final`, `openRound`, `set`, `standings[]`. `season` bleibt als Alias von `standings` bestehen. Jeder Pfad unterhalb des Function-Namens routet weiterhin auf dieselbe Function (`/v9`, `/v10`, ...).

**14.09. — Abgleich mit der Leaderboard-Spezifikation (Stand 13.09.):** Testfall aus Abschnitt 10 vollstaendig reproduziert; einzige Abweichung war die Rundung des Schnitts (BUG-046, behoben). Board nach R5 nach Abschnitt 6 gerendert und mit `standings` abgeglichen: identisch.
- **Offene Abweichungen Bot vs. Spezifikation (nicht umgesetzt, Entscheidung Jonas):**
  (a) `overCap[].suggestedPenalty` nennt nur **einen** Zahler; laut 3.4 zahlt bei mehr als 5 Kopien **jeder** Ueberzaehlige einzeln.
  (b) `action=strikes` legt Strikes standardmaessig mit `expires_after_clean_block = true` an; laut Abschnitt 5 verfallen **nur** Bewaehrungsstrikes, Strikes innerhalb eines Sets nicht.
  (c) `blocks` kennt die Sonderfaelle aus Abschnitt 5 nicht: Block unter 6 Runden nicht werten und in den naechsten wachsen lassen; Schlussblock unter 6 Runden gar nicht werten; unter 60 % Teilnahme fuer den Manager nicht werten. **Relevant fuer den 21.09.:** Block 1 hat aktuell 5 Runden.
  (d) Spezifikation 2 nennt `overCap[].managers` noch "nach firstSeen sortiert" - seit schemaVersion 2 nach Bonus sortiert mit `suggestedPenalty`.

**18.09. — Board-Fallback bei leerer Board-Liste (BUG-048):** Sorare lieferte `boards(mode: SQUAD)` ab ca. 09:50 UTC leer, das Board mit offener Stage 5 war per `board(id)` aber abrufbar - Bot lief (200 OK), sah aber nichts. Jetzt: bei leerer Liste holt der Poll das zuletzt bekannte Board mit offener Stage per ID; Poll-Antwort `boardFallback` zeigt es an. **24.11. — Supabase-CLI neu (BUG-062 Nebenbefund):** Deploys und SQL gegen Produktion laufen im Agent-Modus nur noch mit `--yes` (nur nach Freigabe durch Jonas), lesendes SQL mit `--read-only`. `[inbucket]` in `supabase/config.toml` wurde zu `[local_smtp]`. **Offen:** Dedup-Zeile `target-missed:BoardStep:7e4305ad...` loeschen (Freigabe Jonas fehlt).

**05.11. — Boardwechsel nach gescheiterter Stage 5: setBoard hing stundenlang hinterher.** Stage 5 (Set 3, Board `58437f5b`) scheiterte am 04.11. (Meldung 23:00 Berlin). Am 05.11. lieferte `currentUser.setBoard` bis **mindestens 11:20 Berlin** weiter dieses fertige Board (alle 5 Stages abgeschlossen), obwohl das neue Board `56e54026` laengst existierte und 7 Manager dort schon aufgestellt hatten. Der Bot lief fehlerfrei (200 OK), sah aber keine offene Stage und meldete nichts. Um 11:27 lieferte `setBoard` das neue Board, der naechste Poll holte alles nach (7 Aufstellungen, Cap James Hill). Die Board-Liste `boards(mode: SQUAD)` ist weiterhin leer. **Kein Bot-Fehler im Code** - es gibt keine andere bekannte Quelle fuer das neue Board. Moegliche Absicherung (angeboten, nicht gebaut): Waechter, der Jonas privat meldet, wenn an einem Spieltag (`nextMatchdayAt` des letzten Boards) ab ca. 09:30 keine offene Stage sichtbar ist.

**10.10. — Claim-Frist bleibt individuell + Vorwarnung (Entscheidung Captain):** Regel 6.3 bleibt wie geschrieben: Ein Claim gilt bis 30 Min vor dem ersten Anpfiff des **Betroffenen**, spaetestens 19:00. Eine Frist fuer alle wurde verworfen (am Wochenende laufen viele Spiele vor 19:00, z. B. alle deutschen), eine individuelle Untergrenze ebenfalls ("sorgt fuer Chaos"). **Keine Umlenkung:** Ist ein Claim gegen den Schwaechsten zu spaet, ist er ungueltig, der Claimende stellt um oder zahlt - der Bot lenkt nicht auf den Naechstschwaecheren um. Bekannte Luecke, bewusst hingenommen: Wer frueh spielt, ist nach seiner Frist auch mit der schwaechsten Kopie geschuetzt. Dagegen **neu: Vorwarnung** (`claimclose:<step>:<manager>`, #lineups, ohne Ping): 30 Min vor einer Frist **vor 19:00** meldet der Bot, gegen wen bald nicht mehr geclaimt werden kann und bei welchen Spielern auf 4/4 er die schwaechste Kopie haelt (gleiche Regel wie beim Claim, `weakestIn`). Erster Live-Lauf 10.10. 14:55: enexxx (Davies), andreihaha (Olise). **Noch offen:** Die Abend-Erinnerung ("30 minutes left to claim") faellt aus, sobald irgendeine Aufstellung gesperrt ist (`!anyLocked`), und ihre Frist springt, wenn spaet eine Aufstellung mit frueherem Anpfiff dazukommt (10.10.: keine Erinnerung). Text nennt ausserdem nur eine Uhrzeit. Umbau vorgeschlagen, nicht beauftragt.

**02.10. — S11-Warnungen (BUG-050, BUG-051):** Zwei Fehler in Folge. (1) `s11Snapshot` hing noch an der alten Board-Liste und war seit dem 19.09. **komplett stumm** - jetzt dieselbe Quellenfolge wie der Poll (Liste -> `setBoard`). (2) Eine Partie galt als auswertbar, sobald **eine** Mannschaft aufgestellt war; ein Spieler der anderen wurde dann als "nicht im Kader" gemeldet (Nanasi, in Wahrheit Startelf). Jetzt muessen **beide** Formationen veroeffentlicht sein, sonst `pending` und keine Warnung.

**19.09. Nachtrag:** Die Luecke trat beim naechsten Board sofort ein; das neue Board steht unter `currentUser.setBoard(mode: SQUAD, sport: FOOTBALL)`. Reihenfolge jetzt: Liste -> `setBoard` -> letztes Board per ID. **Offen (alt):** Ein komplett neues Board (naechster Zyklus) findet der ID-Fallback nicht - dafuer ist jetzt `setBoard` da. Beim naechsten Boardwechsel pruefen, ob die Liste wieder Boards liefert (`boardFallback` muss dann `null` sein). Diagnose-Idee noch nicht gebaut: Alarm, wenn der Poll mitten in einem laufenden Board `steps: []` liefert.

**25.09. — Sorare-Bug bei Stage 4 (R46):** Sorare meldete die Stage zeitweise als FAILED mit 866,23 und unvollstaendigen Scores, der Bot speicherte das um 22:20 UTC. Kurz danach korrigierte Sorare auf CLAIMED 1248,77 / 1140 (Captain meldete 1248). Migration `20260926090000_squad_r46_sorare_bug_correction.sql` hat die Korrektur vorgezogen; ein manueller Poll um 22:29 UTC schrieb dieselben Werte - der Bot heilt so etwas selbst, weil er alle Steps des aktuellen Boards bei jedem Poll schreibt. Kein Bot-Fehler.

**05.10. — Nachfolge auf einem Platz (Regelwerk 7.3):** Tabelle `squad_successions` (Migration 20261005210000): `from_slug` zaehlt bis `from_last_round`, `to_slug` ab `to_after_round + 1`. `computeStandings` filtert Ergebnisse/0-Runden ueber `activeIn(m, round)` und uebertraegt danach (nach den Strafen) die PUNKTE auf den Nachfolger, nicht Summe/Rundenzahl. `blocks`: Linien jetzt aus dem Punkte-Ø JE RUNDE ueber die besetzten Plaetze (ohne Vakanz identisch zum alten Wert, verifiziert Block 1/2), Linie je Manager ueber seine eigenen Runden (`conditions.*.line` ist jetzt pro Manager), Platzhalter je Block (Vorgaenger in alten Bloecken, `leftSquad`/`inheritedFrom`), keine Vorschlaege fuer Ausgeschiedene. Erster Fall: maisonpanda -> henrytemo, R54/R55. **Offen:** Discord-ID von HenryTemo fuer @-Mentions nachtragen.

**18.10. — Skill `squad-leaderboard`** (`C:\craft-log\.claude\skills\squad-leaderboard\`): `scripts/render.py` holt standings/report/blocks/rounds/cap_instructions/penalties, macht die Sorare-Gegenprobe und schreibt Leaderboard + Last-Stage-Post nach `_squad_snapshots\posts\posts_R<n>.txt`, dazu eine Pruefliste (fehlende Lineups, Cap-Verstoesse, Gleichstaende, zwei ❌, Blockende). Getestet an R65: identisch mit der Handrechnung. Python ueber den vollen Pfad aufrufen, der Windows-Alias `python` ist kaputt. Noch nicht drin: Weekly-Post. **21.10.:** Rendering liegt jetzt serverseitig in der rein lesenden Action `posts` (Read-Token genuegt, `&format=text` fuer Bots ohne JSON); `render.py` holt nur noch den Text. Grund: der Skill sollte an einen anderen Bot, der das Cron-Secret nicht bekommen darf (SEC-007). Server- und Lokal-Ausgabe an R67 zeichengleich verglichen. **21.10. (2):** Weekly ist drin: rein lesende Action `weekly` (`&week=JJJJ-MM-TT` optional, Standard = letzte abgeschlossene Woche Mo–So nach Spieltag) liefert Weekly Results + Strike Conditions des laufenden Blocks (Regelwerk 9/10.3/17.3), `render.py weekly`. Getestet an der Woche 12.–18.10. (R60–R65). `posts` meldet montags `MONTAG: Weekly faellig`. Captain: ab Set 3 wieder jeden Montag posten. **23.10.:** R69 drei Cap-Strafen gebucht (Namiunk_022 -5 Schick, -5 García; HenryTemo -5 García, sein 2. Cap im Set). Strafzeilen im Last-Stage-Post nennen jetzt den Spieler (aus dem Strafgrund). **Offen:** `report.overCap[].suggestedPenalty` nennt nur EINEN Manager, auch wenn ein Spieler 2 ueber dem Cap liegt (García 6x) - muss count-4 Manager vorschlagen. **31.10.:** Set 3 DIVINATION angelegt (Start 30.10., Block-Anker 30.10. nach Captain, Block 1 = 30.10.-12.11., Auswertung Fr 13.11.), Hyperglitch zum 29.10. geschlossen, Endstand nach R73: ParisBoemboem 250, Namiunk_022 248, McBeast 231. R74 = Set-Runde 1 (BUG-056). **Neu ab Set 3:** unentschuldigtes Fehlen -10. **Offen:** `planned_end_on` fuer Set 3 nicht gesetzt; Weekly 19.-25.10. wurde nicht gepostet.

**16.09. — Ticker-Schlussfassung nach Rundenende (BUG-047):** Der Ticker fror auf dem letzten Live-Wert ein (Stage 2: 991.55 statt Endstand 990.71), weil er nur bei aktiver Stage bearbeitet wurde und Sorare nach Abpfiff noch korrigiert. Datenbank war korrekt. Jetzt am Ende jedes Polls: abgeschlossene Stages (48-h-Fenster) werden aus den DB-Scores als **"· Final"** neu gerendert und **in place bearbeitet**, nur bei Inhaltsaenderung (`squad_ticker_messages.render_hash`, `final_at`). Nie Neupost, keine Ereignismeldungen. Verifiziert: gleiche `message_id`, zweiter Poll ohne Bearbeitung; Stage 1 und 2 des aktuellen Boards haben ihre Schlussfassung.

**14.09. — Letzte Stage eines Boards nachgeholt, Dauer-Fix (BUG-045):** Sorare ersetzt ein Board **sofort**, wenn alle fuenf Stages gewonnen sind (13.09. 21:10 UTC). Der Bot sah Stage 5 nie als CLAIMED. Folge: Report blieb auf Stage 4 stehen, Stage 5 ohne Rundennummer.
- **Nachtrag:** Stage 5 = **R37 / Set-Runde 5**, CLAIMED, 1346.28 / 1280. Gespeicherte Scores waren exakt richtig (Differenz 0.00 bei allen zehn), es fehlten nur Zustand und Runde. Set 2 danach: 5 Runden, MaisonPanda 47, FFGAJ 37, andreihaha 34.
- **Nachhol-Baustein im Poll** (direkt nach `canonizeBoards(cu)`): offene Steps aus `squad_step_scores`, die nicht mehr auf dem aktuellen Board stehen, werden per `currentUser.board(id)` nachgeschlagen und bei CLAIMED/CLAIMABLE/FAILED vollstaendig abgeschlossen (Zustand, Scores, Runde, Abschlussmeldung mit Dedup). try/catch. **Am echten Fall getestet** (Ruecksetzung -> Poll -> identischer Endstand, kein Doppelpost).
- **Neuer Sorare-Zustand beobachtet:** `PRE_MATCHDAY_LOCKED` (Stage 1 eines neuen Boards vor dem ersten Spieltag). Wird wie ein offener Step ohne Aufstellungen behandelt, also uebersprungen - kein Handlungsbedarf.
- **Korrektur:** Der Jubel fuer Stage 5 kam am 13.09. um 22:50 Berlin ueber die Frueherkennung. Meine Aussage "kein Jubel" und die Sperr-Migration 20260914001000 waren unnoetig; die Sperre war ein No-op.
- Migrationen: 20260914000500 (Nachtrag), 001000 (Sperre, wirkungslos), 002000 (Test-Ruecksetzung), 003000 (Endstand idempotent festgeschrieben).
- **Archiv-Unstimmigkeit gefunden, nicht angefasst:** BUG-043 ist in BUGS.md doppelt vergeben (Strike-Fuehrung 10.09. und Manager Search 12.09., andere Sitzung); BUG-044 gehoert zur Portfolio-Bilanz. Die Fehlerdatenbank fuehrt BUG-044 und die zweite BUG-043 nicht. Umnummerieren nur nach Entscheidung von Jonas.

**14.09. — Cache-Schutz und Token im Header:** Anlass: Cowork-Bot bekam auf `/v13` millisekundengenau dieselbe Antwort wie Stunden zuvor. Gegenprobe von hier: `/v13` lieferte frisch (`generatedAt` sekundenaktuell, `CF-Cache-Status: DYNAMIC`) - der Cache sitzt ausschliesslich auf seiner Seite (BUG-032). Unsere Antworten trugen aber gar keinen `Cache-Control`. Jetzt:
- **Jede Antwort** (zentral im `json()`-Helfer): `Cache-Control: no-store, no-cache, must-revalidate, max-age=0`, `Pragma: no-cache`, `Expires: 0`.
- **Lesetoken zusaetzlich per Header**: `X-Read-Token: <token>` oder `Authorization: Bearer <token>`. `?key=` bleibt gueltig. Verifiziert: beide Header -> 200, falscher/fehlender Token -> 403, ueberall mit `no-store`. Feste URL moeglich, z. B. `.../squad-poll/report?action=report`.
- **Offen, nicht von hier pruefbar:** Ob der Abrufweg des Cowork-Bots `no-store` respektiert und ob er ueberhaupt Header setzen kann. Er kann nach eigener Aussage bei Erfolg nicht einmal den HTTP-Status lesen - das spricht fuer ein reines URL-Abrufwerkzeug, das weder Header sendet noch Cache-Header beachtet. **Test auf seiner Seite:** dieselbe feste URL im Abstand von einigen Minuten zweimal abrufen und `generatedAt` vergleichen. Aendert es sich, entfaellt das Hochzaehlen; sonst bleibt nur das Pfad-Suffix.
- Der Lesetoken stand dabei im Klartext im Chat -> **SEC-006** (niedrig, rein lesend; Rotation erst sinnvoll, wenn der Cowork-Bot den Header-Weg nutzt).

**11.09. — geplantes Setende (`planned_end_on`), NICHT `ended_on`:** Hinweis des Cowork-Bots, dass Set 2 am 29.10. endet und die Ankerlogik den letzten Block sonst bis zum 01.11. durchrechnet. Sein Vorschlag `sets.ended_on = 2026-10-29` waere aber schaedlich gewesen: An `ended_on` haengt, welches Set **aktiv** ist. Heute gesetzt haette es (1) `activeSet` auf NULL gezogen, wodurch `report`/`standings` wieder ueber **alle** Sets aggregiert haetten - der Fehler aus P0.1; (2) `assignRound` haette neue Runden mit `set_id = NULL` geschrieben; (3) `proposedStrikes` waere leer geblieben, die Blockauswertung am 21.09. haette nichts vorgeschlagen.
- Neue Spalte **`squad_sets.planned_end_on`** (Set 2 = 2026-10-29, Set 1 = 2026-09-07). Sie begrenzt den letzten Block, schliesst das Set aber nicht.
- Blockende ist jetzt `min(Raster-Ende, planned_end_on)`. Damit endet Block 3 am **29.10.** statt am 01.11., und `complete` kippt puenktlich statt drei Tage zu spaet.
- Neu je Block: `truncated` und `plannedDays`. **Offen fuer den Captain:** Block 3 hat nur 11 statt 14 Tage - ob ein verkuerzter Schlussblock als voller Block fuer Strikes und Bewaehrungsverfall zaehlt, ist eine Regelfrage, keine Rechenfrage.
- Antwort traegt `plannedEndOn` (oben und in `set`). Verifiziert: aktives Set weiterhin Hyperglitch, `closed: false`, Strike-Vorschlaege weiter moeglich.

**Korrektur 10.09. — Strike-Konto (kritischer Befund Cowork-Bot):** `blocks` hatte gar keine Strike-Fuehrung; `unmatchedStoredStrikes: 1` war ein halbgarer Diagnosezaehler von mir. enexxx' Bewaehrung lag zwar in der DB, wurde aber keinem Block zugerechnet - ein Strike in Block 0 waere als **erster** statt als **zweiter** gezaehlt worden, die Bewaehrung waere wirkungslos gewesen. Neu:
- `strikeAccounts[]` je Manager: `activeStrikes`, `nextStrikeNumber`, und je Strike `wouldExpireAfterBlock`.
- Je Block und Manager: `strikesBefore`, `nextStrikeNumber`, `strikesAfter`.
- `orphanStrikes` (+ `orphanStrikeIds`) statt des alten Zaehlers: muss **0** sein, sonst zeigt ein gespeicherter Strike auf einen Block ausserhalb der Rechnung.
- `blocks[].roundNumbers` zaehlt jetzt **je Set ab 1**; die globale Nummer steht daneben als `globalRoundNumbers`. Dazu `blocks[].complete`.
- **Semantik `block_index`** (Migration 20260910090000): Block, in dem der Strike **erworben** wurde; **-1 = Uebertrag aus dem Vorset**. enexxx' Bewaehrung von 0 auf -1 umgestellt - mit 0 haette sie einen sauberen Block 0 ueberlebt und waere nie verfallen, weil ein Strike nicht von seinem eigenen Erwerbsblock getilgt wird.
- **Zwei Fehler dabei gefunden und behoben:** (a) ein verfallener Strike wurde im naechsten Block erneut eingesammelt (`block_index <= b.index` greift in jedem Block) - jetzt wird jeder Strike genau einmal aufgenommen; (b) Verfallsbedingung von `>= b.index` auf `< b.index` korrigiert.
- **Verifiziert** an Set 1 (4 abgeschlossene Bloecke) mit temporaeren Eintraegen, danach entfernt: Bewaehrung mit Verfall -> 0 aktiv nach sauberem Block; Strike ohne Verfall -> bleibt 1. Stand fuer den 21.09.: **enexxx 1 aktiv, naechster waere Nr. 2, verfaellt nach sauberem Block 0.**
- `strikeAccounts` zaehlt ausschliesslich **gebuchte** Strikes; `proposedStrikes` wirken erst nach Buchung durch den Captain (`accountNote` in der Antwort).

**Korrektur 09.09. — abgeschlossene Sets erzeugen keine Strikes mehr:** `blocks&set=1` schlug zunaechst rueckwirkend zwei Strikes fuer enexxx vor (Blocksplit in 4 Bloecke). Falsch: Set 1 ist abgerechnet, und der Captain hat es als **einen** Block gewertet. **enexxx hat genau EINEN Strike auf Bewaehrung, und daran aendert sich nichts** (Vorgabe Jonas). `proposedStrikes` ist bei `ended_on IS NOT NULL` jetzt immer leer, die Antwort traegt `closed: true` und einen entsprechenden Hinweistext. `strikeEarned` je Manager bleibt zur Nachvollziehbarkeit sichtbar, ist dort aber ohne Wirkung. Massgeblich sind ausschliesslich die gespeicherten Strikes in `squad_strikes`.

- **Offen:** (1) UI-Seite auf sorion.pro (Leaderboard Ø-Punkte aus `squad_step_scores`, Cap-Ampel + Timeline aus `squad_lineup_log`/`cap_report`; Zugriff via neuer Function/RPC). (2) Langfristig: Token-Bindung an Jonas' Account — bei Sorare-Re-Login/Widerruf muss `seed_tokens` neu befüllt werden (Ablauf dokumentieren).

## 🔴 AKUT (25.08.): DB-Totalausfall Nr. 2 — siehe [INCIDENTS.md](INCIDENTS.md) INC-006

Der Squad-Bot hat am 25.08. nichts gemeldet, weil REST/Auth seit ~07:45 UTC nicht antworten.
**Nicht** der Cache-Waermer (seit 22.08. aus), sondern die **Updater selbst**: `Updater Limited`
lief 22:00-05:16 (>7 h statt ~4 min) bei Cron `*/5` — die Laeufe ueberlappen sich.
`Club_Rosters` hing im Dauer-Retry und wurde 08:12 per `railway down` gestoppt.

**Zu tun, in dieser Reihenfolge:** (1) Projekt neu starten. (2) Updater von `*/5` auf `*/30`
und Fenster verkuerzen. (3) `Club_Rosters` aus lassen bzw. woechentlich. (4) Kapazitaets-
entscheidung: NANO/Free traegt die Schreiblast nicht — Frequenz runter oder Supabase Pro.

**AUFGELOEST (25.08. nachmittags):** Ursache bewiesen (Burst-Budget-Klippe 04:55, kein
Programmierfehler — Details INC-006 in INCIDENTS.md), **Supabase Pro + Micro-Compute aktiv**.
Cron-Kernjobs wiederhergestellt (accuracy 05:45, refresh 09:20, rollup Mo 06:30); Squad-Poller
bewusst noch aus. Erste Nacht auf Micro = Belastungsprobe, Cron-Historie am 26.08. pruefen.

## 🔍 Verkaufsarten in Sorares Preishistorie (Befund 05.09.2026)

**Sorares `tokenPrices` mischen drei Dinge**, erkennbar an `deal.__typename`:
`TokenPrimaryOffer` (Sofortkauf VON Sorare), `TokenAuction` (Sorare-Auktion),
`TokenOffer` (Manager zu Manager = der eigentliche Zweitmarkt). Wir warfen den Typ
bisher weg und bewerteten alles gleich.

**Messung (180 liquideste Spieler, 3.598 Sales, tools/analysen/2026-09-05_deal-type-share.mjs):**

| Segment | Sorare selbst | Manager→Manager | Zweitmarkt vs Sofortkauf | vs Auktion |
|---|---|---|---|---|
| In-Season Limited | 79 % | 21 % | −12 % | −3 % |
| In-Season Rare | 51 % | 49 % | −34 % | −10 % |
| Classic Limited | 0 % | 100 % | (kein Sorare-Verkauf) | |

**Bedeutung:** Classic ist ein reiner Zweitmarkt, dort ist FMV am staerksten gegen den
Floor. In-Season Limited besteht zu 4/5 aus Sorares Listenpreisen; unser FMV (und jeder
Verkaufsschnitt, auch Sorares Anzeige) schaetzt dort ueberwiegend Sorares Preis, nicht
den Zweitmarkt. Vermutlich der Grund, warum avg5 und FMV dort gleichauf liegen: gleicher
Topf, gleicher Fehler.

**Stand:** Updater holt und loggt `deal_type` (Commit 05.09.), Migration offen (Punkt F).
FMV-Formel UNVERAENDERT bis Entscheidung Jonas. RPC `accuracy_by_deal(p_days)` liefert
Median-Abweichung je Segment x Verkaufsart x Schaetzer.

**Haltung (Jonas, 05.09., bindend fuer Texte und Features):** Sorion ist **Verbuendeter
von Sorare, nicht Gegner**. Sorare verdient an Handel; Sorion soll Handel interessanter
und sicherer machen. Befunde wie dieser werden als Marktkunde formuliert ("zwei Maerkte,
so unterscheidet man sie"), nie als Vorwurf ("Sorare verschleiert"). Gilt fuer den
geplanten Knowledge-Artikel ebenso wie fuer Discord und Reddit.

## 🥊 Wettbewerb (06.09.2026) — siehe [WETTBEWERB.md](WETTBEWERB.md)

Zwei sichtbare Konkurrenten entdeckt: **sowizzy.com** (breiteres Toolset: Craft Assist,
Price Alerts, Lineups; Preismethode = gewichteter Verkaufsschnitt + Ratios fuer duenne
Scarcities) und **sorareterminal.com** (Market-Cap-Dashboard). **Beide verlangen einen
Login, bevor man etwas sieht** (sowizzy sogar Sorare-OAuth). Sorion braucht keinen.

Sowizzys Methode ist exakt unser `avg_sales`-Benchmark. Messung 06.09.: bei Limited
liegt der einfache Schnitt hauchduenn vorn, bei Rare sind wir 4-5 Punkte besser, bei
Super Rare Faktor 2,7 (22,1 % vs 60 %). Details und Konsequenzen in WETTBEWERB.md.

**Market Cap koennen wir NICHT sauber rechnen:** nur 16.624 von 126.360 card_prices-Zeilen
haben `available_supply` (13 %). Waere ein eigenes Vorhaben (Supply flaechendeckend erfassen).

## 🧭 Thresholds-Seite: nur Footer (21.12.2026, Entscheidung Jonas)

`thresholds.html` ist die SEO-Seite aus der Technik-Basis vom 16.10. (statisches HTML fuer Google/Bing/KI-Crawler,
naechtlich von `tools/build-static.mjs` neu erzeugt, Essence-Schwellen als Median). Fuer Besucher doppelt sie die
Leaderboards. Deshalb seit `bcbc563` NICHT mehr in der Kopfzeile (`site-header.js` NAV), sondern als Link
"Reward Thresholds" im Footer von `index.html` und `profile.html`; bleibt in der Sitemap. Nicht wieder in die Nav nehmen.

## 🔗 Linkvorschau beim Teilen (03.12.2026, Wunsch Jonas: "wie Sowin")

Wer einen sorion.pro-Link in Discord, WhatsApp oder X postet, sieht eine Produktkarte: lila Leiste
links (`theme-color #b060ff`), Seitenname "SORION • Sorare Market Intelligence", seitenspezifischer
Titel und Beschreibung, grosses Bild (`twitter:card summary_large_image`).
- **Bild:** `sorion-ui/og-image.png` (1200 x 630), Quelle `sorion-ui/og/og-card.html` im Stil der Seite
  (lokale Schriften aus `fonts/`). Neu erzeugen mit Chrome headless, Befehl steht oben in der Datei.
  Die Zahlen im Bild sind die echte Woche 06.-12.11. als Darstellung der Oberflaeche, keine Live-Werte.
- **Tags:** auf allen 8 Seiten derselbe vollstaendige Satz (vorher fehlten sie bei gameweeks, profile,
  legal ganz; `theme-color` fehlte ueberall). Keine Gedankenstriche mehr in Titeln/Beschreibungen.
- **Bild-URL mit `?v=2`:** Discord speichert Vorschauen. Bei einem neuen Bild die Zahl erhoehen, sonst
  zeigt Discord weiter die alte Kopie. Zum Testen einen frischen Link posten, z. B. `https://sorion.pro/?v=3`.
- Live geprueft mit Discordbot-Kennung: alle Tags und das Bild (HTTP 200, image/png) kommen an.

### Geteilte Portfolios: eigene Vorschau je Manager (LIVE seit 03.12.2026)

Wunsch Jonas: teilt jemand sein Portfolio, zeigt die Vorschau seine wertvollsten Karten aufgefaechert
plus Sorare-Namen. Beispielbild: [share-preview-example.jpg](share-preview-example.jpg).
- **Warum ein Server:** Discord/WhatsApp/X fuehren kein JavaScript aus, GitHub Pages kann keine Seite je
  Manager erzeugen, Supabase-Functions senden HTML als text/plain. Deshalb im Railway-Dienst
  `sorion-discord` (`services/discord/lib/share.mjs`, Routen in `server.mjs`):
  - `GET /p/<manager>`: HTML mit eigenen OG-Tags (Titel "R3HR's Sorare Portfolio on SORION", Kartenzahl),
    leitet Menschen sofort auf `sorion.pro/portfolio.html?manager=<manager>` weiter.
  - `GET /p/<manager>/card.jpg?v=<hash>`: 1200 x 630, Top 5 nach FMV aufgefaechert (wertvollste in der
    Mitte), Name, Kartenzahl, Seltenheits-Kaestchen. JPEG (~180 KB), weil PNG ~680 KB waere und WhatsApp
    Bilder ueber ~300 KB weglaesst. `v` = Hash aus Name/Kartenzahl/Top-Karten: aendert sich etwas, holt
    Discord ein neues Bild. 6 h Zwischenspeicher im Dienst; der HTML-Abruf waermt das Bild vor.
  - Unbekannter Manager oder keine bewertete Karte: Standardbild `og-image.png`, Titel ohne Namen.
- **Daten:** `public.share_card_for(p_slug, p_limit)` (Migration `2026-12-03_share_card.sql`): Name,
  Kartenzahl, Bild/Spieler/Seltenheit der Top-Karten, je Spieler+Seltenheit nur eine Karte. Die FMV
  dient nur der Reihenfolge und verlaesst die DB nicht. **Sichtbarkeitsregel eingehalten:** keine
  Geldwerte im Bild (Sammlung ist oeffentlich, Werte/P&L nicht).
- **Rendering:** `@resvg/resvg-js` (SVG -> Pixel) + `jpeg-js`. Schriften als TTF in
  `services/discord/static/fonts/` (aus den woff2 der Website umgewandelt, variable Fonts auf 400/600/
  700/900 festgelegt; OFL-Lizenz). Glyphen, die Share Tech Mono nicht hat (z. B. ◆), fehlen im Bild.
- **Frontend (Vorgabe Jonas 03.12.):** Knopf "↗ SHARE" in der Tab-Zeile direkt neben "Trade History",
  lila Flaeche (`--purple`) mit dunkler Schrift (`--bg`), Klasse `.tab-share`. Erscheint auf jedem
  Portfolio (eigenem und fremdem); die zwischenzeitliche Leiste "SHOW OFF YOUR COLLECTION" und der kleine
  Kopfzeilen-Knopf sind wieder entfernt. `sharePortfolio()`: Handy = Teilen-Menue, sonst Link in die
  Zwischenablage (Knopf wird kurz gruen, "✓ Link copied"). `SHARE_BASE` in `portfolio.html` zeigt auf die Railway-Adresse,
  bis `share.sorion.pro` eingerichtet ist (dann dort und in Railway `SHARE_BASE_URL` umstellen).
- **Live seit 03.12. (Go Jonas):** Migration ausgefuehrt, Dienst per CLI deployt, sorion-ui gepusht. Neu deployen:
  aus `services/discord/` `railway up . --service sorion-discord --path-as-root`. 3. sorion-ui pushen
  (Knopf). 4. optional DNS: CNAME `share` -> Railway-Domain des Dienstes, in Railway als Custom Domain
  eintragen.

## 📈 Marktvolumen aus Sorares Verkaufshistorie (13.11.2026) — LOEST die Vorwaerts-Zaehlung ab

**Warum:** Jonas: "Unsere Nutzer koennen nicht bis November 2027 warten." Die Vorwaerts-Zaehlung
(unten, `market_volume_daily`) haette erst nach einem Jahr eine Jahreszahl geliefert.

**Quelle:** `anyPlayer(slug) { tokenPrices(rarity, seasonEligibility, since, first: 50, after) }`
— blaetterbar, vollstaendig, sofort aktuell. Geprueft: Lamine Yamal Limited 13.11.2025 bis
13.11.2026 = 1.848 Verkaeufe lueckenlos; `seasonEligibility` gilt zum VERKAUFSZEITPUNKT (bis Juli
2026 sind 2025er Karten In-Season, ab August die 2026er; IN_SEASON + CLASSIC = Gesamt). Hoechstens
50 je Seite. Alle 6 Kombinationen (3 Seltenheiten x 2) im ersten Abruf je Spieler per Alias.

**Eine Methode fuer alles:** Vergangenheit UND laufende Tage kommen aus dieser Abfrage.
`market_volume()` liest nur noch `market_volume_hist`. Zwei Methoden zu stueckeln haette an der
Naht einen Sprung erzeugt, der wie ein Trend aussieht. Nebeneffekt: kein 7-Tage-Verzug bei
Classic mehr. Die Zaehlung im Updater (`market_volume_daily`, `add_market_volume`) laeuft noch,
wird aber nicht mehr gelesen; kann bei Gelegenheit raus.

**Aufbau (Migration `2026-11-13_market_volume_history.sql`, ausgefuehrt 13.11.):**
- `market_volume_jobs`: Auftrag = Datumsbereich + Prioritaet. `recent` [04.09., 13.11.) zuerst,
  dann `day:JJJJ-MM-TT` je beendetem Tag ab 13.11., dann `year` [13.11.2025, 04.09.).
- `market_volume_job_players`: eingefrorene Spielerliste je Auftrag (19.778 Spieler mit Verkauf),
  damit Pakete stabil bleiben; wird nach Abschluss geloescht.
- `market_volume_batches`: Pakete zu 100 Spielern. `mv_claim_batch()` reserviert (SKIP LOCKED,
  verfaellt nach 15 Min.), `mv_complete_batch()` addiert Ergebnis UND setzt Erledigt-Vermerk in
  EINER Transaktion, lehnt erledigte Pakete ab. Mehrere Laeufe gleichzeitig sind sicher.
- `market_volume_hist`: Tagessummen je Auftrag. `complete` = Tag liegt in fertigem Auftrag.

**Programm:** `tools/market-volume-history.mjs`, hoechstens 13 Min. je Lauf, legt fehlende
Auftraege selbst an, drosselt auf 90 Abrufe/min in den Updater-Fenstern (sonst 150).
Erstes Paket: 100 Spieler, 6.517 Verkaeufe, 183 Abrufe, 74 s. Hochrechnung aus 40 Zufalls-
spielern: Jahr ~147.000 Abrufe (Streuung gross), 70 Tage ~36.000.

**✅ Railway-Dienst "Market History" LIVE seit 19.11.2026, 17:02 Berlin** (serviceId
`f20e0df6-a7fc-4721-b6a3-3cbb9c2b8f2d`). Angelegt von Jonas in der Oberflaeche, Einstellungen von
Claude per `railway api` / `serviceInstanceUpdate` korrigiert: startCommand
`node tools/market-volume-history.mjs`, cronSchedule `*/15 * * * *`, restartPolicyType NEVER,
**buildCommand LEER**. Erster Lauf arbeitete sofort den Aufholauftrag ab; lokaler Lauf gestoppt.
**Falle beim Anlegen (19.11.):** Der Befehl war ins Feld *Build Command* geraten. Folge 1: kein
Startbefehl, Railway fiel auf `npm start` zurueck (`tools/no-start.mjs`, Absturz). Folge 2: nach
dem Setzen des Startbefehls lehnte Railway das Deployment ab ("buildCommand and startCommand cannot
be the same"). Ursache steht in `deployment.meta.configErrors` (per `railway api` abfragbar), NICHT
im Build-Log. `buildCommand: null` aendert nichts, leeren geht nur mit `""`. Ein Push loeste fuer
den neuen Dienst kein Deployment aus; `serviceInstanceDeploy(latestCommit: true)` schon.
`tools/no-start.mjs` nennt seit `72d5a80` den richtigen Ort (Settings -> Deploy -> Custom Start
Command) statt der abgekuendigten Config-as-code-Dateien.

**(Historie) Railway-Dienst "Market History" (nur Jonas, CLI darf keine Dienste anlegen):**
Railway antwortete auf `railway add`: "You do not have access to this resource". Anlegen in der
Oberflaeche: Projekt faithful-gentleness, New, GitHub Repo `R3HR/sorion-updater`, Name
"Market History". Einstellungen: Start Command `node tools/market-volume-history.mjs`,
Cron Schedule `*/15 * * * *`, Restart Policy Never. Variablen (Raw Editor), als Verweis, damit
kein Schluessel kopiert wird:
```
SORARE_APIKEY=${{Updater Limited.SORARE_APIKEY}}
SUPABASE_URL=${{Updater Limited.SUPABASE_URL}}
SUPABASE_SERVICE_KEY=${{Updater Limited.SUPABASE_SERVICE_KEY}}
```
Bis dahin lief die Rueckrechnung am 13.11. ab 14:13 UTC lokal (`railway run`, fortsetzbar).
**Stand 19.11.: Dienst noch NICHT angelegt** (Jonas hatte es vergessen). Folge: nach dem Ende des
lokalen Laufs am 14.11. 13:55 UTC kamen keine Tage mehr dazu, der Streifen stand auf "Fri 13".
Seit `f0f791d` fasst das Programm zusammenhaengende Luecken zu EINEM Auftrag zusammen
(`days:2026-11-14_2026-11-18`, ~20.000 Abrufe statt 5 x 20.000). Aufholen lief am 19.11. ab
14:30 UTC wieder lokal. `year` stand bei 23/198. Ein zweiter Versuch, den Dienst per CLI
anzulegen, wurde von der Rechtepruefung der Sitzung gestoppt: das bleibt Jonas' Handgriff.
Ohne den Dienst bleiben ab 14.11. die neuen Tage aus und die Rueckrechnung steht, sobald der
Laptop zu ist.

**Pruefen:** Fortschritt je Auftrag:
`select j.job, j.batches, count(*) filter (where b.done_at is not null) erledigt from market_volume_jobs j join market_volume_batches b using (job) group by 1,2;`

## 🧮 Market Cap: zwei Datenfehler gefunden und behoben (11.12.2026), DEPLOYED 11.12. (e587045)

**Anlass:** SorareTerminal hat am 10.12. einen Market-Cap-Report gepostet (40,92 Mio EUR, alle
Scarcities inkl. Unique). Frage Jonas: "Wir haben die besseren Daten, oder nicht?" Bei Preisen ja,
bei der Market Cap nein. Unser Stand am 11.12. (nur lesend abgefragt): Classic Limited 3,68 Mio
gegen deren 9,60 Mio. Ursache sind zwei Fehler, keine Methodenfrage.

1. **BUG-066, Classic-Supply falsch.** `inSeason` im Updater ist der String `'true'`/`'false'`,
   beide sind wahr. Jede Classic-Zeile bekam deshalb den Bestand der AKTUELLEN Saison statt der
   Summe der Vorjahre (Yamal Classic Limited: 590 statt 2.319). Zweitens nahm In-Season die
   neueste Saison des SPIELERS, auch wenn die von 2021 ist: rund 2,6 Mio "In-Season"-Limited
   stammen aus 2017 bis 2025. Neu: `lib/supply.mjs` (`supplyFor`), In-Season nur, wenn die
   neueste Saison nicht aelter als die laufende ist (`currentSeasonStartYear`, Wechsel im Juli).
   Gegenprobe Yamal: Rare Classic 281, Super Rare Classic 29, Limited In-Season 592, deckt sich
   mit SorareTerminal. Test: `node tools/analysen/2026-12-11_supply-test.mjs`.
2. **BUG-067, Super Rare In-Season seit September eingefroren.** Der Dienst "Updater SR" existiert
   inzwischen (BUG-041 war also nur halb die Ursache), aber dort steht `IN_SEASON_SHARE=0,8` mit
   KOMMA. `parseFloat('0,8')` = 0, jede Batch: "in-season 0 / classic 200". 21.572 Zeilen nie
   gerechnet, 5.225 davon mit FMV-Stand August auf der Seite. Neu: `parseShare()` akzeptiert
   beides. Zusaetzlich sollte Jonas den Wert in Railway auf `0.80` setzen (nur Kosmetik, der Code
   faengt es jetzt ab).

**Nach dem Deploy:** Kein Backfill noetig. In-Season-Zeilen sind nach etwa einem Tag korrigiert,
Classic nach vier bis fuenf Tagen, SR In-Season nach etwa einem Tag (160 Zeilen je Lauf). Bis
dahin mischt die Market-Cap-Spalte alte und neue Werte, also nicht vorher veroeffentlichen.
Pruefabfrage: Supply-Summe je Segment, Classic Limited muss deutlich ueber In-Season liegen.

**Bleibt offen (Entscheidung Jonas):**
- **Unique wird gar nicht erfasst.** Bei SorareTerminal 8,93 Mio, gut ein Fuenftel des Markts.
  Ein vierter Updater-Dienst kostet API-Kontingent (heute rund 148 von 200 Anfragen/min).
- **Zeilen mit Bestand, aber ohne FMV zaehlen 0.** Das betrifft die Mehrheit (z. B. Rare In-Season
  13.052 von 19.938, Stand vor dem Fix). SorareTerminal nimmt dort min(Floor, letzter Verkauf) und
  fuer Tiers ganz ohne Verkauf 50 % des Limited-Werts. Fuer eine vergleichbare Gesamtzahl braeuchten
  wir eine Ersatzbewertung NUR fuer die Market Cap (nicht in `lib/fmv.mjs`).

## 📊 Markttabelle: Market Cap und Volumen (13.11.2026)

Zwei neue Spalten in index.html, **ohne** Datenbankaenderung und ohne zusaetzlichen
API-Aufruf: beide Felder laedt die Tabelle ohnehin schon.

**Market Cap** = `supply` mal `fmv`. `supply` ist die tatsaechlich gepraegte Stueckzahl
dieser Saison und Rarity, nicht die Maximalauflage. Stand 13.11. ergibt das **16,2 Mio EUR**
ueber alle Segmente (limited in-season 6,55 Mio, limited classic 3,34 Mio, rare in-season
3,29 Mio, rare classic 2,01 Mio, super_rare classic 1,04 Mio).
**Luecke: super_rare in-season hat gar kein `supply`** und wird weiterhin nicht gerechnet,
siehe BUG-041 (fehlender Railway-Dienst). Dort bleibt die Spalte leer.
**KORREKTUR 11.12.:** Die Zahlen oben sind durch BUG-066 und BUG-067 verfaelscht (Classic-Supply
zu klein, SR In-Season nie gerechnet). Siehe Abschnitt "Market Cap: zwei Datenfehler" oben.

**Volume (7d)** = Summe der gespeicherten Manager-Verkaeufe der letzten 7 Tage, in Klammern
der Tageswert (Summe geteilt durch 7). Nur Manager-Verkaeufe, dieselbe Grundlage wie der FMV.
Stand 13.11.: **169.242 EUR** in 7 Tagen.

**Warum 7 Tage und kein echter 24-Stunden-Wert:** In-Season-Karten laufen taeglich komplett
durch, Classic braucht vier bis fuenf Tage. Ein 24-Stunden-Wert waere dort in Wahrheit
"seit dem letzten Durchlauf". Der Tageswert in Klammern ist deshalb ueberall gleich
gerechnet, statt mal gemessen und mal geschaetzt zu sein.

**Zwei Grenzen, die man kennen muss:**
1. `manager_sales` speichert nur die letzten **10** Verkaeufe. Liegen alle zehn im Fenster,
   ist die Summe eine Untergrenze; solche Zellen tragen ein nachgestelltes **+**. Betrifft
   8,7 % der Limited-in-season- und 6,4 % der Limited-classic-Karten mit Umsatz, bei rare
   und super_rare praktisch nie (0,0 bis 0,2 %).
2. Sorare liefert je Abruf hoechstens **20** Verkaeufe. 1.180 Limited-in-season-Karten stehen
   genau an dieser Grenze (`sales_7d` = 20), ihr echter Umsatz liegt also hoeher.

Wer die Zahlen exakt will, muesste im Updater eine Spalte `volume_7d` mitschreiben
(Summe ueber alle abgerufenen Verkaeufe statt nur ueber die gespeicherten zehn).
Das ist eine Migration plus Updater-Aenderung und war fuer den ersten Wurf nicht noetig.

**Gesamtmarkt-Streifen (13.11., LIVE, Erhebung ab erstem Updater-Lauf 13.11. 16:00 UTC):** Streifen GANZ OBEN auf
der Markt-Seite, ueber allen Kacheln (Wunsch Jonas: beschreibt den ganzen Markt). Zeigt die
letzten 7 vollstaendigen Tage (alle Verkaeufe, Anteil Manager), die Veraenderung zur Woche
davor und 28 Tagesbalken; nicht voll erfasste Tage sind schraffiert und zaehlen nicht mit.

**KORREKTUR einer frueheren Aussage:** Hier stand, die Daten laegen "vollstaendig in
`fmv_accuracy`". Falsch. Der Updater schreibt dort je Karte und Lauf **hoechstens 5** Verkaeufe
(`newSales.slice(0, 5)`, gewollt fuer die Genauigkeitsmessung). Gemessen ueber 14 Tage: bei
Limited stossen 18-21 % der Laeufe an die Grenze, und diese Laeufe tragen **64-71 % des dort
erfassten Volumens**. Bei Rare 1,8 % (in-season) bzw. 11,9 % (classic). Ein Trend daraus misst
die Grenze, nicht den Markt. (Die Spalte "Volume (7d)" ist NICHT betroffen, sie liest
`manager_sales`.)

**Loesung:** eigene Erfassung. `update-scarcity.mjs` zaehlt nach jedem ERFOLGREICHEN Speichern
alle seit dem letzten Lauf neuen Verkaeufe der Karte (bis 20 je Abruf) und schreibt je Lauf
eine Summe nach `market_volume_daily` (Tag Berlin x Eligibility x Rarity x Verkaufsart, rund
20 Zeilen am Tag). Nach dem Update zaehlen, weil sonst `updated_at` stehen bliebe und doppelt
gezaehlt wuerde. Probe-geschuetzt: ohne Migration aendert sich nichts.

**Vollstaendigkeit (gemessen):** in-season 100 % binnen 24 h -> Tag D zaehlt ab D+2; classic
35 % nach 1 Tag, 84,5 % nach 3, 100 % nach 7 -> ab D+8. Ohne diese Regel endete jede
Classic-Kurve in einem Scheineinbruch.

**Nur vorwaerts.** Erster voller Tag = Tag nach dem ersten erfolgreichen Schreiben. Erste
7-Tage-Zahl in-season nach 8 Tagen, erster Vergleich nach 15; classic jeweils 6 Tage spaeter.
Die Seite sagt das selbst an, statt Teilwerte zu zeigen.

**Schalter 7D / 30D / 1Y (Stand 13.11. abends, nach Jonas: "die ganze Grafik macht keinen Sinn"):**
- Jeder Schalter zeigt GENAU seinen Zeitraum, die Kopfzahl ist die Summe genau dieser Balken:
  **7D** = 7 Tagesbalken mit Wochentag und Wert, **30D** = 30 Tagesbalken (jeder 5. Tag beschriftet),
  **1Y** = Monatsbalken Nov 2025 bis heute als Tagesdurchschnitt je Monat (angebrochene Monate
  bleiben vergleichbar), Kopfzahl = Summe der letzten 365 Tage. Vergleichs-Chip bei 7D/30D gegen
  den gleich langen Zeitraum davor; bei 1Y keiner (braeuchte zwei Jahre Historie).
- **Keine Teildaten.** Laedt ein Zeitraum noch, steht statt der Grafik ein Fortschrittsbalken mit
  Prozent und Restzeit (`market_volume_progress()`). Die erste Fassung zeigte schraffierte
  "incomplete"-Balken aus der halb fertigen Rueckrechnung (alphabetisch erst Spieler A bis B),
  das sagte niemandem etwas.
- Der laufende Tag zaehlt erst nach Tagesende. Balken 120 px hoch, Skalenzeile "highest EUR x".
- Geprueft: Live-Ladezustand mit echten Klicks auf alle drei Schalter, vollstaendiges kuenstliches
  Jahr fuer alle drei Ansichten.
**Erledigt 13.11. (Freigabe Jonas):** `migrations/2026-11-13_market_volume_range.sql` ausgefuehrt,
Obergrenze der Lesefunktion 180 -> 800 Tage. Danach von aussen geprueft: Lesen mit 760 Tagen ok,
Schreiben als Besucher weiterhin 401.

**Was die alte Reihe trotzdem sagt (nur zur Einordnung, nicht auf der Seite):** Wochensummen aus
`fmv_accuracy` seit 14.09., in-season: 895k, 494k, 541k, 691k, 659k, 750k, 613k, 486k EUR.
Richtung seit Mitte Oktober fallend; wegen der Grenze ist der echte Rueckgang eher groesser.
Vor dem 14.09. nicht vergleichbar (INC-009-Ausfall, davor keine Verkaufsart).

**Migration ausgefuehrt 13.11. ~13:40 Berlin (Freigabe Jonas).** Von aussen geprueft: Lesen als
Besucher liefert `[]`, Schreiben (`add_market_volume`) und Tabelle direkt -> 401. Beide Updater
liefen da schon mit dem neuen Code (Deploy 13:37). **Erster Zaehllauf:** naechstes Cron-Fenster
16:00 UTC. Pruefen im Railway-Log auf die Zeile "Marktvolumen: N neue Verkaeufe gezaehlt" oder:
`select day, eligibility, scarcity, deal_type, sales, volume from market_volume_daily order by day desc;`
(lesend, `--read-only`). Steht dort nach 17:00 Berlin nichts, zuerst das Log auf
"add_market_volume fehlt" pruefen (Probe gescheitert).

## 🧪 Tauschboerse: Prototyp (15.09.2026), NICHT angebunden

Wunschlisten und Tauschangebote zwischen Managern, geplant von null.
**Plan:** `docs/2026-09-15_TAUSCHBOERSE_PLAN.md` (Grundentscheidungen, Datenmodell, offene Fragen).
**Prototyp:** `prototypes/tauschboerse/index.html` + `data.js`, laeuft ohne Server-Anbindung mit vier
simulierten Managern (User A bis D), Zustand nur im localStorage. Lokal starten:
`python -m http.server 8765 --directory prototypes/tauschboerse`, dann http://localhost:8765.

Umgesetzt: Portfolio mit "Up for trade" und "♥ N wishlists", Kartendetail mit Liste der Interessenten
(inkl. deren passender Angebote), Wunschliste mit Suche, Tauschboerse mit Filtern, Matches je Manager.
"Build trade" ist sichtbar, aber deaktiviert (Phase 2). Geprueft am 15.09. im Browser: Szenario
anbieten, beim Interessenten sichtbar, fremde Karten nicht anbietbar, keine Konsolenfehler.

**Wichtigster Befund fuer Phase 2:** `createDirectOffer` braucht `approvals` mit Wallet-Signatur des
Absenders. Sorion kann Angebote NICHT serverseitig absenden, der Manager muss in Sorare bestaetigen.

**Offen (Jonas):** Pro oder frei, Opt-in fuer Sichtbarkeit, Wunsch-Details (Mindestlevel, Hoechstpreis),
Raritaeten, Discord-Benachrichtigung bei Match. Details im Plan, Abschnitt 7.

**Stolperstein:** Beispieldaten aus `npx supabase db query` ueber eine Python-Pipe unter Windows wurden
doppelt kodiert (Umlaute als "Ã¶"). Beim Einlesen `sys.stdin.reconfigure(encoding='utf-8')` setzen.

## 🔴 ZUERST LESEN (11.09.2026): v3.4 und v3.5 haben NIE gerechnet — INC-009

Die Preisaktualisierung stand vom **06. bis 11.09.** still. Ursache: drei `//`-Kommentare
im GraphQL-Query-String (GraphQL kennt nur `#`), eingebaut beim `cardSupply`-Patch am 06.09.
Jede Abfrage war ungueltig, jede Karte lief in den Fehlerzweig, der bewusst nur `updated_at`
setzt und die Werte stehen laesst. Deshalb sah alles frisch aus, waehrend fuenf Tage lang
**keine einzige** Zeile in `price_history` und kein Verkauf in `fmv_accuracy` geschrieben wurde.
Aufgefallen ist es erst, weil Jonas eine Karte mit FMV 450,67 EUR meldete, deren guenstigstes
Angebot bei 358 EUR lag.

**Folge fuer die Formel-Historie:** Alle heute angezeigten Werte stammen aus **v3.3**.
Die Deploys von v3.4 (07.09.) und v3.5 (08.09.) haben nie eine Karte berechnet. Die frueher
geplante Kante 08.09. ist damit gegenstandslos; gesetzt ist stattdessen **12.09.** (gilt unveraendert fuer v3.6)
(`migrations/2026-09-08_fmv_v35_change_guard.sql`, am 11.09. ausgefuehrt, 3 Kanten aktiv:
22.08., 26.08., 12.09.).

**Der Fix ist committet (`ae55ca3`), aber NOCH NICHT GEPUSHT** — der Push war in der Sitzung
gesperrt. Ohne ihn faellt auch die Nacht auf den 12.09. aus. Mit ihm rechnet v3.5 erstmals.

**OFFEN, dringend — Wache gegen stille Ausfaelle:** Ein Aussetzer-Schutz darf keinen
Dauerausfall verstecken. Noetig ist ein Alarm, wenn ein Lauf fast nur Fehlschlaege hat oder
`price_history` einen Tag lang leer bleibt. Heute wuerde derselbe Fehler wieder 5 Tage lang
unbemerkt bleiben.

**✅ ERLEDIGT (11.09.) — FMV v3.6, Prinzip 7 (Rueckfallebene).** Vorgabe Jonas: *"bei so wenig verkaeufen muessen wir
zwangslaeufig die Auktionen und Sofortkaeufe mit einbeziehen"*. Beispiel Aleix Garcia
(rare/in-season): **ein** Manager-Verkauf in 25 Tagen, dazu 17 Auktionen und 2 Sofortkaeufe.
v3.5 liefert solchen Karten gar keinen Wert. Sobald der Fix laeuft, betrifft das viele Karten
auf einmal. Umgesetzt als **v3.6**: Die Rueckfallebene greift NUR, wenn sich kein einziger
Manager-Verkauf findet, auch im gedehnten Fenster nicht. Dann zaehlen Auktion und Sofortkauf,
umgerechnet mit **0,85 bzw. 0,70** (`FALLBACK_FACTOR`). Sobald EIN Manager-Verkauf vorliegt,
bleibt es bei ihm allein.

**Warum umgerechnet:** Fremde Arten sind oft andere Ware, nicht nur anderer Preis. Sorare
versteigert frische Karten, Manager geben aeltere ab. Gemessen ueber 798 Karten liegen
Auktionen im Median **70 %** ueber dem Manager-Preis DERSELBEN Karte, Sofortkaeufe ueber
**130 %**. Roh beigemischt heben sie den FMV also an — genau Jonas' Ausgangsbeschwerde.
Die Faktoren sind aber bewusst NICHT der Kehrwert (0,59/0,42): voll umgerechnet kippt die
Schaetzung ins Gegenteil (Bias +37 %, Median ±47 % in den Rettungsfaellen).

**Backtest** (`docs/2026-09-11_FALLBACK_BACKTEST.md`, 7.302 Ziele, Ziel immer ein
Manager-Verkauf) und Gegencheck mit der fertigen Bibliothek (7.029 Ziele) gegen das,
was HEUTE live rechnet (v3.3):

| Segment | v3.3 (live) | v3.6 | Bias | ohne Wert |
|---|---|---|---|---|
| limited/classic | ±23,6 % | **±22,4 %** | +0,1 % | 0 % |
| limited/in_season | ±32,3 % | **±25,8 %** | +3,0 % | 0 % |
| rare/in_season | ±25,0 % | **±23,3 %** | +2,8 % | 0 % |
| **ALLE** | ±27,4 % | **±24,2 %** | +2,0 % | **0 %** |

Besser in jedem Segment, und **keine Karte ohne Wert** (v3.5 haette 3 % gesamt und 14 % bei
rare in-season leer gelassen). Probe an Aleix Garcia (Floor 358, angezeigt 450,67):
v3.6 liefert 375,01 mit dem Manager-Verkauf von gestern, und 359,97 ohne ihn.

Smoke-Test: 8 Faelle, alle bestanden (u. a. unveraendert bei vorhandenen Manager-Verkaeufen,
ein einzelner Manager-Verkauf schlaegt jede Auktion, Deckel greift auch im Rueckfall).

**✅ Nachkontrolle 12.09. (erster Lauf mit v3.6):** Updater rechnet wieder — 14.691 neue
FMV-Zeilen, 19.537 erfasste Verkaeufe, **erstmals alle mit Verkaufsart**. Live-Abgleich von
40 frisch berechneten, aktiv gehandelten Karten gegen Sorare:

- FMV gegen den Median der Manager-Verkaeufe: **−1,2 %** (n=37) — praktisch auf dem Marktpreis
- FMV gegen das guenstigste aktive Angebot: **+2,3 %** (n=23), 57 % liegen darueber. Das ist
  erwartbar: `lowestPriceAnyCard` ist EIN Einzelangebot, oft eine hohe Seriennummer, waehrend
  der FMV ueber alle Exemplare mittelt.
- Aleix Garcia rare/in-season: **375,01** statt der eingefrorenen 450,67 bei Floor 342.

**Nicht verwechseln:** `fmv_accuracy` zeigt fuer den 12.09. noch schlechte Werte (Bias −15
bis −34 %). Diese Zeilen vergleichen die Verkaufe von heute Nacht mit dem FMV, der VORHER
gespeichert war — also mit den eingefrorenen v3.3-Werten vom 06.09. Sie messen den Ausfall,
nicht v3.6. Die erste echte v3.6-Messung ist ab dem 13.09. moeglich.

**Weiter offen:** `super_rare / in_season` wurde auch in diesem Lauf **nicht** gerechnet
(0 von 21.115 Zeilen), siehe BUG-041 — der Railway-Dienst fehlt. Die classic-Segmente sind
erst zu rund einem Viertel durch, sie brauchen wie immer mehrere Tage fuer einen vollen Lauf.

## 🟡 FMV v3.5 (08.09.2026, rechnet erst ab 12.09.) — nur Manager-Verkäufe

**Vorgabe Jonas (bindend, zweimal bestätigt):** Auktion (`TokenAuction`) und Sofortkauf
(`TokenPrimaryOffer`) sind KEINE Marktpreise. Auf beiden Sorare-Märkten gelten Gutscheine
mit bis zu 50 % Rabatt, dazu Zugaben wie Essence und Wheel-Tickets. Nur der Handel zwischen
Managern (`TokenOffer`) ist Zweitmarkt und spiegelt den echten Wert. **42 % aller Datenpunkte
fallen damit weg.**

**Umgesetzt in `lib/fmv.mjs` als v3.5** (Sicherung der Vorversion: `lib/fmv.mjs.bak-v34`):
- **Prinzip 0:** Nur `TokenOffer` bestimmt den Wert. Absicherung: liefert die Quelle GAR keine
  Verkaufsart, wird nicht gefiltert — sonst verlören Karten stumm ihren Wert.
- **Prinzip 5** (`WINDOW_STRETCH = 3`): unter 3 Manager-Verkäufen im Fenster wird bis zum
  dreifachen Zeitraum zurückgeschaut. Echte Marktpreise, nur ältere.
- **Prinzip 6:** Der Sicherheitsdeckel (Floor × 1,5) liest ALLE Verkaufsarten. Er fragt nicht
  nach dem Wert, sondern ob die Karte lebhaft gehandelt wird — das bezeugt auch eine Auktion.
  Ohne ihn stieg die Deckelquote bei rare in-season von 23 auf 33 %, die betroffenen Werte
  halbierten sich im Median und trafen schlechter (±32,9 → ±44,2 %).

**Messung** (`docs/2026-09-07_ZWEITMARKT_FILTER.md` und `_FALLBACK.md`, 7.029 Walk-Forward-Ziele,
frischer Datensatz `tools/analysen/analysis-out/2026-09-07_deal-type-data.json`, Ziel ist immer ein
Manager-Verkauf, Gegencheck mit der fertigen Bibliothek):

| Segment | v3.4 | v3.5 | Bias | ohne Wert |
|---|---|---|---|---|
| limited/classic | ±22,7 % | **±22,4 %** | +0,1 % | 0 % |
| limited/in_season | ±31,1 % | **±25,2 %** | +3,3 % | 3 % |
| rare/in_season | ±24,8 % | **±22,8 %** | +2,9 % | 15 % |
| **ALLE** | ±26,3 % | **±23,8 %** | +2,1 % | 3 % |

Besser in jedem Segment. Bewusst in Kauf genommen: **15 % der rare/in_season-Karten bekommen
keinen FMV mehr** (es gibt schlicht keine Manager-Verkäufe), und grobe Fehlschläge über 100 %
steigen von 7,4 auf 8,4 %. Der Bias dreht von −0,6 auf +2,1 %: gefiltert schätzen wir eher zu
niedrig, was die Begründung der Vorgabe bestätigt — die Sorare-Märkte zogen den Wert nach unten.

**Smoke-Test:** 12 Fälle gegen v3.4, alle bestanden (u. a. unverändert bei reinen
Manager-Daten, kein Wert ohne Manager-Verkäufe, Deckel greift weiter bei einzelnem oder
altem Verkauf, Absicherung ohne `deal`-Feld).

**Änderungssperre:** `migrations/2026-09-08_fmv_v35_change_guard.sql` (Kante **09.09.**,
vierte nach 22.08., 26.08., 08.09.) liegt bereit und ist **noch nicht ausgeführt** — sie
gehört unmittelbar VOR den Push. Grund für den 09.09.: die Updater sind Cron-Jobs
(22:00–05:00 UTC), der Snapshot vom 08.09. entstand um 05:30 UTC und trägt bereits
v3.4-Werte. Erst der Snapshot vom 09.09. enthält v3.5. **Wird später gepusht, muss das
Datum in der Migration mitwandern**, sonst vergleicht der Chip v3.4 gegen v3.5.
(Erste Fassung dieses Abschnitts nahm an, es sei noch der 07.09., und hielt eine neue
Migration für entbehrlich — falsch, die Sitzung hatte Mitternacht überschritten.)

**Zykluszeiten (gemessen 07.09.):** in-season limited/rare laufen täglich vollständig durch
(100 % in 24 h). Classic braucht ~4–5 Tage (41 % in 48 h) — dort schmiert die Umstellung über
mehrere Tage, was unkritisch ist, weil v3.5 bei classic praktisch nichts ändert.

**OFFEN:**
1. **Push und Deploy** (steht bei Jonas).
2. **UI:** Karten ohne FMV sauber anzeigen ("zu wenige Manager-Verkäufe" statt leerem Wert),
   besonders bei rare in-season.
3. **Nachkontrolle** in 3–4 Tagen per `accuracy_benchmark(3)`, zusammen mit der v3.4-Kontrolle.
4. Restbias +2,1 % als Kandidat für eine spätere Feinjustierung.

## ✅ FMV v3.4 DEPLOYED (07.09.2026)

**Aenderung:** effektive Halbwertszeit sinkt mit der Verkaufsdichte,
`hlEff = halfLife / (1 + nWindow / 5)` (Konstante `DENSITY_DIVISOR` in lib/fmv.mjs).
Bei 5 Verkaeufen im Fenster also die halbe, bei 10 ein Drittel der Grundhalbwertszeit.
Alles andere unveraendert; bei 1-2 Verkaeufen rechnet v3.4 identisch zu v3.3.

**Warum:** Die Stichprobenmessung vom 06.09. (docs/2026-09-06_SUPPLY_VS_ACCURACY.md)
zeigte bei den meistgehandelten Karten einen durchgehend positiven Bias (+7 bis +26 %),
also systematische Unterschaetzung genau dort, wo viel gehandelt wird.

**Backtest** (docs/2026-09-06_V34_BACKTEST.md, 11.917 Walk-Forward-Ziele, dieselbe
Zielmenge wie v3.3 und der avg5-Vergleich): Median gesamt 23,9 -> 23,2 %, **erstmals
besser als der Last-5-Schnitt** (23,7 %). Rare in-season 24,1 -> 22,3 %, Classic limited
22,4 -> 21,5 %, limited in-season 24,5 -> 24,4 %. Bias +1,9 %. Sprunghoehe (neu
mitgemessen) 5,5 % gegenueber 4,1 % bei v3.3, bleibt aber unter avg5 (6,1 %).
Staerkere Divisoren (3 oder 2) trafen minimal besser, sprangen deutlich mehr.

**Aenderungssperre:** `migrations/2026-09-07_fmv_v34_change_guard.sql` mit Cut
**08.09.** ausgefuehrt (dritte Schnittkante nach 22.08. und 26.08.). Der Cut liegt
bewusst NICHT auf dem Deploy-Tag: der 07.09.-Snapshot entstand um 05:30 UTC und ist
noch v3.3. Erste Fassung hatte 07.09. und sperrte den Chip sofort — korrigiert.
`market_move` liefert danach fuer p_days Tage leer, das ist gewollt.

**Nachkontrolle (offen):** in 3 bis 4 Tagen `accuracy_benchmark(3)` gegen die Werte
vom 06.09. halten (FMV in-season limited 21,1 %, rare 27,9 %, classic limited 28,3 %).
Der Backtest sagt eine Verbesserung voraus; nur die Live-Messung beweist sie.

## 🎯 LANGFRISTZIEL FMV (festgelegt von Jonas, 26.08.): den Last-5-Schnitt schlagen

Sorare Inside nutzt den ungewichteten Durchschnitt der letzten 5 Verkaeufe. Vergleich
auf 11.917 identischen Walk-Forward-Zielen (tools/analysen/2026-08-26_avg5-vergleich.mjs):
v3.3 ist praktisch gleichauf (gesamt ±23,9 vs ±23,7), gewinnt Rare (±24,1 vs ±25,1)
und Classic, verliert Limited/in_season knapp (±24,5 vs ±23,5). Unsere strukturellen
Vorteile: Bias ±2 % statt −4…−7 %, Ausreisser-Trimmen, Abdeckung ohne frische Sales.

**ZIEL: FMV schlaegt avg5 im Median in ALLEN Segmenten, bei |Bias| < 5 %.**
Messlatte: das Vergleichs-Skript nach jeder Formel-Aenderung neu laufen lassen
(gleiche Zielmenge = fairer Vergleich). **Stand 07.09.: v3.4 ist deployed** (Halbwertszeit sinkt mit der Verkaufsdichte).
Gesamt liegt FMV damit erstmals vor avg5 (23,2 vs 23,7 %), und in rare/in_season sowie
classic/limited deutlich. **Offen bleibt limited/in_season** (24,4 vs 23,5 %): dort half
kuerzere Gewichtung kaum. Naechster Ansatz dort ist die Verkaufsart (`deal_type`, seit
05.09. in Erfassung) — 79 % der Verkaeufe in diesem Segment sind Sorares eigene
Primaermarkt-Preise, kein Zweitmarkt (docs/2026-09-05_VERKAUFSARTEN_MESSUNG.md).

## FMV-Faktoren-Analyse (25.08.) — ✅ v3.3 DEPLOYED (25.08. abends)

**Deploy-Status:** Von Jonas freigegeben ("hau in die tasten"). lib/fmv.mjs ersetzt
(Commit `eba6fc7`, Randfaelle vor dem Push per Smoke-Test verifiziert: liquide
ungedeckelt, duenn/alt weiter gedeckelt, ohne Sales null, Floor zieht nie hoch),
Railway deployt automatisch; change_guard-Migration von Jonas ausgefuehrt
(Cut 26.08. korrekt: erster v3.3-Snapshot entsteht 26.08. 05:30). market_move
liefert erwartungsgemaess leer bis ~02.09. (leer statt falsch). **Nachkontrolle
~01.09.:** `select * from accuracy_benchmark(7);` — faellt der Bias im Segment
<2 EUR Richtung null, hat v3.3 live gehalten, was der Backtest verspricht.

Auftrag aus `Sorion_FMV_Faktoren_Analyst.json` abgearbeitet (Checkpoints 1–3 mit Jonas durchlaufen). Vollbericht **[FMV_FAKTOREN_ANALYSE.md](FMV_FAKTOREN_ANALYSE.md)** (INTERN — Formel-Zutaten!). Kurzfassung:

- **Datenlauf:** 800 Karten geschichtet (limited+rare), 11.917 Walk-Forward-Ziele aus Sorare-Verkaufssequenzen + fmv_accuracy-v3.2-Ära (n=19.226). Skript `tools/analysen/2026-08-25_factor-data.mjs` (nur lesend, anonym — kein Key-Verbrauch). Rohdaten in `tools/analysis-out/` (~80 MB, NICHT committen).
- **Hauptbefund:** v3.2 unterschaetzt Karten mit FMV <2 € um +23…+75 % (live gemessen); Ursache ist der IMMER aktive SELL_CAP 1,50 — gedeckelte Vorhersagen Bias +35…+71 pp, ungedeckelte ~0. **Score-Niveau, Einsatzquote, Liga und Club erklaeren nach Preisniveau-Kontrolle NICHTS Robustes** (waren Preis-Proxys; Details und p-Werte im Bericht). J1-Ausreisser (+221 % am 24.08.) = Update-Latenz beim Saison-Regimesprung, kein Formelfehler — FMV holte binnen 24 h auf.
- **v3.3-Vorschlag (Backtest-belegt):** Cap nur noch bei duenner ODER alter Sales-Basis (<3 Sales im Fenster oder juengster Sale aelter als halfLife). Walk-Forward 11.917 Ziele: Median 33,3→23,9 %, Bias +22,2→+1,7 %, ±20 % 34→44 %; je Rarity limited i.s. 33,3→24,5, classic 31,4→22,4, rare 35,7→24,1. Duenne Schichten bleiben per Design EXAKT v3.2 (BUG-010-Schutz unangetastet). Reproduzierbar offline: `node tools/analysen/2026-08-25_fmv-v33-backtest.mjs`.
- **Deploy (falls Jonas freigibt, Reihenfolge!):** (1) `migrations/2026-08-25_fmv_v33_change_guard.sql` — Cut-Datum auf den echten Deploy-Tag setzen, „ohne RLS" ausfuehren (zwei Schnittkanten: 22.08. + v3.3-Tag). (2) `tools/analysen/2026-08-25_fmv-v33-proposal.mjs` nach `lib/fmv.mjs` kopieren, pushen. (3) Werte liquider Karten steigen einmalig — kein Marktereignis; 7d-Chip ~7 Tage leer. (4) CUT in `tools/accuracy-briefing.mjs` nachziehen, nach ~1 Woche `accuracy_benchmark(7)` pruefen (Bias <2 € muss Richtung 0, avg10-Vergleich).
- **Bewusst NICHT umgesetzt:** Liga-/Club-/Score-Terme (kein Effekt), Momentum-Term (auf J1-Einzelereignis gefittet), Form-Faktor L5/L40 (p=0,059, nur ein Datensatz — bei mehr Live-Aera-Daten erneut pruefbar).

**Analyse 11.12.: Essence-Wert aus gecrafteten Nutzerkarten** ([2026-12-11_ESSENCE_WERT.md](2026-12-11_ESSENCE_WERT.md)).
`manager_cards.buy_type = 'SHARDS'` = gecraftet (12.835 Karten). Craft = Los, daher Erwartungswert (Mittelwert, nicht Median).
Euro je 1000 Essence am Craft-Tag, Saison 2026/27: Limited 4,31, Rare 13,92, Super Rare ~82 (duenn). Voller Craft = 3000 (Hinweis "Highest Tier" bewusst nicht gerechnet).
Faellt im Saisonverlauf (Limited Aug 5,75 -> Nov 1,29). Hinweis-Kosten fast egal (nur ~4 % der Crafts 4*/5*).
**✅ Live 12.12.: Essence-Kachel auf der Marktseite** (Limited 1,34 · Rare 4,79 · SR ~25 EUR je 1000). Korb 180 Tage, pg_cron
`essence_value_daily` 06:05 UTC, Tabelle `essence_value_daily`, Lese-RPC **`essence_market_value()`**. Aelter als 3 Tage = Kachel
zeigt Striche. Unter 50 Crafts oder 5 Managern kein Wert (Saisonwechsel), unter 200 "few crafts". legal.html 5b ergaenzt.
**✅ Live 12.12.: portfolio.html rechnet Essence-Verdienste jetzt ebenfalls mit `essence_market_value()`** (Rare 4,79 statt
73,53 EUR je 1000), gleich wie die Startseite. Die alte `essence_value()` (Craft_LOG) nutzt die Seite nicht mehr, sie bleibt fuer
den Lineup-Optimizer bestehen.
**✅ Live 12.12.: FMV v3.10 (BUG-069)**, Fantasie-Angebote zaehlen bei Rare/SR nicht mehr mit. **Nachkontrolle 13.12. nach
09:20 UTC:** Jalen Neal SR in-season ~3 EUR, MLS wieder im fuenfstelligen Bereich. **Um den 17.12.:** Rare/SR classic mit FMV
ueber 5x Verkaufsschnitt muss gegen 0 gehen. Wochen-Chip fuer Rare/SR bleibt bis ~21.12. (in-season) / ~24.12. (classic) leer.

## ⚠️ Offene Aktionen für Jonas

**🟡 19.11.: Railway-Rotation (SEC-008) weitgehend erledigt.** Service-Key, Sorare-API-Key und
CRON_SECRET am 19.11. getauscht. Offen: Gegenprobe Preisupdates 20.11. frueh, Sorare-Tokens
(`seed_tokens`) nicht neu hinterlegt, Ko-fi/Discord bewusst nicht rotiert. Details in INCIDENTS.md.
Urspruenglicher Eintrag:

**(22.10.) Railway-Einbruch, Schluessel rotieren (SEC-008)**
Railway meldet am 22.10., dass ein Dritter moeglicherweise Umgebungsvariablen abgerufen und
teils entschluesselt hat. Alles, was in Railway liegt, gilt als offengelegt: vor allem
`SUPABASE_SERVICE_KEY` (DB-Vollzugriff) und darueber Jonas' Sorare-Tokens aus `squad_tokens`
(Klartext, Service-Rolle umgeht RLS), ausserdem `CRON_SECRET`, `SORARE_APIKEY`,
`KOFI_VERIFICATION_TOKEN`, Discord-Webhook. Dienste laufen weiter (Preise 22.10. 04:59 UTC
aktuell), nur Builds sind gestoppt. **Vollstaendige Bewertung und die 7 Rotationsschritte in
der Reihenfolge, die keinen Ausfall erzeugt: [INCIDENTS.md](INCIDENTS.md) SEC-008.**
Reihenfolge kurz: neuen `sb_secret` anlegen, ueberall setzen, dann alten loeschen →
Sorare-Tokens neu seeden → `SORARE_APIKEY` → `CRON_SECRET` → Ko-fi und Discord →
Logs auf Missbrauch pruefen → Railway-Konto selbst absichern (`railway login` ist bereits
ungueltig).

**NEU 25.09. — Anmeldung nur mit Sorare: zwei Schritte fehlen, REIHENFOLGE beachten**
Ziel (Jonas): Konto anlegen und anmelden ausschliesslich ueber Sorare, ohne eigene Mailadresse.
Das Backend konnte das laengst (`sorare-oauth`, action `login`: legt bei Bedarf einen Auth-Nutzer
mit interner Platzhalter-Adresse `<slug>@sorare.craftlog.pro` an und gibt eine fertige Sitzung
zurueck). Es war nur nirgends angeboten.

1. **`npx supabase functions deploy sorare-oauth`** (aus `C:\craft-log`). Der Deploy wurde mir
   von der Berechtigungspruefung verweigert, die Aenderung liegt nur lokal. Sie fuegt die
   **Adoption** hinzu: Wer sich frueher per E-Mail angemeldet und Sorare verifiziert verknuepft
   hat (11 Konten), bekommt sein BESTEHENDES Konto, statt ein zweites, leeres ohne Pro-Stufe.
2. **Danach** `sorion-ui` pushen (Commit liegt lokal bereit): Knopf "Sign in with Sorare" im
   Profil und der Anmelde-Zweig auf der Rueckkehrseite.

Ohne Schritt 1 darf Schritt 2 NICHT raus. Bereits erledigt ist die Migration
`2026-09-25_sorare_login_mapping.sql` (Spalte `sorare_user_id` plus eindeutiger Index, damit eine
Umbenennung kein zweites Konto erzeugt, BUG-014).

**Danach zu testen (nur mit echtem Sorare-Login moeglich):** abgemeldet auf dem Handy anmelden,
dann mit einem Bestandskonto pruefen, dass Pro-Stufe und Portfolio erhalten bleiben.

**NEU 07.09. — Railway-Dienst "Rewards" anlegen** (Details im Abschnitt Team-Kosten):
1. Railway → Projekt *faithful-gentleness* → **New Service → GitHub Repo → R3HR/sorion-updater**
2. Settings → Config-as-code Pfad: **/railway-rewards.toml** (kein Root Directory setzen)
3. Variables setzen: **SUPABASE_URL**, **SUPABASE_SERVICE_KEY** (aus Club_Rosters kopieren)
   und **SORARE_APIKEY** (aus "Updater Limited" kopieren)
4. Deploy abwarten; Cron laeuft taeglich 09:00 UTC. Erster Lauf kann per Redeploy
   sofort ausgeloest werden.
   **STOLPERSTEIN (07.09. passiert):** Ohne gesetzten Config-as-code-Pfad faellt Railway auf
   `npm start` zurueck. Das Repo hat bewusst KEINEN echten Standard-Start — frueher zeigte
   es auf das geloeschte `update.mjs` und der Dienst stuerzte mit MODULE_NOT_FOUND ab, was
   die Ursache verschleierte. Seit 07.09. meldet `tools/no-start.mjs` stattdessen im Klartext,
   dass der Pfad fehlt. Merkmal im Log: "> node update.mjs" oder "Kein Startbefehl gesetzt"
   = Schritt 2 wurde vergessen.
5. Pruefen: Logs zeigen "Bereits erfasst: N Leaderboard-Wochen" und danach
   "Fertig: ... Zeilen". Ohne neuen Spieltag ist das nach Sekunden vorbei.

**NEU 07.09. — Railway-Dienst für super_rare fehlt** (Befund BUG-041): 5.225 Karten
`super_rare / in_season` haben seit rund 20 Tagen kein Update. `railway status` listet nur
die Cron-Jobs *Updater Limited* und *Update Rare*; ein SR-Dienst fehlt, obwohl
`railway-sr.toml` im Repo liegt und dieses Dokument (Abschnitt API-Kontingent) einen
*Updater SR* führt. Anlegen exakt wie oben, aber mit Config-as-code-Pfad **/railway-sr.toml**.
Noch offen: warum `super_rare / classic` trotzdem täglich frisch ist.


H. ✅ **Berlin-Zeit-Migration ausgefuehrt (06.09. 14:19 Berlin, per CLI durch Claude).** Verifiziert:
   alle 6 Auswertungs-Funktionen mit TimeZone=Europe/Berlin, Spalten-Default auf Berlin, 85 von
   1.731 Ereignis-Zeilen auf den richtigen Tag verschoben, 0 verbleibend. stats.html einmal neu laden.


G. ✅ **edge_cache-Migration ausgefuehrt (05.09. ~13:05 UTC).** Verifiziert: 1. Aufruf miss 1,75 s,
   danach hit ~0,3 s; 5 parallele Aufrufe alle hit 0,24 bis 0,32 s. accuracy.html haengt damit nicht
   mehr an der Live-RPC. Eine RPC je 10 Minuten statt einer je Besucher.


F. ✅ **Migration `2026-09-05_accuracy_deal_type.sql` ausgefuehrt (07.09., nachgeholt).**
   War seit 05.09. offen und ist mir durchgerutscht, als ich ab 06.09. Migrationen selbst
   per CLI ausfuehrte. Folge: `fmv_accuracy.deal_type` blieb zwei Tage lang unbeschrieben,
   6.704 Accuracy-Zeilen aus dieser Zeit haben keine Verkaufsart. Ab dem naechsten
   Updater-Lauf (16:00 UTC) wird sie geschrieben. Auswertung dann per `accuracy_by_deal(3)`.


E. **Zweiter Sorare-API-Key: NICHT nutzen (Pruefung der Sorare-Bedingungen 05.09.).**
   `sync-portfolio` kann technisch ueber `SORARE_APIKEY_2` rotieren, aber:
   - API Terms 2.1: Lizenz ist "non-transferable"; 3.2: Keys "must not share or disclose
     them to third parties". Ein Key aus einem FREMDEN Konto ist damit fuer beide Seiten
     ein Verstoss.
   - T&C 5.1 "Multiple Accounts": "You may not create more than one User account and/or
     manage the User account(s) of other Users (even if given explicit permission)".
     Ein EIGENES Zweitkonto ist selbst schon der Verstoss; 5.2 verbietet zudem das
     Zusammenwirken mehrerer Konten, um die Terms zu umgehen (hier: das Rate Limit aus 3.1).
   - Sanktion (API 5.1): Sperre des API-Zugangs, also aller Updater. T&C-Verstoss kann das
     Hauptkonto treffen. Nutzen (60 statt 30 neue Portfolios/min) steht in keinem Verhaeltnis.
   Einzig denkbarer sauberer Weg: pruefen, ob das EIGENE Konto unter sorare.com/settings/developer
   mehrere Keys ausgeben darf (README: "generate an extra API Key") und ob das Limit je Key gilt.
   Selbst dann Grauzone zu 3.1. Empfehlung: bei einem Key bleiben; bei Bedarf Sorare um ein
   hoeheres Limit bitten. Der Code bleibt drin, ist ohne gesetzte Variable wirkungslos.
   Nebenbefund API 2.3: kommerzielle Nutzung erlaubt, Vorabgenehmigung nur fuer Sublizenz/
   Weiterverkauf/Verteilung der API-Inhalte. Sorion (kostenlos, Spenden) faellt nicht darunter.


D. ✅ **Discord-Service LIVE (04.09., Ko-fi-Test erfolgreich):** Railway-Service
   `sorion-discord`, Domain `sorion-discord-production.up.railway.app`, Webhook
   `/kofi` bei Ko-fi eingetragen, Token + Discord-Webhook ("Penny") als Railway-Variablen.
   Offen (optional): Migration `2026-09-04_kofi_events.sql` ausfuehren + `SUPABASE_URL`/
   `SUPABASE_SERVICE_KEY` am Service setzen → Dedup ueberlebt Neustarts, Footer-Zaehler moeglich.
   Empfohlen: Webhook-URL und Ko-fi-Token neu erzeugen (standen im Chat), dann Variablen aktualisieren.


0. **price_history-Lockdown — ✅ ERLEDIGT (27.07.):** Bulk-Abgriff geschlossen. Nötig war die Korrektur-Migration `migrations/2026-07-27_price_history_lockdown_FIX.sql` (`revoke select from anon,authenticated` + alle Policies droppen — `enable RLS` allein hatte nicht gereicht). Live verifiziert: direkter `price_history`-Zugriff per publishable Key → 401 „permission denied"; RPC `player_history` liefert weiter spielergenau; `card_prices` bleibt öffentlich lesbar. (Ökosystem-BUGS BUG-012.)
0c. ✅ **Deploy-Crash behoben (28.07.):** Index `card_prices(scarcity,updated_at)` eingespielt + verifiziert (limited-Query 3,28 s → <1 s), Code-Resilienz deployed. BUG-012 geschlossen.
0d. ✅ **ERLEDIGT (30.07.) — Avg-FMV-Bewegung auf echten Vollmarkt umgestellt.** Eingespielt: `2026-07-30_market_daily_v3.sql` + Nachtrag `..._v3b_basket.sql`. **Live verifiziert:** `market_move` antwortet in 0,29 s; Snapshot-Werte deckungsgleich mit der UI (4,5181 € ↔ angezeigt „€4.52", Rare 14,7322 € ↔ „€14.73"); n über die Tage stabil (6.217 heute vs. 5.532 vor 7 Tagen); Werte plausibel: In-Season Limited +53,0 %, Rare +56,1 %, Classic Limited −0,4 %, Classic Rare −6,5 %. **Einordnung:** Der große In-Season-Anstieg ist überwiegend ein **Zusammensetzungs-Effekt** des Saisonflips (billige Karten ohne Sales verlieren ihren FMV und fallen aus der Bewertung; Median Limited nur 1,51 € bei Avg 4,52 €) — Classic ist das nüchterne Marktsignal. Optionaler Folgeschritt: Chip auf Median umstellen (ab 31.07. für alle neuen Tage verfügbar, in der Auffüllung nicht rekonstruierbar). Ab jetzt schreibt der Harvester täglich 05:30 den Snapshot; `market_daily` ist zugleich die Basis für die geplante 30-Tage-Marktbewegung.
   <details><summary>Details der Umstellung (Historie unten)</summary>
   Migration v3/v3b: Vorgabe Jonas: „realer Wert, keine Stichproben, tagesaktuell". Umsetzung: neue Mini-Tabelle `market_daily` + `snapshot_market_daily()` schreibt 1×/Tag den **Vollmarkt**-Avg/Median aus `card_prices` (das ist die Basis der angezeigten Zahl); Harvester ruft sie täglich 05:30 auf (Code deployed); `market_move` liest nur noch Snapshots → Vollmarkt vs. Vollmarkt, instant, und verweigert die Aussage, wenn die Stichprobengrößen um >25 % abweichen. Die Migration füllt zusätzlich die letzten 14 Tage per Carry-Forward auf (letzter bekannter Preis je Spieler ≤ Tag), damit der Chip sofort statt erst in einer Woche funktioniert. Verifikation: `select day,scarcity,eligibility,avg_fmv,n from market_daily order by day desc limit 12;` + RPC-Test (in der Datei dokumentiert). Historie der Fehlversuche unten.
   **Warum es zwei Fehlversuche gab (Lektion):**

   (a) Ursprünglich zeigte der Chip den **Median der Einzelkarten-7d-Änderungen** → ein anderer Wert als der angezeigte Durchschnitt (Avg 2,22→4,52 €, Chip −1,4 %; Rare konstant 0,0 %) → wirkte „random" (Dev-Feedback 30.07.).
   (b) 1. Versuch `market_avg_history` (Tagesdurchschnitte aus `price_history`) war **ebenfalls falsch, mit Echtdaten belegt:** n schwankte 537…5102, „Tagesdurchschnitt" sprang 6,38…25,96 € — man vergleicht rotierende Stichproben. Dazu Timeout bei `limited`.
   (c) 2. Versuch `market_move` v2 (gepaarter Korb aus `price_history`) war rechnerisch valide, aber immer noch nicht der von Jonas gewünschte **reale Vollmarkt-Wert**.
   (d) **v3 (final):** Vollmarkt-Snapshot aus `card_prices` → `market_daily`.
   **Lektion:** `price_history` ist ein **Änderungs-Log** (Zeile nur bei Updater-Berührung), NICHT ein Tages-Snapshot des Markts. Für Marktaggregate immer `card_prices` als Vollbestand nehmen und Snapshots davon persistieren. Aggregat-Kennzahlen vor dem Ausliefern gegen Echtdaten plausibilisieren. Eine dritte Naht lag in der Auffüllung selbst (unterschiedliche Grundgesamtheit) → v3b vereinheitlicht den Korb.
   </details>

   Zusätzlich am 30.07. erledigt (live): Tabellen-Header 9→11 px + helleres Lila (Dev-Feedback „too small"), Footer der Marktseite englisch, 8 deutsche Portfolio-Sortier-Tooltips englisch. Die Avg-Boxen zeigen den Chip nur, wenn vergleichbare Snapshots existieren — sonst bewusst leer (leer statt falsch).
0e. ✅ **ERLEDIGT (30.–31.07.) — eigenes Analytics statt Plausible:** Plausible-Abo ist abgelaufen, Ersatz gebaut (Vorgabe Jonas: keine laufenden Kosten). Tabelle `analytics_events` + Auswertungs-RPCs mit **Admin-Gate** (`is_analytics_admin()`, prüft die JWT-E-Mail — Admin-Liste dort pflegen). Edge Function `track` ist deployed, Tracking-Snippet auf allen Sorion- UND CraftLog-Seiten live (vorher lief Plausible auf Sorion nur auf der Startseite!). **Bis die Migration läuft, werden keine Daten gespeichert** (Beacon antwortet 500). Verifiziert 30.07.: Beacon → 200 (Daten fließen), `analytics_events` per publishable Key → 401 permission denied, Müll-Event → 400, Bot → ignoriert. **Nachtrag `2026-07-30_analytics_hardening.sql` eingespielt + verifiziert:** Die RPCs waren ohne Login noch aufrufbar (leere Antwort, HTTP 200), weil Postgres EXECUTE automatisch an PUBLIC vergibt und `revoke from anon` das nicht entfernt (gleiche Fehlerklasse wie beim price_history-Lockdown; Daten waren durch den Admin-Gate nie exponiert). Danach live geprueft: alle 4 Auswertungs-RPCs ohne Login → **401**, Beacon weiterhin 200, `market_move` unbeeintraechtigt. **Admin-Mail korrigiert** auf `jonas.rehr@outlook.de` (Migration `2026-07-30_analytics_admin_email.sql`).
   - **Dashboard:** `UI/stats.html` — bewusst NICHT im öffentlichen Repo (steht in `sorion-ui/.gitignore`).
     **Aufruf seit 05.09.: https://sorion-discord-production.up.railway.app/stats** (Lesezeichen). Der
     Railway-Service `sorion-discord` liefert die Seite unter `/stats` aus (Route in
     `services/discord/server.mjs`, Kopie in `services/discord/static/`). Nach Aenderungen an
     `UI/stats.html`: `node tools/build-stats-page.mjs` und `railway up services/discord --service
     sorion-discord --path-as-root`. NICHT mehr als file:// oeffnen: Chrome speichert dort keine
     Passwoerter, der Sitzungsspeicher ist unzuverlaessig (Ursache des staendigen Neu-Anmeldens).
     Supabase-Functions scheiden aus: der Gateway erzwingt fuer HTML `text/plain` (gemessen 05.09.).
     Die Seite erneuert das Zugangstoken jetzt selbst (ensureSession) und ist ein echtes <form>,
     damit Passwort-Manager greifen. Login mit dem Supabase-Konto (jonas.rehr@outlook.de). Zeigt Besucher/Aufrufe, Verteilung über die Seiten, Feature-Nutzung, Herkunft/Land/Gerät.
   - **Events (Monetarisierungs-Nachweis):** manager_search, portfolio_view, card_detail, elig_toggle, scarcity_switch, signup_done, login_done. Neue Events müssen in die Whitelist in `supabase/functions/track/index.ts` — sonst 400.
   - **Datenschutz:** keine Cookies, kein Dritt-Dienst; IP + User-Agent gehen nur flüchtig in einen täglich rotierenden Hash ein und werden nicht gespeichert; Aufbewahrung 400 Tage (`analytics_prune()`). Die `legal.html` beider Produkte wurde umgeschrieben (Plausible-Abschnitt raus, eigene Reichweitenmessung beschrieben).
   - **Warum die Function bewusst ohne Auth-Gate läuft** (`verify_jwt = false`, dokumentiert in `supabase/config.toml`): ein Beacon muss von jedem Besucher absendbar sein — wie bei jedem Analytics-Anbieter. Schutz: strikte Whitelists für site/path/event, Längenlimits, CORS auf die eigenen Domains, Bot-Filter; die Function liest nichts und gibt nur `{ok}` zurück.
0f. ✅ **ERLEDIGT (31.07.) — Filter, Liga-Ranking, Kader-Abgleich.** Migrationen `2026-07-30_position_and_league.sql` eingespielt; Railway-Service „Club Rosters" von Jonas angelegt und erstmals manuell gelaufen. Alle UI-Aenderungen im lokalen Browser klick-getestet (siehe BUGS.md BUG-013 — drei Fehler, die nur im Browser sichtbar waren).
   **Wiedervorlage 01.09.:** `railway-rosters.toml` auf woechentlich (`0 4 * * 1`) umstellen, im Januar-Transferfenster zurueck auf taeglich.
0g. ✅ **ERLEDIGT (01.08.) — Gespeicherte Portfolios statt Live-Abruf.** Ziel: API-Verbrauch senken, BEVOR ein zweiter Sorare-Key beantragt wird. Heute kostet jeder Portfolio-Aufruf 6–16 Sorare-Anfragen; kuenftig kommt die Anzeige aus der DB (0 Anfragen), geholt wird nur beim Sync.
   **Fertig:** Migration `migrations/2026-08-01_manager_portfolios.sql` (Tabellen `manager_sync`/`manager_cards`/`manager_trades`, oeffentlich lesbar, Schreiben nur per Service-Key, plus `purge_manager_data()` fuer die Kontoloeschung) + Edge Function **`sync-portfolio`** deployed. Schutz verifiziert: ungueltiger Slug 400, `force` ohne Login 403.
   **Kernidee:** Die Sperre haengt am MANAGER-SLUG, nicht am Betrachter — ein Manager wird hoechstens 1x/24 h von Sorare geholt, egal wie viele (auch anonyme) Leute ihn ansehen. Eigener Sync-Knopf: `force` mit 10-Minuten-Cooldown, nur fuer den eingeloggten Besitzer des Slugs (Abgleich gegen `profiles.sorare_slug`).
   **Live verifiziert (01.08.):** Erster Sync jr3hr = 267 Karten + 9 Trades in 2,3 s; zweiter Aufruf sofort danach blockiert (`skipped: fresh`, next in 1440 min); Schreibversuch von aussen -> RLS 42501; Portfolio-Aufruf danach mit **0 Sorare-Requests** (Browser-Netzwerkpanel), Werte identisch zum frueheren Live-Abruf. Trade History liest ebenfalls aus `manager_trades`.
   **Bug beim Umbau gefunden und behoben:** `updateStats()` lief vor `loadFMV()` -> Wert und P&L blieben leer; jetzt wird nach dem FMV-Nachladen neu gerendert.
   **NOCH OFFEN:** (a) `delete-account` um `purge_manager_data` ergaenzen, DSGVO-Export um manager_cards/-trades erweitern, legal.html anpassen. (b) Eigenes Portfolio hinter Login legen (aktuell weiterhin per Slug offen). (c) Erst danach zweiten Sorare-Key beantragen — Frage an Sorare: gilt 200/min pro Key oder pro Account?
0h. ✅ **ERLEDIGT (01.08.) — Sorare-Verknuepfung, von Jonas getestet:** Der Sorare-Login ist bei Sorion KEIN eigener Kontotyp, sondern der Nachweis fuer den Manager-Slug. Grund (Entscheidung Jonas): ein spaeteres Premium-Modell braucht EINE Konto-Identitaet, sonst zahlt jemand auf Konto A und nutzt Konto B. Der CraftLog-Login legt dagegen Konten unter `<slug>@sorare.craftlog.pro` an — genau dieses Zweitkonto wollen wir bei Sorion nicht.
   Umgesetzt: Action `link_sorare` in `sorare-oauth` (prueft Sorion-JWT UND Sorare-Token, 409 wenn der Slug schon einem anderen Konto verifiziert gehoert), `sorion.pro/auth/callback` angelegt, profile.html zeigt den Verbindungsstatus und sperrt das Slug-Textfeld bei verifizierter Verbindung (vorher konnte jeder jeden fremden Slug eintragen). Schutz getestet: ohne access_token 400, ohne Sorion-Login 401.
   **Testergebnis Jonas (01.08.): Verknuepfung funktioniert.** Damit ist geklaert: `sorion.pro/auth/callback` ist in der BESTEHENDEN OAuth-App registriert (Client-ID `JwRtoOAB…`) — **eine neue App ist NICHT noetig**, die Antragsmail enthielt beide Callback-URLs. Ebenfalls bestaetigt: Sync-Knopf laeuft und die 10-Minuten-Pause greift.
   Merke fuer kuenftige Pruefungen: Ob eine redirect_uri registriert ist, laesst sich NICHT von aussen testen — Sorare liefert fuer jede Variante dieselbe SPA-Huelle (alle Testvarianten exakt 20.058 Byte). Nur der echte Klick zeigt es.
1. ✅ **ERLEDIGT (21.08.):** Impressum vollstaendig — Betreiberangaben + Hosting/Region auf BEIDEN Seiten eingetragen. **Der letzte Launch-Blocker ist damit gefallen.**
2. SQL-Bereinigung BUG-011 ausführen (Session 26.07.: konservierte Alt-FMVs nullen) — falls noch nicht geschehen
3. ✅ **ERLEDIGT (04.09.):** `SORARE_APIKEY` ist als Supabase-Secret gesetzt (aus Railway durchgereicht, Wert nie angezeigt). Genutzt von der neuen Edge Function **`so5-results`** (C:\craft-log\supabaseunctions\so5-results\, verify_jwt=false in config.toml, deployed): Proxy fuer die GW-Historie — Modus 1 ohne fixture = letzte 8 Fixtures (previous-Kette ab `so5Fixture(type:LIVE_OR_PAST)`; allSo5Fixtures kann kein 'letzte N vergangene'), Modus 2 mit manager+fixture = kompakte Ergebnisse (Lineups, Raenge, typisierte Rewards). Schutz: CORS (sorion.pro + localhost:8123 fuer Tests), Slug-Whitelist, Memory-Cache + Cache-Control. ACHTUNG: Functions-Ordner ist KEIN Git-Repo — Aenderungen nur auf Platte + deployed.
4. ~~Neue Sorare-OAuth-App beantragen~~ — **erledigt sich (01.08.):** Die bestehende App deckt beide Domains ab (live getestet). Offen bleibt nur die Secret-Hygiene, falls die App tatsaechlich auf einem fremden Account liegt.
6. 🔴 **NEU (25.08.) — zwei Migrationen ausfuehren** (SQL-Editor, „ohne RLS", in dieser Reihenfolge):
   (a) `2026-08-25_facets_club_league.sql` — BUG-025/Filter-Umbau: Club-Facetten bekommen ihre Liga, Club-Suche nach Liga-Wahl vorgefiltert.
   (b) `2026-08-25_player_nation.sql` — neue Spalte `player_nation` (Nationalitaet des Spielers, NICHT Liga-Land) + Facetten-Set 'nation' + Teilindex. Ersetzt die Facetten-MV erneut — (b) allein genuegt daher auch, falls (a) uebersprungen wurde. ✅ beide am 25.08. ausgefuehrt.
   (c) `2026-08-25_age_and_gameplay_tier.sql` — Spalten `player_age` (Sorare age-Feld, wird bei jeder Beruehrung frisch geschrieben — Jonas wollte bewusst KEIN Geburtsdatum) und `gameplay_tier` (GOAT/STAR/IMPACT/ROSTER/DNP — Sterne-Klassifizierung des SPIELERS; nicht verwechseln mit der tier-Spalte = CardQuality T0-T5 aus dem Seed, die kein Skript mehr schreibt). UI: FMV-Doppelslider (sofort aktiv, logarithmisch), Alters-Doppelslider und Tier-Dropdown erscheinen von selbst, sobald die Spalten befuellt sind.
   Danach einmal `select public.refresh_market_aggregates();`. Anschliessend beide Repos pushen (sorion-ui + sorion-updater; Updater-Fix + Nation-Befuellung werden erst mit dem Railway-Deploy wirksam!). Das neue UI faellt ohne Migration/Daten sauber zurueck (Club-Liste ungefiltert, Nation-Knopf verborgen bis ≥100 Karten Nation tragen); Nation fuellt sich In-Season in ~1 Tag, Classic in ~3-4 Tagen.
   **Nachtrag 25.08. abends:** Alle drei Migrationen ausgefuehrt, beide Repos deployt, Erstbefuellung per `tools/backfill-player-meta.mjs` erledigt (7.847 Spieler). Liga-Menue auf **Sorares Marktplatz-Struktur** umgebaut (Quelle `so5.so5Competitions`): benannte Top-Wettbewerbe, Gruppen Champion/Contender (Kopf-Klick filtert die ganze Gruppe per or-Baum aus (Name,Land)-Paaren), Under 23 (setzt den Alters-Slider), Rest of the World nach Kartenzahl absteigend. Liga-Klicks filtern alle NAMENS-ALIASSE zugleich (Sorare-Umbenennungen: MLS/Major League Soccer, HNL/SuperSport HNL ...) — Aliastabelle im UI-Code (SORARE_TOP/SORARE_GROUPS), bei kuenftigen Umbenennungen dort ergaenzen. Noch offen: einmal `refresh_market_aggregates` NACH dem Backfill, damit das Nation-Dropdown erscheint.
5. ✅ **Dubletten `limited/rare/sr/` entfernt (28.07.):** Per Railway Settings→Build bestätigt, dass alle 3 Services (Update Limited/Rare/SR) aus dem Repo-Root via `/railway-<s>.toml` bauen (keine Root Directory gesetzt). Ordner per `git rm -r` gelöscht → `update-scarcity.mjs`/`lib/fmv.mjs` existieren nur noch einmal (Root). Keine 4-fach-Sync mehr.

## 📣 Soft Launch r/Sorare, Sa 05.09.2026 (Fazit, 22:11 UTC)

**Post:** "I built a free Sorare value tracker", 11:20 lokal (Entscheidung Jonas: Samstag statt
Montag, F2P-Set am Di). Nach 12 h: 796 Ansichten, 9 Upvotes (100 %), 1 Kommentar, Platz 2 des
Tages (zeitweise Platz 1). **0 fremde Kommentare** (der eine gezaehlte war Jonas' eigener CTA).
Laender: GB 19 %, DE 11 %, US 9 %.

**Unsere Seite (Tag):** 111 Pageviews, **47 Besucher** (Vortag 35 / 6, also 8x Besucher).
Klickrate Reddit -> Seite ~6 % (Werbeblocker untertreiben). Seiten: Start 53, **Profil 26**,
Accuracy 16, Portfolio 16. Ereignisse: 19 Manager-Suchen, 15 Portfolio-Ansichten, 12 Karten-
Details, **7x Top Earners**, 3 Support-Klicks, 2 Discord-Beitritte. **2 neue Konten**, beide mit
Sorare-Portfolio verknuepft (cmarshhh, tomneg). Ko-fi: 0 Spenden.

**Technik:** null Fehler, null Sync-Fehler, alle Antworten unter 1 s, Sorare-Kontingent nie
kritisch. Zwei Fixes am Tag selbst: morgens BUG-036 (Erstaufruf-Wettlauf/429, vor dem Post),
mittags Cache-Function fuer accuracy_benchmark (edge_cache), nachdem die RPC zweimal ins
3-s-Limit lief. Monitor: tools/monitor-launch.mjs.

**Bewertung:** Soft Launch hat genau das geliefert, was er sollte: echter Traffic ohne Flut,
Technik bewiesen, erste Konversionen. Schwach: Engagement (0 fremde Kommentare in 12 h, auch
nicht auf den CTA; eine Tool-Vorstellung wird zur Kenntnis genommen, nicht diskutiert. Kommentare
entstehen bei Meinung, Geschichte, Fehlern -> Lern-Artikel ist die Korrektur, nicht nur die naechste Idee) und Reichweite (Samstag = Spieltage;
~800 Ansichten fuer Platz 1-2 zeigen die Wochenendgroesse des Subreddits).

**Konsequenzen:** Kein Montag-Post (waere Repost). Naechster Post = Fehler-/Lern-Artikel in
1-2 Wochen, werktags 15:00, mit offener Frage am Ende. Discord-Communities mit Tools-Kanal
als kostenlose Reichweite. Beobachten: kommen die 2 neuen Konten wieder (analytics_retention)?
Tracking-Bug BUG-037 (Ereignisse bei Klick statt Erfolg) behoben; Zahlen bis 05.09. leicht zu hoch.

## Roadmap → Launch (Plan: Saisonstart + ~3 Tage stabil)

**Lasttest 05.09. (vor Reddit):** Erstaufruf-Wettlauf und fehlende 429-Behandlung in
`sync-portfolio` gefunden und behoben (BUG-036). Danach: 6 parallele Erstaufrufe ->
1 Sorare-Fetch, 0 Fehler; Cache-Pfad ~170 ms. Statische Seite kann nicht crashen; der
einzige Engpass ist das Sorare-Kontingent bei vielen NEUEN Slugs pro Minute (~30/min
mit einem Key, ~60/min mit zwei). Reddit-Post geplant Mo 08.09. 15:00 (docs/reddit/).


| Schritt | Status |
|---|---|
| Betrieb stabilisieren, Accuracy-Zahlen täglich prüfen (Bias!) | 🔄 läuft |
| Season-Flip überstehen (ligaweise im Gang) | 🔄 läuft |
| Impressum | ✅ 21.08. |
| Watchlist mit Zielpreisen (Stufe 2; Tabelle existiert) | ⬜ nächstes Feature |
| OG-Tags/Favicon + Erstbesucher-Erklärtext | ⬜ Launch-Kosmetik |
| Mobile-Durchgang | ⬜ vor Launch |
| Notifications (Stufe 3, braucht OAuth-App) | ⬜ nach Launch |
| 30d-Marktbewegung ergänzen | ⬜ ab ~20.08. (History reicht dann) |

## 💎 PRO-FEATURES — vollstaendige Referenz (Stand 06.09.2026)

Alles zu Bezahl-Features an EINER Stelle. Wer ein neues Bezahl-Feature baut, liest zuerst
die Checkliste weiter unten.

### Was ist heute kostenpflichtig?

| Feature-Key | Was | Stufe | Wo |
|---|---|---|---|
| `leaderboard_cash` | Cash-Punkteschwelle, Cash-Team-Kosten UND Top-Verdiener nach Cash (RPC `top_earners`, seit 02.10.) auf der Leaderboards-Seite | `pro` | rewards.html |
| `portfolio_earnings` | "Earned in lineups": Gesamt-Kachel UND Ertrag je Karte im Modal | `pro` | portfolio.html |

Frei bleiben dort bewusst: Essence-Schwelle, Essence-Team-Kosten, bezahlte Raenge, Top-Score,
Lineup-Zahlen. Grund: Die Seite muss ohne Konto genug zeigen, um ueberhaupt zu ueberzeugen.

### Grundregel (gilt fuer JEDES Bezahl-Feature)

**Ein CSS-Blur ist KEIN Schutz.** Wer F12 drueckt oder die REST-Adresse aufruft, liest den
Wert im Klartext. Der Wert darf den Server gar nicht erst verlassen. Deshalb immer:
Tabelle sperren -> gefilterte RPC ausliefern -> im Frontend nur einen Platzhalter blurren.
Verifiziert am 06.09.: `cash_score` steht bei Nicht-Pro auch im Browser-Speicher auf `null`.

### Datenmodell (Migration `2026-09-06_user_tiers_feature_access.sql`)

- **`user_tiers`** — je Konto ein Schalter pro Ko-fi-Stufe: `supporter` (0,50 EUR),
  `pro` (5,00), `vip` (25,00). Dazu:
  - `valid_until` (NULL = unbefristet) — verhindert, dass ein gekuendigtes Abo ewig gilt.
  - `creator` — Betreiber-Zugang (siehe unten), unabhaengig von den Stufen.
  - `source` — manual | kofi | key | code.
  RLS: jeder liest NUR die eigene Zeile; es gibt KEINE Schreib-Policy (nur Service-Key
  und die Funktionen unten schreiben).
- **`feature_access`** — Feature -> Mindeststufe (`free | supporter | pro | vip`).
  Oeffentlich lesbar, damit die UI weiss, was gefordert ist. **Ein Feature laesst sich hier
  OHNE Deploy verschieben oder freigeben:**
  `update feature_access set min_tier = 'free' where feature_key = 'leaderboard_cash';`
- **`app_secrets`** — nur der SHA-256-Hash des Creator-Schluessels. Kein anon/authenticated.
- **`redeem_codes`** — Gutschein-Codes: nur Hash, Stufe, Laufzeit (Monate), `max_uses`,
  `used_count`, Ablaufdatum. Kein anon/authenticated.

### Die einzige Entscheidungsstelle

`has_feature(key)` beantwortet "darf dieser Nutzer das?" — Rangfolge vip > pro > supporter
ueber `tier_rank()` / `my_tier_rank()`, abgelaufene Stufen zaehlen nicht, unbekanntes Feature
= gesperrt (**fail closed**, ein Tippfehler verschenkt kein Bezahl-Feature).
**Diese Logik NIE an anderer Stelle nachbauen** — Lehre aus BUG-022/023/024, wo dieselbe
Regel dreifach implementiert war und dreimal unterschiedlich falsch.

### Stufe vergeben — drei Wege

1. **SQL-Editor (manuell, heute der Normalfall):**
   `select set_user_tier('mail@example.com', 'pro');`
   aus: `select set_user_tier('mail@example.com', 'pro', false);`
   befristet: `select set_user_tier('mail@example.com', 'pro', true, '2026-12-31');`
2. **Gutschein-Code (fuer Unterstuetzer, schliesst die Ko-fi-Luecke):**
   Anlegen nur im SQL-Editor:
   `select create_redeem_code('SORION-PRO-7QX2', 'pro', 1);`
   mehrfach nutzbar: `select create_redeem_code('LAUNCH25', 'supporter', 3, 25);`
   Eingeloest wird im **Profil unter "Gutschein einloesen"**. Eine laufende Stufe wird
   VERLAENGERT, nicht ueberschrieben. **Damit braucht die Ko-fi-Anbindung keine E-Mail** —
   der Code kommt in die Ko-fi-Dankesnachricht; die Datenschutz-Entscheidung vom 04.09.
   (keine Mail speichern) bleibt unangetastet.
3. **Creator-Schalter im Profil** (nur Betreiber, zum Testen) — siehe naechster Punkt.

**Oeffentliche Aktions-Codes (z. B. Discord), Stand 07.09.:**
Ein Code kann breit gestreut werden, weil zwei Grenzen greifen: `max_uses` (wie oft
insgesamt) und `expires_at` (bis wann einloesbar). Dazu seit 07.09. die Regel
**einmal je Konto** (`redeem_log`, Migration `2026-09-07_redeem_log.sql`) — vorher haette
EIN Konto denselben Code mehrfach einloesen und die Laufzeit jedes Mal verlaengern koennen.
Beispiel fuer einen Discord-Code, 1 Monat Pro, 50 Einloesungen, gueltig bis 07.10.:
`select create_redeem_code('SORION-PRO-DISCORD', 'pro', 1, 50, '2026-10-07', 'Discord Launch');`
Nutzung pruefen: `select * from redeem_stats();`
**Monatliche Discord-Codes:** Oktober (bis 10.11., 3 von 50 genutzt), November `SORION-PRO-NOV26` (angelegt 12.11., bis 12.12.). (Codes stehen nur als Hash in der DB —
die **Notiz** beim Anlegen ist die Wiedererkennung).

### Creator-Zugang (Testen der Bezahl-Features)

Zweck: Jonas schaltet die Stufen an seinem eigenen Konto an und aus, um beide Ansichten zu
pruefen. Zwei Wege hinein, beide serverseitig geprueft:
- fest hinterlegter Betreiber: `is_analytics_admin()` (E-Mail `jonas.rehr@outlook.de`), oder
- **Schluessel** aus dem Passwort-Manager, eingegeben im **Gutschein-Feld** (bewusst getarnt,
  Wunsch Jonas). `redeem_code()` prueft zuerst den Creator-Schluessel, dann die Gutscheine.
  Einmalig setzen (nur SQL-Editor): `select set_creator_key('...mind. 24 Zeichen...');`
  In der DB liegt nur der Hash. Gesetzt am 06.09. (57 Zeichen).
  `lock_creator()` gibt den Zugang samt Stufen wieder ab.
- Danach erscheint im Profil die Karte **"Creator-Schalter"** mit je einem Knopf pro Stufe.
  `set_my_tier(tier, on)` ist doppelt gesperrt: Betreiber ODER Creator-Konto, UND es fasst
  ausschliesslich die eigene Zeile an.

### Checkliste fuer ein NEUES Bezahl-Feature

1. Feature-Key in `feature_access` eintragen (`insert ... on conflict do nothing`).
2. Datenquelle sperren: `revoke select` auf der Tabelle, RLS-Policy entfernen.
3. RPC bauen, die den Wert nur bei `has_feature('<key>')` liefert, sonst `null`, plus ein
   `*_locked`-Flag fuer die Anzeige. **`round(x::numeric, 2)`** nicht vergessen.
4. Aendert sich der Rueckgabetyp einer bestehenden RPC: `drop function` davor (42P13).
5. Frontend: Platzhalter blurren (NIE den echten Wert), Upsell-Hinweis, Ko-fi-Link.
6. **Alle Client-Pfade auf 401 pruefen** (siehe Falle unten).
7. Von aussen verifizieren (Rezept unten), erst dann als fertig melden.

### Fallen (alle real aufgetreten)

- **Abgelaufene Sitzung leerte die Seite (06.09., gefixt):** Nach dem Sperren der Tabelle
  schickte die Leaderboards-Seite ein abgelaufenes Token, bekam 401, und der Rueckfall griff
  auf die inzwischen gesperrte Tabelle zu -> gar keine Anzeige. Anonyme Besucher waren nie
  betroffen, deshalb fiel es beim Test nicht auf. **Regel: Wer eine Tabelle sperrt, muss
  JEDEN Client-Pfad durchgehen, der sie bisher las** — und eingeloggte Nutzer separat testen.
  Loesung: Token erneuern (`grant_type=refresh_token`), sonst anonym erneut anfragen und die
  freie Ansicht zeigen statt nichts.
- **42P13** bei geaendertem RPC-Rueckgabetyp -> `drop function` davor.
- **42883** `round(double precision, int)` gibt es nicht -> `round(x::numeric, 2)`.

### Verifikation (von aussen, ohne Login)

```
curl ".../rest/v1/reward_thresholds?select=cash_score&limit=1" -H "apikey: <anon>"   # 401
curl -X POST ".../rest/v1/rpc/leaderboard_thresholds" -H "apikey: <anon>" -d '{}'    # cash_score null, cash_locked true
curl -X POST ".../rest/v1/rpc/has_feature" -d '{"p_feature":"leaderboard_cash"}'     # false
curl -X POST ".../rest/v1/rpc/set_user_tier" ... / set_my_tier / redeem_code / set_creator_key   # alle 401
```
Stand 06.09.: alle Punkte geprueft und bestanden.

### `portfolio_earnings` (08.09.2026) — was die Sperre kann und was nicht

Migration `2026-09-08_portfolio_earnings_pro.sql`. Betroffen sind die zwei Kästen in
portfolio.html: die Statistik-Kachel mit der Gesamtsumme und der Block "EARNED IN LINEUPS"
im Karten-Modal.

- **Tor:** `so5_earnings_by_card(p_manager)` liefert ohne `has_feature('portfolio_earnings')`
  **keine Zeilen** (Rueckgabetyp unveraendert, deshalb kein 42P13).
- **Tabellen gesperrt:** `so5_card_earnings` und `so5_lineups` — Policies entfernt, `select`
  fuer anon/authenticated entzogen. Die Edge Function `so5-results` nutzt den Service-Key
  und ist NICHT betroffen; die Gameweek-Seite laeuft unveraendert weiter (am 08.09. geprueft).
- **`so5_known_fixtures` bleibt offen:** nennt nur erfasste Spieltage, keine Betraege.
- **Frontend:** `rpcAuth()` schickt ein gueltiges Sitzungs-Token und erneuert es notfalls.
  **Ohne das saehe ein zahlendes Pro-Konto nichts**, weil `has_feature()` ohne Anmeldung
  immer false ist — `rpcJson()` hatte nie ein Token geschickt. Bei gesperrtem Zugang laedt
  die Seite die Spieltage gar nicht erst nach (spart ~100 Aufrufe am API-Kontingent).

**Ehrliche Grenze, bitte kennen:** Geschützt ist die fertige Lebenszeit-Auswertung, nicht
das Rohmaterial. Die Gewinne je Spieler einer EINZELNEN Aufstellung bleiben über
`so5-results` frei, weil die Gameweek-Seite genau das anzeigt. Wer alle ~119 Spieltage
einzeln abruft, kann die Summe selbst bilden. Das dichtzumachen hiesse, den Manager-Modus
von `so5-results` ebenfalls zu sperren — und damit die freie Gameweek-Ansicht zu treffen.
**Entscheidung Jonas, offen.**

**Noch nicht geprueft:** die Ansicht MIT Pro-Stufe. Das geht nur eingeloggt — im Profil den
Creator-Schalter auf `pro` stellen, Portfolio neu laden: beide Kästen müssen echte Zahlen
zeigen. Danach Schalter aus, Seite neu laden: beide zeigen Platzhalter mit Schloss.

### Offen

- **Ko-fi-Automatik:** Der Weg steht (Codes), es fehlt nur die Ausgabe in der
  Ko-fi-Dankesnachricht bzw. ein Vorrat generierter Codes.
  **07.10.2026: erste echte Spende (1 EUR, einmalig, Name auf Ko-fi verborgen → "Somebody").**
  **16.10.2026 (Stand laut Jonas): 2 Spenden à 1 EUR, >20 Besucher/Tag, ~70 Konten.** Wachstums-/Geld-Beratung im Chat:
  Empfehlung = zuerst Ko-fi-Stufe → Pro-Freischaltung automatisieren (heute bekommt ein 5-EUR-Zahler nichts automatisch),
  dann Founding-Supporter-Test aus MONETARISIERUNG.md starten, Retention messen, Reddit/ChatGPT-Kanal mit Daten-Posts bespielen.
  **16.10.2026: Jonas kann einmalig 200-500 EUR investieren.** Empfehlung im Chat: Grossteil als Laufzeit-Puffer
  (Supabase Pro + Railway, ~37 EUR/Monat → 6-12 Monate gesichert), ~50-100 EUR Rechtssicherheit vor dem ersten Pro-Verkauf
  (AGB/Widerruf/Datenschutz fuer Abos), ~50-100 EUR messbares Community-Experiment (Gewinnspiel mit Sorare-Karte oder Creator).
  KEINE bezahlten Ads, keine Freelancer-Features. Entscheidung Jonas offen.
  **16.10.2026 Idee Jonas: Copywriter fuer Blog-Artikel, damit KI (ChatGPT) auf Sorion aufmerksam wird.**
  Befund (geprueft in sorion-ui): KEINE robots.txt, KEINE sitemap.xml, KEINE llms.txt; index.html rendert alle Zahlen
  per JS (Crawler sehen nur "loading…" und leere Felder). Empfehlung: zuerst diese Technik-Basis (kostenlos) + Search Console
  und Bing Webmaster Tools, dann Daten-Artikel aus vorhandenen Analysen (Reward-Schwellen, Rare Floor vs FMV, Accuracy) auf Englisch,
  Copywriter nur als Lektor (max. 100-150 EUR Test). Erwaehnungen auf Reddit/Discords zaehlen fuer KI mehr als eigener Blog.
  KPI: chatgpt.com-Referrer (11.09.: 63 Hits/30d). Entscheidung Jonas offen.
  Code geprueft: Die Ko-fi-Pipeline (`dedup → enrich → announce → persist`) vergibt KEINE
  Stufe, also auch kein Pro. Vergabe nur manuell per `set_user_tier(...)` und nur, wenn zu
  der Mail ein Sorion-Konto existiert. Mail nicht in Doku/Chat uebernehmen.
  **21.10.2026, Pro-Verkauf (Entscheidung Jonas):** Pro gibt es auf zwei Wegen: (1) GRATIS per Discord-Code,
  steht in jedem Pro-Hinweis zuerst und am lautesten (Feedback/Testimonials > Umsatz), (2) Ko-fi-Abo
  "Pro-Supporter" 5 EUR/Monat. Einmal-Trinkgelder schalten nichts frei. UI: `openPro()` in support.js
  ist die EINZIGE Stelle fuer Pro-Werbung, alle Pro-Links rufen sie auf. Zustellung an Zahlende: Code
  per Ko-fi-Willkommensnachricht (Einrichtung Jonas, siehe BUG-055).
- **Produktfrage:** einen Wettbewerb als Kostprobe offen lassen, damit die Seite auf Reddit
  ihren Aufhaenger behaelt?
- **Preisfrage:** Partner-API-Staffel (29-49 EUR/Monat) ist nur Konzept, siehe
  MONETARISIERUNG.md.

## Reward-Schwellen (06.09.) — rewards.html, Tabelle reward_thresholds

Wunsch Jonas: "Wie viele Punkte braucht man im Schnitt fuer Geld/Essence je Leaderboard?" —
nur Saison 26/27 (GW1 ab 31.07.), als Tabelle je Wettbewerb, auf der Seite visualisiert.
- **Quelle:** je abgeschlossenem Spieltag (`so5Fixtures`, aasmState=closed) die Wettbewerbs-
  Leaderboards; je Leaderboard `rewardsConfig.ranking[]` mit `toSo5Ranking.score` = Score des
  letzten belohnten Rangs je Stufe. Anonym Komplexitaet 500 -> 1 Call je Leaderboard (~40/Spieltag).
  Arena/PvE/Cap/Beginner-Raeume werden ausgeschlossen (Slug-Regex in `isCompetition`).
  **`_pvp` gehoert NICHT dazu** (siehe Falle unten), nur `_pve` (Hot Streak, keine Rangstufen).
- **Pipeline:** `tools/sync-reward-thresholds.mjs` (idempotent, ueberspringt fertige Spieltage) ->
  Tabelle `reward_thresholds` (Migration `2026-09-04_reward_thresholds.sql`, oeffentlich lesbar) ->
  `sorion-ui/rewards.html` aggregiert clientseitig je Wettbewerb x Rarity (Ø Cash-/Essence-Schwelle mit
  Min-Max, bezahlte Raenge, Top-Score, Lineups, Cash-Trend-Sparkline). Footer-Link auf der Marktseite.
- **Cron:** `railway-rewards.toml` (taeglich 09:00 UTC) — Railway-Service muss Jonas wie
  Club_Rosters anlegen. Bis dahin manuell: `railway run node tools/sync-reward-thresholds.mjs`.
- **Status 07.09.:** Live. Tabelle **237 Leaderboard-Wochen, 17 Wettbewerbe** (Saison 26/27 bis GW11).
- **Falle (07.09., BUG-040): `_pvp` ist kein Sonderraum, sondern das REGULAERE Format von
  MLS, J1 League und K League 1.** Der alte Filter warf es mit den Uebungsraeumen weg, dadurch
  fehlten die drei Winter-Ligen komplett (Jonas fiel es auf, nicht uns). Belegt an
  `...-seasonal-us-in_season_us_limited_pvp` = MLS Limited, 3.750 USD ueber 13 Rangstufen, und
  `...-japan-in_season_japan_rare_pvp` = J1 League Rare, 7.490 USD. Regex jetzt:
  `/-(in_season|all_seasons)_[a-z_]+_(limited|rare|super_rare|unique)(_pvp)?$/`.
  **Regel: jeden ausgeschlossenen Slug-Marker einmal gegen die API pruefen** (Preisgeld? Rangstufen?),
  sonst verschwinden ganze Ligen lautlos.
- Hinweis: Laenderspielpausen (z. B. GW10, 1.-4.9.) haben nur ~13 Leaderboards — deshalb
  ungleiche GW-Zahlen je Zeile; ist erklaert auf der Seite.

## Live-Daten im Spieler-Modal (04.09.) — Edge Function `player-live`

`C:\craft-log\supabase\functions\player-live\index.ts` (deployed, `verify_jwt=false`, CORS
auf eigene Domains, 10-min-Cache je Slug): liefert je Spieler Startelf-Quote, Punkte-Prognose
A–F (+ projizierte Punkte), Spielstatus und SO5-Form (L5/L10/L40 + Einsaetze). Quelle der
Quote/Prognose ist **Sorare Inside via Sorare** (`providerRedirectUrl`) — im Modal
attributiert. Bewusst LIVE statt in card_prices: die Werte erscheinen wenige Tage vor dem
Spieltag und verschwinden danach (Jonas 04.09.). Felder: `nextClassicFixturePlayingStatusOdds`
(nur auf Typ `Player`, Fragment noetig!), `nextClassicFixtureProjectedGrade` — "Classic"
heisst hier WOCHEN-Spieltag, nicht unsere Classic-Eligibility. Ein Sorare-Call je
Modal-Oeffnung (Cache daempft); SORARE_APIKEY als Supabase-Secret wuerde das Limit heben.

## ✍️ Schreibregel: KEINE Gedankenstriche (bindend, alle Texte)

Ansage Jonas (mehrfach, zuletzt 07.09.2026): **Keine Gedankenstriche.** Betrifft ALLES, was
von uns geschrieben wird: Discord-Patchnotes, Seitentexte auf sorion.pro und craftlog.pro,
Chat-Antworten, Commit-Beschreibungen, Dokumentation.

Gemeint sind der lange Gedankenstrich (—, U+2014) und der als Gedankenstrich gesetzte
Halbgeviertstrich (–, U+2013). Ersatz je nach Sinn:
- Doppelpunkt, wenn eine Erklaerung folgt
- Komma, wenn es ein Einschub ist
- Punkt und neuer Satz, wenn es ein eigener Gedanke ist
- Klammern nur sparsam

ERLAUBT bleibt der Bindestrich in zusammengesetzten Woertern (Cash-Schwelle, Ko-fi) und
der Streckenstrich in Zahlenbereichen (461-520), dort aber besser als Bindestrich setzen.

**Pruefen vor dem Abgeben:** `grep -c "—" <datei>` muss 0 ergeben.

## 📣 Patch Notes -> Discord (eingerichtet 01.09., Regeln BINDEND)

Der Sorion-Discord bekommt oeffentliche Patch Notes ueber einen Webhook.
**Regeln von Jonas: (0) KEINE Gedankenstriche** (siehe Schreibregel unten)
**(1) KEINE Interna** — keine Formel-Zutaten, keine
Sicherheits-/Incident-Details, keine Infrastruktur/Kosten/Dateipfade; nur was
Nutzer sehen. **(2) Jonas muss VOR jeder Veroeffentlichung den Entwurf
freigeben** — erst nach dem "Go" posten, nie automatisch.

Ablauf: Entwurf nach docs/patchnotes/JJJJ-MM-TT_<titel>.md (erste Zeile =
# Titel), Jonas im Chat zeigen, nach Freigabe:
`node --env-file=.env tools/publish-patchnotes.mjs docs/patchnotes/<datei>.md`
Webhook-URL liegt NUR in der lokalen .env (git-ignoriert), niemals ins Repo.

## 💰 Discord-Service: Ko-fi → „💰・donations" (LIVE seit 04.09.2026)

**Was:** `services/discord/` nimmt Ko-fi-Webhooks an und postet Spenden und
Mitgliedschaften als gestaltete Nachricht (Sorion-Lila, VIP Magenta, keine
„Donation-Bot"-Optik). Eigener Railway-Web-Service via `railway-discord.toml`
(`node services/discord/server.mjs`, Healthcheck `/health`). Keine
Sorare-API-Aufrufe. Details, Einrichtung, Erweiterungspfade: `services/discord/README.md`.

**Tiers (Ko-fi, Stand 04.09.):** Supporter 0,50 €/M · Pro-Supporter 5 €/M · Sorion VIP 25 €/M
(`lib/tiers.mjs`; Erkennung ueber Name, Rueckfall Betrag).

**Aufbau (erweiterbar):** Pipeline `dedup → enrich → announce → persist` in
`handlers/kofi.mjs`. Neue Faehigkeit = neue Funktion in `STEPS`. Optionales
Event-Log `kofi_events` + RPC `kofi_stats()` (Migration
`2026-09-04_kofi_events.sql`) ist die Basis fuer Milestones/Statistik/Footer-Zaehler.

**Getestet (04.09., Mock-Discord, ohne Aussenwirkung):** 5 Ereignisarten,
falsches Token abgelehnt, Duplikat uebersprungen, E-Mail nie im Ausgang.
Zwei Fehler dabei gefunden und behoben: Tier-Teilstring („Pro-Supporter" →
„Supporter") und Dedup-Zeitpunkt (ID erst am Pipeline-Ende gemerkt).

**Rollenvergabe: macht Ko-fis eigener Discord-Bot** (Jonas 04.09.) — nicht
unser Service. Ko-fi liefert `discord_userid` mit; wir verlinken den Spender
damit in der Nachricht (ohne Ping) und speichern sie fuer Statistik.
**Noch nicht gebaut (bewusst, Community klein):** Milestones, Monatsrueckblick.

**Deploy-Weg (04.09.):** per CLI, Service `sorion-discord`, Domain
`sorion-discord-production.up.railway.app`. Aus `services/discord/`:
`railway up . --service sorion-discord --path-as-root`. OHNE `--path-as-root`
laedt die CLI das ganze Repo hoch → startet `update.mjs` → Crash (so passiert
beim ersten Versuch). Ko-fi-Webhook-URL: `https://sorion-discord-production.up.railway.app/kofi`.

**Manuelle Schritte Jonas:** siehe „Offene Aktionen" Punkt D.

## SO5-Historie: eigener Speicher (04.09.2026)

`so5_lineups` + `so5_card_earnings` (Migration 2026-09-04_so5_history_store.sql)
halten die Gameweek-Historie dauerhaft. Die Edge Function `so5-results` liest
zuerst dort und holt nur FEHLENDE Gameweeks bei Sorare — jede (Manager, GW)
kostet damit weltweit genau EINEN API-Aufruf, danach kommt alles aus der DB
(gemessen: 1307 ms -> 235 ms). Gespeichert werden nur `aasmState = closed`
Gameweeks; sie sind unveraenderlich, also wird jede Zeile genau einmal
geschrieben (keine periodische Last, kein Cron — Lehre INC-005/006).

**Schluessel ist Sorares `lineup_id`**, nicht (Manager, GW, Wettbewerb): Ein
Manager kann im selben Wettbewerb MEHRERE Aufstellungen haben (jr3hr hatte in
GW9 zwei "Bundesliga – Limited"); der erste Entwurf scheiterte daran still.

Stand 04.09.: jr3hr komplett erfasst — 84 Gameweeks, 257 Karten, zurueck bis
zum Sorare-Start im September 2025. Ausbaustufe (Ziel Jonas): ueber
`so5_card_earnings` laesst sich kuenftig fuer JEDE Karte ausweisen, was sie
JEMALS erspielt hat — ueber alle Manager hinweg.

## 🛠 Migrationen laufen jetzt per CLI (seit 06.09.2026)

**AENDERUNG 12.11.2026 (neue CLI-Version):** `--linked` ist veraltet, es heisst jetzt `--remote`.
Und jede Abfrage gegen die Produktion verlangt eine Bestaetigung: lesend `--read-only`, schreibend
`--yes`. Ohne einen der beiden bricht die CLI mit "Confirmation required" ab und aendert nichts.
`redeem_stats()` ist im Lesemodus gesperrt, stattdessen `redeem_codes` direkt lesen.

Kein Kopieren in den SQL-Editor mehr. Aus `C:\craft-log\supabase` (dort ist die CLI eingeloggt
und das Projekt verknuepft):

    npx supabase db query --linked --file "C:/craft-log/Sorion_pro/migrations/<datei>.sql"
    npx supabase db query --linked --output-format json "select ..."      # Verifikation

Laeuft ueber die Management-API mit dem CLI-Login, kein DB-Passwort noetig. Regeln dazu:
Vor dem Ausfuehren sagen, was die Migration tut (Lehre INC-005/006: die DB ist gedrosselt,
schwere Migrationen koennen sie lahmlegen); danach immer mit einer Abfrage verifizieren;
Admin-gegatete RPCs (is_analytics_admin) liefern ueber die API leere Ergebnisse, das ist
kein Fehler. `analytics_prune` bleibt ohne Zeitzonen-Setting (400-Tage-Loeschung, 2 h egal).

## Werkzeuge in tools/ (bei Bedarf per `railway run node tools/<name>.mjs` ausloesen)

- `backfill-player-meta.mjs` — laedt gameplay_tier/player_age/player_nation fuer ALLE Spieler ueber die ~250 Club-Kader (Einmal-Befuellung; die laufende Pflege machen Updater + Kader-Abgleich von selbst — In-Season taeglich, Classic alle 3-4 Tage)
- `repair-club-leagues.mjs` — vereinheitlicht Liga-Felder von Clubs mit gemischten Zeilen auf den Sorare-Live-Stand (BUG-025-Aufraeumer; nach dem Updater-Fix normalerweise unnoetig)
- `fmv-backtest.mjs` — Walk-Forward-Backtest der FMV-Formel (Grundlage von v3.2)
- `analysen/2026-08-25_factor-data.mjs` — Datenlauf der FMV-Faktoren-Analyse (nur lesend, anonym; Ausgaben in `tools/analysen/analysis-out/`, ~80 MB, nicht committen)
- `analysen/2026-08-25_fmv-v33-backtest.mjs` — offline-Reproduktion des v3.3-Backtests (liest analysis-out, kein API/DB-Zugriff)
- `analysen/2026-08-25_fmv-v33-proposal.mjs` — VORSCHLAG: kompletter Ersatz fuer `lib/fmv.mjs` (bedingter SELL_CAP); Einbau nur durch Jonas nach Checkliste oben
- `2026-10-21_sammlung-kalkulator.mjs`: bewertet eine FREMDE Sammlung vor dem Kauf: Bulk-Filter nach echter Liquiditaet, VK je Segment, EK-Gebot. Aufruf `--manager=<slug> [--rarities=limited,rare,super_rare,unique] [--fenster=30] [--minpreis=1] [--abschlag=0.7]`, CSV in `tools/analysis-out/`. Nur lesend, keine Schreibzugriffe auf Sorare. Befunde im Abschnitt "Sammlung kaufen und weiterverkaufen".
- `2026-10-21_listen-plan.mjs`: macht aus der Kalkulator-CSV die Arbeitsliste zum Listen, Preisvorschlag je Karte (geduldig und unterboten), Aufteilung in Block "hand" und Block "masse". Laeuft offline auf der CSV, `--csv=<datei> [--grenze=1]`.
- KEINEN Cron fuer diese Werkzeuge anlegen — Einmal-/Diagnose-Skripte, Dauerlast war die INC-005/006-Falle
- Vorbereiteter Analyse-Auftrag: `C:\Users\Jonas\Documents\Bot2B\07_Wissen\Prompts_Bibliothek\Sorion_FMV_Faktoren_Analyst.json` — prueft, ob Score/Einsatzquote/Liga/Club die VERKAUFSPREISE ueber v3.2 hinaus erklaeren (Ziel: Formel-Faktoren fuer v3.3+). Kernregeln stehen im Prompt: gegen Verkaeufe messen (nie gegen den eigenen FMV — zirkulaer), Walk-Forward-Backtest vor jedem Formel-Vorschlag, DB nur lesend.

## Sammlung kaufen und weiterverkaufen (Frage Jonas 21.10.2026)

Ausgangsfrage: eine ganze Sammlung von einem Freund kaufen und zum Sorion-Preis verkaufen.
Werkzeug: `tools/2026-10-21_sammlung-kalkulator.mjs`.

**Commons werden nicht bewertet (Ansage Jonas 21.10.):** gehandelt werden limited, rare,
super_rare, unique. Der Standard des Werkzeugs ist
`--rarities=limited,rare,super_rare,unique`, der Filter sitzt serverseitig in Sorares
`cards(rarities:)`. Bei der Beispielsammlung sparte das 1.468 von 1.855 Karten und rund
30 Seitenabrufe. Commons stehen ohnehin nicht in `card_prices`, sie werden nicht getrackt,
weil sie praktisch nicht gehandelt werden.

**Echte Sammlung sorare-ma, 387 handelbare Karten (375 limited, 4 rare, 8 super_rare),
Lauf 21.10.:** die Preisschwelle entscheidet das Bild fast allein.

| Variante | verkaeuflich | Netto nach 5 % | EK-Gebot (0,7) | Median je Karte |
|---|---|---|---|---|
| `--minpreis=1` (Standard) | 55 von 387 | 271,68 EUR | 190,18 EUR | 2,56 EUR |
| `--minpreis=0` (alles) | 347 von 387 | 369,25 EUR | 258,47 EUR | 0,34 EUR |

Der Unterschied sind **292 Karten mit zusammen rund 98 EUR**, also 33 Cent im Schnitt. Diese
Karten sind liquide, sie verkaufen sich. Es sind aber 292 Listings plus Nachpflege fuer den
Gegenwert von zwei Super Rares. **Das ist der eigentliche Rechtfertigungsgrund fuer einen
Verkaufs-Bot**, nicht die 55 teuren Karten, die man in einer Stunde von Hand listet.
In beiden Varianten bleiben 40 Karten Bulk, weil sie in 30 Tagen keinen Manager-Verkauf
hatten (nominal 9 EUR).

**Ordnung seit 22.12.2026:** laufende Werkzeuge direkt in `tools/`, einmalige Auswertungen mit Datum in `tools/analysen/`
(samt `analysis-out/`). Neue Auswertungen gleich dort anlegen. Drei Einmal-Diagnosen, `_archive/` und die 80 MB Rohdaten-Dumps
liegen in `C:\craft-log\_attic\2026-12-22\`. **Vorsicht:** `v34-backtest` und `fallback-backtest` ueberschreiben beim Lauf ihren
Bericht in `docs/`, samt der von Hand ergaenzten Empfehlung. Danach `git checkout` auf den Bericht.

Konzentration: die obersten 10 % der Karten tragen 43 % (Variante A) bzw. 65 % (Variante B)
des Werts. 15 Karten ab 5 EUR netto machen 181 EUR, also zwei Drittel von Variante A.

**Entscheidung Jonas 21.10.: Variante B.** Geboten werden 258 EUR fuer alle 347 verkaeuflichen
Karten. Arbeitsliste dazu per `tools/2026-10-21_listen-plan.mjs`:
Block "hand" 55 Karten mit 271,68 EUR netto, Block "masse" 292 Karten mit 97,57 EUR netto
(Median 0,23 EUR je Karte). Unterbieten (Floor minus 1 Cent, nie ueber dem eigenen Vorschlag)
kostet ueber alle 347 Karten 2,64 EUR und ist die guenstigste Beschleunigung, die es gibt.

**Methode, die sich bewaehrt hat:**
- Bulk-Kriterium ist die Liquiditaet, nicht der FMV: `card_prices.manager_sales` ist ein Array
  echter Manager-Verkaeufe mit Datum. Kein Verkauf im Fenster heisst Bulk, egal welchen Wert
  die Karte nominell hat. ACHTUNG: das Array speichert nur die letzten 10 Verkaeufe, die Zahl
  saettigt also bei 10 und ist nach oben eine Untergrenze.
- Preisbasis je Segment nach `docs/2026-10-11_RARE_FLOOR_SCHLAEGT_FMV.md`: limited ueber FMV,
  rare und super_rare ueber den Floor. Ein Werkzeug, das alles auf FMV stellt, listet die
  Rares systematisch falsch.
- Realistischer Erlos ist zusaetzlich auf den Floor gedeckelt. Wer teurer listet als die
  guenstigste gleiche Karte, verkauft nicht, er wartet.
- Nicht modelliert, bewusst: Level und Seriennummer 1 (Wertbeitrag belegt in
  `docs/2026-09-12_KARTENMERKMALE_WERT.md`). Das Werkzeug weist diese Karten getrennt aus und
  laesst sie von Hand pruefen.
- Die Zahlen bewegen sich mit dem Markt: zwei Laeufe eine halbe Stunde auseinander ergaben
  270,85 und 271,68 EUR. Ein EK-Gebot ist eine Momentaufnahme, keine Konstante.
- CSV je Karte mit Klasse und Begruendung in `tools/analysis-out/sammlung_<slug>_<datum>_min<schwelle>.csv`.

**Zum Verkaufs-Bot (Aufwandsfrage, noch nichts gebaut):** Der Datenteil ist fertig
(Portfolio-Sync, FMV, Floor, Liquiditaet). Der Weg in der API ist `prepareOffer` nach
`createSingleSaleOffer`, Repreisen ueber `cancelOffer(blockchainId)`. Der Knackpunkt ist
derselbe wie bei der Tauschboerse (Abschnitt 15.09.): `approvals` verlangt eine Wallet-Signatur,
das OAuth-Token reicht NICHT. Unbeaufsichtigt ginge es nur ueber `signIn` mit Passwort plus
`wallet.passwordEncryptedPrivateKey`, also mit Kontopasswort und Wallet-Schluessel im Bot.
**Belegt aus den offiziellen API-Doks (github.com/sorare/api, geprueft 21.10.2026):**
- **Der OAuth-Scope schliesst Verkaufen ausdruecklich AUS** ("excludes bidding, selling, or
  making offers on cards, accepting offers or initiating withdrawals"). Der Weg ueber das
  OAuth-Token ist damit nicht nur unbequem, er ist zu.
- Verkaufen braucht einen authentifizierten Aufruf plus **Signatur mit dem Starkware-Schluessel
  des Nutzers**. Solana und Base nutzen andere Schluessel und Signierverfahren. Welcher Weg fuer
  Jonas' Konto gilt, ist ungeklaert und die erste Frage vor dem Bau
  (`currentUser { wallet { starkKey solanaAddress status } }`, braucht Login).
- Das JWT aus `signIn` **laeuft 30 Tage und ist nicht widerrufbar** ("There is no way currently
  to revoke the token"). Ein Bot-Token, das abfliesst, laesst sich also nicht abschalten.
- Limits: ohne Anmeldung 20/min, mit JWT oder OAuth 60/min, mit APIKEY 200/min. Ein Verkaufs-Bot
  laeuft ueber das JWT, also mit 60/min, NICHT mit den 200 des Updater-Keys.
- Zu Bots sagen die API-Doks nichts, weder erlaubend noch verbietend. Die T&C selbst waren am
  21.10. nicht abrufbar (sorare.com liefert ohne JavaScript nur einen Browser-Hinweis,
  help.sorare.com antwortet 403). **Die Frage "ist automatisiertes Listen erlaubt" ist damit
  offen und gehoert an Sorare selbst gestellt**, nicht aus einer Doku abgeleitet.

Empfehlung bis dahin: Kalkulator plus Arbeitsliste, Absenden von Hand durch Jonas. Wenn der Bot
kommt, dann in dieser Reihenfolge: (1) Wallet-Typ klaeren, (2) Signaturweg an EINER billigen
Karte beweisen (prepareOffer, signieren, createSingleSaleOffer, danach cancelOffer), erst dann
(3) Mengenbetrieb mit Deckel: hoechstens N Listings je Lauf, Mindestpreis als Safety Floor,
keine Karte doppelt listen (`liveSingleSaleOffer` pruefen), jede Mutation ins Log.

## Team-Kosten je Wettbewerb (06.09.) — was kostet eine Gewinner-Aufstellung?

Wunsch Jonas: "Was kostet ein Team im Durchschnitt je Wettbewerb, um Cash bzw. Essence
abzuraeumen?" **Nur diese Saison** (ab GW1, 31.07.2026) — Spielmechaniken aendern sich je
Saison, aeltere Aufstellungen taugen nicht als Massstab.

- **Quelle:** `so5Leaderboard.so5RankingsPaginated(page, pageSize)` -> `so5Lineup.so5Appearances`
  mit `anyPlayer{slug}` + `anyCard{rarityTyped inSeasonEligible}`. **Braucht den APIKEY**
  (Tiefe 8 noetig, anonym nur 7). Gemessen: 50 Aufstellungen je Aufruf in ~0,4 s.
- **Cash: VOLLERHEBUNG (seit 09.09., Einwand Jonas), Essence: Stichprobe.**
  Alle Seiten bis zum letzten bezahlten Cash-Rang werden geholt, fuer Essence weiterhin nur
  Spitzenfeld und Grenzseite. Grund: Die alte Stichprobe nahm bei Cash nur Seite 0 und die
  Grenzseite. Bei einem Leaderboard mit 250 bezahlten Raengen fehlte die ganze Mitte, und
  genau dort kann das billigste Gewinner-Team stehen. Der Median war der einer Mischung aus
  Spitze und Rand, nicht der aller Gewinner.
  **Kostet weniger als vorher, nicht mehr:** groesster Cash-Rang der Saison ist 250, also
  hoechstens 5 Seiten, waehrend der alte Sprung an die Essence-Grenze allein bis Seite 59
  ging (All Star). Ganze Saison: 316 Seiten gegenueber 546 mit der alten Logik.
  Vollerhebung auch fuer Essence waere 7.209 Seiten und 358.165 Aufstellungen: nicht wert.
- **Bepreisung:** Karten gegen `card_prices` (player_slug + scarcity + eligibility) zu
  HEUTIGEN FMV. Bewusst nicht historisch: die nuetzliche Frage ist "was kostet so ein Team
  jetzt". Nur vollstaendig bepreiste Aufstellungen zaehlen (5/5), sonst waere die Summe
  systematisch zu niedrig; Abdeckung GW10 lag bei 76 %.
- **Kennzahl:** Median, nicht Mittelwert — einzelne Sammler-Aufstellungen mit teuren Karten
  wuerden den Schnitt verzerren. GW10 gesamt: Cash-Team 184,60 EUR, Essence-Team 76,08 EUR
  (ueber alle Rarities gemischt; die Seite zeigt es je Wettbewerb und Rarity).
- **Bausteine:** Migration `2026-09-06_lineup_costs.sql` (Tabelle `lineup_costs`, nicht
  oeffentlich lesbar; `leaderboard_thresholds()` um `cash_cost`/`essence_cost` erweitert),
  Sync `tools/sync-lineup-costs.mjs` (idempotent, ueberspringt fertige Leaderboards).
  Aufruf: `railway run -s "Updater Limited" node tools/sync-lineup-costs.mjs`.
- **Kein Schloss ohne Cash (07.09., Migration `2026-09-07_cash_gate_only_where_cash.sql`):**
  Eine Zeile wird nur gesperrt, wenn sie ueberhaupt Cash-Daten HAT. In Champion, Under 23,
  All Star und K League 1 zahlt Sorare in Limited/Rare/Super Rare KEIN Geld (nur Unique),
  dort stand vorher ein Schloss vor einer leeren Zelle. Die Seite zeigt jetzt `no cash`.
  Regel statt Namensliste, damit es bei neuen Wettbewerben und Regelaenderungen stimmt.
  Aggregation in der Seite ist fail-closed: gesperrt, sobald EINE Zeile des Wettbewerbs gesperrt ist.
- **Gratis-Kostprobe (07.09., Ansage Jonas):** EIN Wettbewerb zeigt Cash-Schwelle und
  Cash-Team offen, damit man das Feature beurteilen kann. Gesetzt ist der teuerste:
  `feature_access.preview_value = 'English League Players'` (Migration
  `2026-09-07_cash_preview_competition.sql`). Wechseln oder abschalten ohne Deploy:
  `update feature_access set preview_value = '<Wettbewerb>' | null where feature_key = 'leaderboard_cash';`
  `cash_locked` kommt seither JE ZEILE, die Seite blurrt zeilenweise. Der alte Rueckfall
  der Seite auf die Tabelle `reward_thresholds` ist entfernt: nur die RPC kennt das Gate.
- **Gate (Details: Abschnitt PRO-FEATURES):** Die CASH-Kosten haengen am selben Schalter wie die Cash-Schwelle
  (`leaderboard_cash`), Essence-Kosten sind frei. Umstellen ohne Deploy ueber
  `feature_access`.
- **Kadergroesse:** All Star und Under 23 spielen mit SIEBEN Karten, alle anderen mit fuenf.
  Team-Kosten sind daher nur INNERHALB eines Wettbewerbs vergleichbar (Hinweis steht auf der Seite).
- **Falle (06.09., gefixt):** `so5RankingsPaginated` zaehlt Seiten **ab 0**. Mit 1-basierter
  Rechnung fehlten in allen 178 Leaderboards die Raenge 1-50 — also genau die Cash-Gewinner,
  weshalb die Cash-Team-Spalte leer blieb. Nach dem Fix: niedrigster Rang 1, 95 von 190
  Leaderboard-Wochen mit Cash-Kosten, 3.826 Cash-Aufstellungen (vorher 1.662).
- **Spieltags-Zustand (08.09., Migration `2026-09-08_fixture_state.sql`):** Sorare setzt
  einen beendeten Spieltag erst auf `computed` und nach der Belohnungs-Ausschuettung
  (gegen 20:00 Berliner Zeit, Angabe Jonas) auf `closed`. Die Scores stehen aber schon
  im Zustand computed fest. Der Sync nimmt deshalb BEIDE Zustaende, markiert computed als
  vorlaeufig (`reward_thresholds.fixture_state`) und holt solche Spieltage bei jedem Lauf
  erneut, bis sie closed sind. Ohne das waere ein Abendlauf bei verzoegertem Payout leer
  ausgegangen und der Spieltag haette drei Tage gefehlt. `sync-lineup-costs` rechnet
  vorlaeufige Leaderboards ebenfalls neu, weil Score-Korrekturen die Raenge verschieben.
- **Bekannte Unschaerfe:** Der Skip-Check in `sync-reward-thresholds` haelt einen Spieltag
  ab 20 gespeicherten Zeilen fuer fertig. Kleine Spieltage (10 bis 15 Leaderboards) fallen
  darunter und werden bei jedem Lauf neu geholt: kostet rund 80 zusaetzliche API-Calls je
  Lauf, schadet sonst nicht. Sauber waere ein Abgleich gegen die tatsaechliche Anzahl
  Leaderboards des Spieltags.
- **Cron:** `railway-rewards.toml` fuehrt BEIDE Sync-Schritte nacheinander aus
  (`sync-reward-thresholds && sync-lineup-costs`). **Zeitplan seit 08.09.: Dienstag
  und Freitag 21:00 Berliner Zeit** (Ansage Jonas), in der toml als `0 19 * * 2,5`.
  **Zeitumstellung nicht vergessen:** Railway rechnet in UTC, ab 25.10.2026 (Winterzeit)
  muss der Wert auf `0 20 * * 2,5`, sonst laeuft der Nachtrag eine Stunde zu frueh.
  19:00 UTC liegt im Updater-Fenster 16-20 UTC; bei 429-Fehlern zuerst hier verschieben. Reihenfolge ist
  zwingend: die Kosten brauchen die Preisgrenzen aus Schritt 1. **Stand 08.09.: ERLEDIGT, aber anders als geplant.**
  Der Config-Pfad liess sich nicht nachtragen: Railway hat Config-as-code abgekuendigt
  (INC-008). "Rewards" laeuft deshalb NICHT ueber `railway-rewards.toml`, sondern ueber die
  Diensteinstellungen direkt, gesetzt per `railway api` / `serviceInstanceUpdate`:
  `cronSchedule = "0 19 * * 2,5"`, `startCommand = "node tools/sync-reward-thresholds.mjs && node tools/sync-lineup-costs.mjs"`,
  `restartPolicyType = NEVER`. Redeploy SUCCESS, erster echter Lauf Freitag 19:00 UTC.
  **Folge fuer die toml:** Sie bleibt als lesbare Dokumentation (Begruendung, Zeitzonen-Hinweis),
  ist aber fuer diesen Dienst NICHT mehr wirksam. Aenderungen am Zeitplan muessen dort UND
  in den Diensteinstellungen nachgezogen werden, sonst laufen die beiden auseinander.
  **Offen (INC-008):** Die fuenf uebrigen Dienste haengen weiter an `.toml`-Dateien.
- **Falle (06.09., gefixt):** Die "schon erledigt"-Pruefung las `lineup_costs` ohne
  Paginierung; PostgREST deckelt bei 1000 Zeilen, die Tabelle hat ueber 30.000. Der Cron
  haette dadurch taeglich die ganze Saison neu abgefragt (359 statt ~10 Aufrufe).
  **Regel: Jede Bestandspruefung ueber eine grosse Tabelle seitenweise lesen.**
- **Stand 07.09. nach dem `_pvp`-Nachzug:** 4.550 zusaetzliche Aufstellungen, 1.125 Spieler,
  91 API-Calls, 80 % vollstaendig bepreist. Essence-Team-Median der neuen Ligen (Limited):
  K League 1 14 EUR, J1 League 14 EUR, MLS 16 EUR: mit Abstand der guenstigste Einstieg,
  LALIGA liegt bei 120 EUR. Rare: J1 League 34 EUR, K League 1 48 EUR, MLS 125 EUR.
  **Die drei starten zum Winter und laufen dann, wenn Europa pausiert** (Ansage Jonas 07.09.),
  gehoeren also dauerhaft in die Tabelle.

## Werkzeug: billigstes verlaessliches Team (tools/cheapest-reliable-lineup.mjs)

Backtest: welches billigste Team haette in einem Wettbewerb in X Prozent der Spieltage dieser
Saison ueber der echten Cash-Schwelle gelegen. Punkte ohne Karten-Boni, also konservativ.
Optionen (Stand 14.09.2026):
- `--liga="LALIGA EA SPORTS"` Wettbewerbsname wie in `reward_thresholds`
- `--kartenliga="Primera Divisi_n"` Liga wie in `card_prices`, falls anders benannt (ILIKE,
  `_` ersetzt Akzente, die die Windows-Konsole zerlegt)
- `--land=es` PFLICHT bei mehrdeutigen Ligennamen (BUG-042), nimmt Zeilen ohne Land mit,
  wenn ihr Verein sonst mit diesem Land vorkommt
- `--elig=in_season` nur diese Karten kaufen. In-Season-Wettbewerbe verlangen min. 4
  In-Season-Karten (`docs/competitions/rules.json`); mit eigener Classic-Karte heisst das:
  die uebrigen 4 muessen In-Season sein
- `--mit=<player_slug>` eigene Karte fest einplanen, kostet 0, belegt ihren Positionsplatz
- `--quote=0.8` geforderte Trefferquote, `--puffer=0.1` Sicherheitsabstand zur Schwelle,
  `--top=3` Anzahl Ergebnisse
Kontrollausgaben ernst nehmen: "X von Y Vereinen erreichbar" muss nahe an der echten Vereinszahl
liegen, sonst stimmt der Ligafilter nicht; die Abdeckung je Spieltag zaehlt nur Spieler mit
geladenen Punkten.

## Sorare-Inside-API: Beta-Zugang, NUR privat (bindend, Ansage Jonas 17.09.2026)

Jonas ist Beta-Tester der Sorare-Inside-API. Auflage des Anbieters: **Nutzung nur durch ihn
selbst, nicht kommerziell.**

**Sorion ist kommerziell** (bezahlte Pro-Stufe). Daten aus dieser API duerfen deshalb NICHT nach
`card_prices`, `reward_thresholds`, `lineup_costs` oder in irgendeine Tabelle, aus der sorion.pro
liest, nicht in Edge Functions, Railway-Dienste oder Cronjobs, nicht auf die Seiten, nicht in
Discord-Patchnotes, nicht in die Repos (auch der Schluessel nicht).

**Erlaubt:** Auswertungen fuer Jonas' eigene Aufstellungen und Kaeufe, lokal, Ergebnisse im
Scratchpad. Schluessel gehoert in eine Datei AUSSERHALB beider Repos, nie in `Sorion_pro/.env`
(das wird zu leicht auf einen Railway-Dienst gespiegelt).

**Abgrenzung, nicht verwechseln:** `nextClassicFixtureProjectedGrade` und
`nextClassicFixturePlayingStatusOdds` liefert SORARES eigene API (Datenquelle ist Sorare Inside,
im Spieler-Modal attributiert, Edge Function `player-live`). Dieser Weg bleibt fuer sorion.pro
erlaubt und ist von der Beta-Auflage nicht betroffen.

## Top-Verdiener je Liga auf rewards.html (02.10.2026, Wunsch Jonas) - LIVE

**Entschieden (Jonas 02.10.):** (1) Gewinn je Aufstellung nach PUNKTEANTEIL auf die Spieler
verteilen (wer 80 von 400 Punkten holte, bekommt 20 %; holte die Aufstellung 0, gleich verteilt).
(2) Erst nur Cash. Essence braucht eine Vollerhebung aller Essence-Raenge (~11.500 Seiten fuer
die Saison, ~700 je Spieltag), heute ist es eine Stichprobe und waere verzerrt. (3) EINE Tabelle
unter der Haupttabelle mit Schalter Cash/Essence (Essence deaktiviert, "SOON") und
Liga-Dropdown, Rarity vom bestehenden Umschalter. Klick auf eine Liga in der Haupttabelle
waehlt sie aus und springt hin. (4) Cash konsequent Pro (Gate `leaderboard_cash`, Kostprobe
English League Players; ohne Pro startet das Dropdown bei der Kostprobe).

**Bausteine:** Migration `migrations/2026-10-02_player_earnings.sql` (eingespielt 02.10.):
Tabelle `player_earnings` (je Spieltag x Leaderboard x Spieler verdichtet, RLS, anonym 401),
Sicht `player_earnings_weeks` (Bestandspruefung), RPC `top_earners(competition, rarity, kind,
limit)`. Gesperrt liefert die RPC 25 Zeilen OHNE Namen und Zahlen, die Seite blurrt nur.
Befuellt von `tools/sync-lineup-costs.mjs` im selben Durchgang wie die Team-Kosten (laeuft mit
dem Rewards-Cron Di/Fr). Je Leaderboard-Woche werden die Zeilen ERSETZT, nicht nur ergaenzt,
damit ein Spieler nach einer Score-Korrektur nicht als Leiche stehen bleibt. Eine Woche gilt nur
als fertig, wenn sie auch in `player_earnings_weeks` steht (selbstheilend).

**Essence (02.10., gleicher Tag):** eigenes Skript `tools/sync-essence-earnings.mjs`. Holt je
Leaderboard-Woche ALLE Essence-Raenge (Saison: 11.544 Seiten, 257 min), verdichtet sofort zu
Spieler-Summen, schreibt die Woche, gibt den Speicher frei; Rohaufstellungen werden nicht
gespeichert. Prueft die Erhaltung je Woche selbst ("Erhaltung ok"). Ergebnis Saison GW1 bis 17:
154.445 Zeilen, 429 Wochen, 0 Abweichungen. Jede Stufe zahlt genau EINE Essence-Sorte; Unique
zahlt Super-Rare-Essence (keine Unique-Essence), die Seite beschriftet das.
**Cron:** Rewards-Dienst laeuft seit 02.10. in DREI Schritten
`sync-reward-thresholds && sync-lineup-costs && sync-essence-earnings` (Di/Fr 19:00 UTC),
gesetzt per `railway api`/`serviceInstanceUpdate`, wirksam erst nach frischem Deployment aus Git.
Laufzeit nach einem Spieltag rund 15 bis 20 Minuten.
**Alle Gewinner statt Top 25 (02.10.):** RPC liefert bis 2000 plus `total`; Seite zeigt erst 25,
Knopf "Show all N winners", dann Suchfeld (Akzente und Sonderbuchstaben wie Ø/ß egal).
Gesperrt bleiben es 25 Platzhalter.
**Grenze 1.000 Zeilen:** PostgREST liefert auch bei RPCs hoechstens 1.000 Zeilen (max-rows).
Die Seite fordert deshalb hoechstens 1.000 an, der Knopf sagt dann "Show top 1,000 of N".
Betrifft bei Cash nur Rest of the World SR (1.160), bei Essence mehrere grosse Listen
(All Star Limited 7.256). Die Discord-Meldung vom 02.10. ("the full list is one click away")
bleibt bewusst unkorrigiert.
**GEPLANT (Jonas 02.10.):** Verdienste je Spieler EINZELN auf der Marktuebersicht hinterlegen,
also im Spieler-Detail Cash und Essence je Wettbewerb und Rarity aus `player_earnings`. Damit
ist jeder Spieler auffindbar, unabhaengig von Rang und 1.000er-Grenze der Ranglisten.
**Verein = Spielverein (BUG-049):** `anyPlayerGameStats.anyTeam`, nur Typ Club. NICHT
`So5Appearance.anyTeam`, das ist der Verein auf der Karte.

**Pruefung (02.10.):** Saison nachgeladen (911 API-Aufrufe), 22.516 Zeilen aus 289
Leaderboard-Wochen. **Erhaltungsprobe:** verteilte Summe = ausgezahltes Preisgeld je
Leaderboard aus den Preisstufen, 289 von 289 Wochen, beide 1.937.110 USD, null Abweichungen.
Diese Probe bei jeder Aenderung an Verteilung oder Erhebung wiederholen, sie faengt fehlende
Gewinner UND Rundungs-/Anteilsfehler gleichzeitig.

## LUECKE: "special weekly"-Wettbewerbe fehlen in reward_thresholds (24.09.2026)

Sorare fuehrt seit Game Week 16 eine woechentliche Sonderreihe mit ECHTEM Preisgeld, die unser
Sync nicht erfasst. Gefunden, weil Jonas sagte "es gibt neue Wettbewerbe".

- **Slug-Muster ist anders:** `football-25-29-sep-2026-special-weekly-european-nations-division-1`
  statt `...-seasonal-<key>-<eligibility>_..._<rarity>`. Der Filter `isCompetition()` in
  `tools/sync-reward-thresholds.mjs` verlangt `-(in_season|all_seasons)_..._<rarity>` und wirft
  diese Leaderboards deshalb still weg. **Auf der Leaderboards-Seite fehlen sie komplett.**
- **Bisher gesehen:** GW16 `special-weekly-division-1|2`, GW17 bis GW20
  `special-weekly-european-nations-division-1|2`. Division 1 = Rare (dazu SR/Unique erlaubt),
  Division 2 = nur Super Rare/Unique. **5 Karten** (TW, ABW, MF, ST, frei), 2 Bank, Kapitaen.
- **Preisgeld GW17:** Division 1 3.000 USD auf 458 Aufstellungen, **300 belohnt** (65 %),
  Rang 1 1.000 USD, Cash bis Rang 30, danach Rare-Essence bis Rang 300. Division 2 2.950 USD
  auf 100 Aufstellungen, 50 belohnt, Rang 1 1.500 USD.
- **Wie man die Zulassung liest, wenn `displayedRules` leer ist:** `So5Leaderboard.algoliaFilters`
  nennt den echten Filter im Klartext, hier
  `sport:football AND (rarity:unique OR ...) AND (active_competitions:uefa-nations-league)`.
  `displayedTypedRules { __typename }` nennt zusaetzlich die greifenden Regeltypen. Das ist der
  verlaessliche Weg bei Sonderwettbewerben, `displayedRules.leagues/competitions` bleibt dort null.
- **Offen:** Sync erweitern (Wettbewerbsname aus dem Slug ableiten, Division als eigene Zeile),
  damit die Tabelle diese Wettbewerbe zeigt. Preisgeld und Feldgroesse machen sie fuer die
  Leaderboards-Seite interessanter als manche Liga.

## Champion / Under 23 / All Star: Regeln und Befunde (17.09.2026, Frage Jonas)

Frage: "Wo bringe ich meine besten Spieler unter, wo habe ich die besten Chancen?" Befunde, die
ueber den Tag hinaus gelten:
- **Regeln (API, `displayedRules`, GW15):** alle drei sind Classic-Wettbewerbe (`all_seasons`),
  **7 Karten** (TW, 2 ABW, 2 MF, ST, 1 frei aus ABW/MF/ST) plus 2 Bank, Kapitaen.
  Under 23: `age.max 23`, Stichtag `cutOffDate 2026-07-01`. Champion: nur Premier League,
  Bundesliga, Primera Division, Ligue 1, Serie A. All Star: keine Einschraenkung.
  **Slug-Falle:** Under 23 heisst im Slug `under_twenty_one`
  (`...-seasonal-under_twenty_one-all_seasons_under_twenty_one_rare`), Champion `champions`.
- **Laendercodes kommen kleingeschrieben** (`gb-eng`, `de`, `es`). Ein Abgleich gegen
  `GB-ENG` verwirft jeden Premier-League-Spieler, ohne Fehler.
- **Startelf-Quoten am Donnerstag vor einem Wochenend-Spieltag noch leer**, ueber BEIDE Wege
  geprueft (`nextClassicFixturePlayingStatusOdds` und `anyFutureGameStats.footballPlayingStatusOdds`),
  obwohl die Spiele korrekt erkannt werden. Kein Fehler, sondern noch nicht veroeffentlicht.
  Prognose (`nextClassicFixtureProjectedGrade`) lag fuer 102 von 296 Spielern vor.
- **Modell gegen Realitaet:** Summe aus Prognose/L15 plus Kapitaen liegt 15 bis 20 % UNTER den
  echten Punkten von Jonas' Aufstellungen (U23 Rare: Modell ~400, echt 492). Grund: keine
  Kartenboni, In-Season-Karten ausgeklammert. Absolute Wahrscheinlichkeiten daraus NICHT
  weitergeben, nur Reihenfolgen. Pruefstein ist `so5_lineups` (Spalte `manager_slug`).
- **Essence-Wert (essence_value(), 17.09.):** Limited 4,56 EUR, Rare 73,53 EUR je 1.000
  (Rare nur 7 Crafts, Groessenordnung). 250 Rare-Essence sind so viel wert wie 5.000 Limited.
- **Ergebnis fuer Jonas' Depot:** Rare vor Limited; Champion und Under 23 vor All Star (All Star ist
  offen, dort bringt jeder seine Besten, Jonas liegt im Schnitt hinter 59 bis 68 % des Feldes).
  Spieler, die in U23 UND Champion passen, zuerst nach Champion: Jonas hat nur 6 aeltere
  Top-5-Rare-Spieler (kein Stuermer), aber 22 junge aus anderen Ligen fuer U23.

## Sorare-API: Merkzettel (ZUERST hier nachsehen, nicht im Schema stochern)

**FALLE (17.09.2026): Umbenannte Manager.** `user(slug:)` und `user.cards` leiten einen alten Slug
weiter (jr3hr -> r3hr-7625d620-...), `so5Fixture.userFixtureResults(userSlug:)` dagegen NICHT
("User not found"). Jede Abfrage mit `userSlug:`-Argument deshalb bei "not found" ueber
`user(slug:){slug}` aufloesen (BUG-044).

**FALLE (13.09.2026): `TokenPrice.card` zeigt die Karte im HEUTIGEN Zustand, nicht im Zustand beim
Verkauf.** Level, XP, Besitzer und alles Veraenderliche stammen von jetzt. Wer Preis gegen Level
auswertet, muss sich auf frische Verkaeufe (unter 24 h) beschraenken oder den Zustand beim Erfassen
selbst speichern. Unveraenderliche Felder (Seriennummer, Edition, Saison) sind unkritisch. Diese
Falle hat am 12.09. zum falschen Befund "Level ist wertlos" gefuehrt
(docs/2026-09-12_KARTENMERKMALE_WERT.md, Korrektur 13.09.).

**Schema am 07.09.2026 neu gezogen** (`Invoke-WebRequest https://api.sorare.com/graphql/schema -OutFile
C:\craft-log
eference\schema.graphql`, Sicherung `.bak`). Das alte war Monate alt und kannte
Felder, die es nicht mehr gibt (`football.players(slugs:)`), und die neuen noch nicht. **Bei jedem
"Feld existiert nicht" zuerst das Schema erneuern, nicht raten.**

**FALLE (Korrektur Jonas 17.09.2026): Startelf-Quoten gibt es ueber die Sorare-API NICHT MEHR.**
`nextClassicFixturePlayingStatusOdds` und `anyFutureGameStats.footballPlayingStatusOdds` liefern
durchgaengig null (am 17.09. fuer alle 296 geprueften Spieler, beide Wege). Das ist KEIN
"noch nicht veroeffentlicht", wie ich zuerst annahm, sondern das Feld ist tot. Die Quoten gibt
es nur noch bei Sorare Inside direkt. **Folge fuer Sorion:** Die Edge Function `player-live`
fragt dieses Feld ab, die Startelf-Quote im Spieler-Modal duerfte seitdem leer sein. Pruefen und
entweder entfernen oder ersetzen. Die Punkte-Prognose (`nextClassicFixtureProjectedGrade`) kommt
weiterhin (am 17.09. fuer 102 von 296 Spielern).

**Spieler fuer einen bestimmten Spieltag beurteilen (Stand 07.09.2026):**
- `anyGamesForFixture(so5FixtureSlug:)` sagt direkt, ob ein Spieler in diesem Spieltag spielt.
  Das ist der Filter, den auch der Sorare-Marktplatz anbietet. **Nicht** ueber `nextGame` plus
  Datumsvergleich behelfen: da rutschen Testspiele durch (BUG-042).
- Startelf-Quote je SPIEL: `anyFutureGameStats(first:) { game { date }
  ... on PlayerGameStats { footballPlayingStatusOdds { starterOddsBasisPoints ... } } }`.
  `nextClassicFixturePlayingStatusOdds` gibt es NUR fuer Wochenend-Spieltage und ist unter der
  Woche immer null. `playingStatus` ist unbrauchbar als Verletzungsanzeige (stand bei einem
  verletzten Spieler auf REGULAR), `news` war leer.
- Punkte-Prognose: `nextClassicFixtureProjectedGrade` (Wochenende), `nextDailyFixtureProjectedGrade`
  (unter der Woche, war bei allen 751 geprueften Spielern leer). Beide kommen von Sorare Inside
  und existieren erst wenige Tage vor dem Spieltag.
- Echter Kaufpreis statt Schaetzwert: `lowestPriceAnyCard(inSeason:, rarity:)
  { liveSingleSaleOffer { receiverSide { amounts { eurCents } } } }`. Kein Angebot heisst:
  die Karte ist nicht zu haben, egal was unser FMV sagt (BUG-041).
- Mehrere `anyPlayer` in EINER Query lehnt Sorare ab ("Duplicated root field"), auch mit Aliassen.
  Also ein Aufruf je Spieler, oder ueber `football.club { activePlayers }` buendeln.

**Offen (Jonas 07.09., nach dem ersten echten Kauf ueber diese Werkzeuge):** Die Kauf-Empfehlung
kennt das eigene Depot nicht. Jonas entschied sich gegen den erstplatzierten Tiknaz, weil er ihn
bereits besitzt und in einer anderen Aufstellung dieses Spieltags einsetzt.

**Die Regel dahinter, praezise (Korrektur Jonas 07.09.): gebunden ist die KARTE, nicht der
SPIELER.** Wer fuenf Karten desselben Spielers besitzt, kann ihn in fuenf Aufstellungen
einsetzen. Ein Spieler darf also NICHT ausgeschlossen werden, nur weil er schon irgendwo steht.
Richtig ist eine Bestandsrechnung je Spieler und Spieltag:

    freie Exemplare = besessene Karten (passende Rarity/Eligibility) - bereits aufgestellte Karten

Ist das Ergebnis groesser null, braucht Jonas nichts zu kaufen. Ist es null, ist ein Kauf noetig,
auch wenn er den Spieler bereits besitzt.

**Zielgroesse ist nicht nur der Erwartungswert (Ansage Jonas 07.09.):** Jonas kaufte bewusst
Edelman statt eines zweiten Tiknaz, "um ausreichend zu diversifizieren". Mehrere Aufstellungen
mit derselben Karte sind korrelierte Wetten: Ein schwacher Tag dieses Spielers trifft alle
gleichzeitig, und genau die Wochen, in denen man knapp an der Schwelle scheitert, sind dann
gehaeuft. **Empfehlungen also nie allein nach erwarteten Punkten sortieren, sondern die
Streuung ueber Spieler, Vereine und Anstosszeiten mitfuehren** und bei praktisch gleichwertigen
Kandidaten den waehlen, der die Ueberschneidung mit den bestehenden Aufstellungen verringert.

Naechster Ausbau von `pick-player.mjs`: Depot aus `manager_cards` je Spieler zaehlen, die im
Zielspieltag gebundenen Karten mit dem OAuth-Token des Managers abziehen
(`hasSo5LineupForFixture(so5FixtureSlug:)` sagt nur ja/nein je Spieler und reicht dafuer NICHT,
es braucht die Aufstellungen selbst) und drei Faelle ausweisen: freies Exemplar vorhanden,
Kauf noetig, alle Exemplare gebunden. Damit wird aus der Kaufempfehlung eine Kaderplanung.

**Werkzeuge dazu:** `tools/pick-player.mjs` (bester Kauf im Budget fuer einen Spieltag),
`tools/cheapest-reliable-lineup.mjs` (billigste Elf, die im Rueckblick verlaesslich Cash holte),
`tools/show-lineup.mjs` (eine konkrete Aufstellung samt Karten und Preisen).


Diese Liste existiert, weil ich am 06.09. zweimal in Limits gelaufen bin, die bereits
dokumentiert waren. **Regel: Bei jeder Sorare-API-Frage erst diesen Abschnitt und die
Suche in HANDOFF.md, dann das Schema.**

- **Limits:** anonym Tiefe 7 / Komplexitaet 500. Mit `APIKEY`-Header Tiefe 13 /
  Komplexitaet 30.000, 200 Anfragen/Minute (geteilt von ALLEN Diensten!).
- **Wo liegt der Schluessel:** nur auf den Railway-Diensten `Updater Limited`,
  `Update Rare`, `Updater SR` — NICHT auf `Club_Rosters`/`sorion-updater`. Zusaetzlich als
  Supabase-Secret (seit 04.09.). Lokal ausfuehren:
  `railway run -s "Updater Limited" node tools/<skript>.mjs`
- **Schema herunterladen:** `curl -sL https://api.sorare.com/graphql/schema -o schema.graphql`.
  Introspektion (`__type`) ist ABGESCHALTET, die Schema-Datei ist der einzige Weg.
- **Feldnamen-Fallen (live gelernt):**
  - Karte: `rarityTyped`, NICHT `rarity`. Dazu `seasonYear`, `inSeasonEligible`.
  - Spieler: `age`, `country{code}`, `gameplayTier` (GOAT/STAR/IMPACT/ROSTER/DNP),
    `eligibleSo5Competitions`, `averageScore(type: LAST_FIVE_SO5_AVERAGE_SCORE)`,
    `lastFiveSo5Appearances`. `birthDate` gibt es nicht (`birthDay`).
  - Startelf-Quote/Prognose haengen am Typ `Player`, nicht am Interface: Fragment
    `... on Player { playingStatus nextClassicFixturePlayingStatusOdds { ... } }` noetig.
    "Classic" heisst dort WOCHEN-Spieltag, nicht unsere Classic-Eligibility.
  - `so5Fixtures(...)` kennt KEIN Argument `type` (nur `so5Fixture` hat es). Zustand ueber
    `aasmState` (opened|started|closed) filtern; die Liste kommt NEUESTE zuerst.
  - `So5Leaderboard` hat KEIN Feld `so5Competition` — Zuordnung ueber den Slug
    (`...-seasonal-<key>-(in_season|all_seasons)_<key>_<rarity>`).
  - "Champion" existiert nur als `all_seasons`-Wettbewerb, es gibt kein In-Season-Pendant.
- **Postgres-Falle bei RPC-Aenderungen:** Kommt eine SPALTE zur Rueckgabe dazu, scheitert
  `create or replace function` mit 42P13 ("cannot change return type"). Immer
  `drop function if exists <name>(<argtypen>);` davor. Der SQL-Editor laeuft als EINE
  Transaktion, die Funktion ist also nie wirklich weg. Aufgetreten bei market_facets (25.08.)
  und leaderboard_thresholds (06.09.) — beide Male dieselbe Ursache.
- **`round(x, 2)` gibt es nur fuer `numeric`:** `percentile_cont` liefert
  `double precision` -> 42883. Immer `round(wert::numeric, 2)` schreiben.
- **Ranglisten und Aufstellungen (06.09. verifiziert, braucht APIKEY):**
  `so5.so5Leaderboard(slug).so5Rankings(first, after)` — Cursor-Pagination, ODER
  `so5RankingsPaginated(page, pageSize)` — mit SEITENNUMMER, damit sind gezielte Raenge
  ohne Durchblaettern erreichbar. Je Ranking: `ranking`, `score`, `so5Lineup.so5Appearances`
  mit `anyPlayer{slug}`, `anyCard{rarityTyped inSeasonEligible}`, `captain`. Das mappt
  direkt auf `card_prices(player_slug, scarcity, eligibility)`.
- **Preisgelder und Punkte-Schwellen:** `so5Leaderboard.rewardsConfig.ranking[]` mit
  `fromRank/toRank`, `usdAmount`, `cardShardRewardConfigs` (Essence), `cards`, und
  `fromSo5Ranking/toSo5Ranking { ranking score }` = die SCORE-Grenzen der Preisstufen.
  `totalRewards { prizePool prizePoolCurrency }` = Preisgeld je Leaderboard.

## Architektur-Wissen (Kern)

**Manager-Identitaet (seit 06.09., BUG-039):** Sorare-Slugs sind aenderbar. Bei Umbenennung
bleibt der alte Slug als Alias, der neue bekommt eine UUID angehaengt. Bei uns hat jeder
Manager EINEN Primaer-Slug (`manager_sync.sorare_slug`, unter dem alle Daten liegen) plus
`sorare_user_id` (Sorare "User:<uuid>", stabil), `current_slug`, `nickname`. Eingaben werden
mit `resolve_manager(input)` (RPC, oeffentlich) auf den Primaer-Slug aufgeloest; die Seiten
schreiben die URL darauf um. `sync-portfolio` speichert die Identitaet bei jedem Sync und
fragt Sorare mit `current_slug` ab. Daten werden NIE umgehaengt. Sorare kann NICHT per ID
suchen; die ID dient nur dem Abgleich in unseren Tabellen. Offen: so5-results/squad_* siehe BUG-039.


**Edge Functions haben KEINEN wirksamen Speicher-Cache (gemessen 05.09.):** Supabase gibt
jeder Anfrage praktisch eine frische Instanz; 7 von 7 Aufrufen einer Function mit
modul-globaler Map waren Cache-Misses, auch bei 5 gleichzeitigen. Was zwischen Anfragen
ueberleben soll, gehoert in die DB (`edge_cache` generisch, oder eine fachliche Tabelle
wie `so5_lineups`). Der "Memory-Cache" in `so5-results` ist damit wirkungslos, aber
harmlos, weil der eigentliche Cache dort die DB-Tabellen sind.
**Statement-Timeout:** Mit dem oeffentlichen Schluessel brechen RPCs nach ~3 s ab (HTTP 500);
mit dem Service-Schluessel nicht. Schwere Aggregate (Perzentile ueber 80k Zeilen) deshalb
hinter eine Function mit Service-Key + DB-Cache legen, nicht direkt aus der Seite rufen.


- **SO5-Ergebnisse je Manager sind OEFFENTLICH abrufbar (entdeckt 01.09.):** `so5.so5Fixture(slug:"football-<tag>-<monat>-<jahr>").userFixtureResults(userSlug:"<slug>")` -> `so5LeaderboardContenders` -> je Lineup `so5Appearances` (Spieler, Kapitaen, gewichtete Scores) + `so5Rankings` (Rang, rankingRatio, Score) + `so5Rewards.rewards`; **Wertung: nur `substitutionState` STARTER und SUBBED_IN zaehlen zum Lineup-Score — ON_BENCH und SUBBED_OUT (Startelf, aber nicht gespielt -> ersetzt) NICHT** (Hinweis Jonas 04.09., live verifiziert: Summe der zaehlenden Scores trifft den Ranking-Score auf 0,01) (`... on CardShardsReward{quantity rarity}`, `... on InGameCurrencyReward{coinAmount config{currency}}` — ACHTUNG (Korrektur Jonas 01.09.): `coinAmount` ist nur die MENGE; die Waehrungsart steht in `config.currency` (Enum: LIMITED_XP, RARE_XP, LIMITED_ENERGY, Craft-Clues, Wheel-Tickets, ...). Ohne dieses Feld wird XP faelschlich als 'Coins' angezeigt). Fixture-Slugs nach Muster `football-28-aug-1-sep-2026`; Leaderboard-Slugs enthalten `all_seasons` = Klassisch. ACHTUNG: anonym gilt Query-Tiefe max 7 / Komplexitaet 500 — fuer die volle Abfrage den SORARE_APIKEY nutzen (liegt in den Railway-Updater-Services; lokal: `railway run --service "Updater Limited" node ...`). Feature-Idee: SO5-Ergebnis-Ansicht im Portfolio (Raenge, Scores, Gewinne je GW).

- **Sorare GraphQL**: anonym Depth 7 / Complexity 500; mit APIKEY-Header Depth 13 / Complexity 30.000. Jonas' Key: 200 req/min (geteilt von allen Nutzern des Keys!). `@example.com`-Testmails lehnt Resend ab (GoTrue → „Error sending confirmation email")
- **Kaufdaten sind öffentlich**: `card.tokenOwner { amounts, from, transferType }` (SHARDS=gecraftet, REWARD, SINGLE_SALE_OFFER…) — Grundlage des P&L-Portfolios
- **Karten-Slug-Format**: `<player>-<jahr>-<rarity>-<serial>` (rarity auch `super_rare` MIT Unterstrich!)
- **Bewertung pro Karte**: `inSeasonEligible ? in_season : classic`-Zeile; Cache-Keys `slug_rarity_eligibility`
- **Spieler-Vollstaendigkeit**: Seed/Harvester/Portfolio finden nur Spieler mit MARKTAKTIVITAET. Nachwuchs-/Reservespieler ohne Handel fehlten dauerhaft (Dortmund: 14 von 38 fehlten, aufgedeckt durch den Club-Filter 30.07.). Slugs sind nicht ableitbar (`felix-kalu-nmecha`, `daniel-svensson-2002-02-12`) → nur ueber den Club-Kader. `football.club(slug)` haengt unter FootballRoot; Club-Slugs haben die Form `borussia-dortmund-dortmund`; Trainer (`anyPositions: [Coach]`) ueberspringen.
- **Update-Queue**: ältestes `updated_at` zuerst; epoch = Sofort-Priorität. 0-Sales-Zeilen werden voll verarbeitet (nicht konserviert!)
- **`price_history` ≠ Marktsnapshot:** Es ist ein **Änderungs-Log** — eine Zeile entsteht nur, wenn der Updater die Zeile in dem Lauf anfasst (voller Sweep dauert Tage). Tagesweise Aggregate daraus sind rotierende Stichproben und NICHT vergleichbar. Für Marktaggregate: `card_prices` (Vollbestand) → Tages-Snapshot in `market_daily` (`snapshot_market_daily()`, vom Harvester 05:30 gerufen). Einzelspieler-Verläufe (Sparklines) kommen weiter aus `price_history` via `player_history`-RPC.
- **GitHub Pages CDN cached ~10 Min** — nach Deploys `?v=x` zum Testen; Nutzer heilen sich von selbst
- **UI-Änderungen lokal servieren und KLICKEN (31.07., BUG-013):** Syntaxprüfung findet keine ReferenceErrors, keine CSS-Klassenkollisionen und keine Stapel-Fehler. Schnelltest: Node-Einzeiler als Static-Server auf `C:\craft-log\sorion-ui`, im Browser öffnen, Filter/Menüs klicken, Überlagerungen mit `document.elementFromPoint` prüfen.
- **Stapel-Kontexte:** `.controls` (z-index 40) liegt über `.table-wrap` (z-index 1) — beide erzeugen durch die `fadeUp`-Animation einen eigenen Kontext; ohne explizite z-index gewinnt der spätere im DOM.
- **UI-Patches**: Dateien haben teils CRLF (git autocrlf) — Patch-Scripts per Write-Tool als .mjs-Datei schreiben (NIE komplexe Templates durch bash/sed quälen), vorher LF-normalisieren, Anker prüfen, `new Function`-Syntaxcheck; UI-Interaktionen danach im Browser WIRKLICH klicken (Lektion BUG-009)
- **FMV-Historie**: v1 Index-Gewichte → v2 steiler → v3 Zeit-Decay+Cap → v3.1 (Ask≠Preis, Floor nur abwärts) → v3.2 (Cap 1,50, Blend 0) → **v3.3 vorgeschlagen 25.08.** (Cap nur bei duenner/alter Basis, siehe FMV_FAKTOREN_ANALYSE.md). Formel lebt an genau EINER Stelle: `lib/fmv.mjs` (Root)

## Regeln

- 🔴 **FMV: NUR Manager-zu-Manager-Verkaeufe (`TokenOffer`) sind Marktpreise.**
  Bindende Vorgabe Jonas (wiederholt und begruendet am 07.09.2026). Sorares eigene
  Maerkte fliessen NICHT in den FMV ein:
  * **Sofortkauf** (`TokenPrimaryOffer`) und **Auktion** (`TokenAuction`) sind durch
    Promo-Aktionen verzerrt: Es gibt **Gutscheine mit bis zu 50 % Rabatt**, die nur auf
    diesen beiden Maerkten gelten, dazu Zugaben wie **geschenkte Essence oder
    Wheel-Tickets** beim Kauf. Der gezahlte Betrag entspricht also weder dem Wert der
    Karte noch dem, was ein anderer Manager zahlen wuerde — und die Verzerrung ist nicht
    einmal konstant, weil sie davon abhaengt, welcher Kaeufer welchen Gutschein hatte.
  * Nur der Zweitmarkt (Manager verkauft an Manager) bildet den echten Wert ab.
  **Status 07.09.:** Diese Regel war NIE im Code umgesetzt (v3.2/v3.3/v3.4 rechnen mit
  allen Verkaufsarten) und stand in keinem Dokument. Umsetzung laeuft, siehe
  docs/2026-09-07_ZWEITMARKT_FILTER.md. Bei In-Season Limited entfallen dadurch ~79 %
  der Datenpunkte — die Abdeckung ist der kritische Punkt, nicht die Richtigkeit der Regel.

- **Migrationen sofort ausfuehren, nicht als offenen Punkt liegen lassen** (Lehre 07.09.):
  Seit dem 06.09. kann Claude Migrationen selbst per CLI einspielen. Die deal_type-Migration
  vom 05.09. blieb trotzdem zwei Tage liegen, weil sie als "Aufgabe fuer Jonas" notiert war —
  in der Zeit sammelte die Erfassung nichts. Wer eine Migration schreibt, fuehrt sie im selben
  Zug aus und verifiziert sie.
- **Zeitbasis der Statistik: Europe/Berlin, Tag beginnt 00:00 Berlin** (Jonas 05.09.). Alle
  Auswertungs-Funktionen laufen mit `set timezone = 'Europe/Berlin'`; Fenster sind Kalendertage
  inklusive heute, nie rollierende 24 h. Neue Auswertungen halten sich daran. (Preis-Snapshots
  market_daily / fmv_accuracy_daily bleiben bei 05:30 UTC = 07:30 Berlin, gleiches Datum.)

- FMV-Logik nur in `lib/fmv.mjs` (Repo-Root — es gibt keine Ordner-Kopien mehr)
- UI-Änderung Sorion: nur in `sorion-ui` (keine Kopie mehr, seit 22.12.2026). CraftLog: `Craft_Log UI` und `craft_log-repo` synchron
- Keine Secrets in Code/Git; Keys mit `sb_`-Präfix sind aktuell, alles mit `eyJ` ist Legacy/tot
- Neue UI-Texte Englisch (legal.html Deutsch)
- **Nach JEDER Session: HANDOFF-Stand + BUGS/INCIDENTS aktualisieren** (Verstoß am 22.–26.07. → Jonas musste es anmahnen)

## 🔓 Portfolio-Sichtbarkeit, Stand 21.10.2026 (Vorgabe Jonas)

Der Lockdown vom 13.10. hatte jedes fremde Portfolio komplett geleert. Gewollt waren Schutz vor
Massenabzug und Monetarisierung, nicht eine leere Seite fuer Gaeste. Neue Aufteilung
(`2026-10-21_portfolios_wieder_oeffentlich.sql`):

| Was | Wer darf | Wie durchgesetzt |
|---|---|---|
| Sammlung (welche Karten) | **jeder** | `manager_cards_for(slug)`, Tabellen bleiben gesperrt |
| Kaufpreise (buy_eur/date/type) | eigener Manager oder Pro | **serverseitig NULL**, verlassen den Server nicht |
| Depotwert, Invested, P&L, Earned | eigener Manager oder Pro | Kacheln im Frontend verdeckt |
| Handelshistorie (`manager_trades`) | eigener Manager oder Pro | RPC liefert nichts, unveraendert |
| Sync-Stand (wann, wie viele) | jeder | keine Geldinformation |

**Ehrlich dazu:** Der Depotwert ist aus der oeffentlichen Sammlung plus den oeffentlichen Preisen
ableitbar. Das Verdecken ist dort Produktentscheidung (Upsell), kein Geheimnisschutz. Echt
geschuetzt sind nur die Kaufpreise und die Handelshistorie, und die liefert der Server gar nicht
erst aus. `may_view_manager(slug)` ist fuer anon ausfuehrbar, damit die Seite weiss, ob sie
verdecken muss; die Funktion gibt nur ueber die Rechte des Aufrufers Auskunft.

**Bulk-Abzug bleibt zu:** Zugriff nur je Manager ueber die RPC, `manager_cards`, `manager_trades`
und `manager_sync` bleiben fuer anon und authenticated gesperrt.

**13.11. — Block 1 (DIVINATION) abgeschlossen, Stand der Lage:** R74–R83 = Block 1 (30.10.–12.11.), Urteil **kein Strike** (Linien ohne Geister-Eintrag: Block 42,1, Saison 219,8; HenryTemo 42 gegen 42,08 nur ein ❌). R83: Cap-Strafe Sorare_Jens −5 (Simón, Anspruch nach 19:00 verpasst, Anweisung "line up a different player" ignoriert; Strafe id 20, Runde 83). **Offen, dringend:** BUG-057 (Geister-Slug `r3hr-7625…`, 7 Zeilen im R79-Step; `purge_manager all_steps` wartet auf Captain-Freigabe, Auto-Modus blockiert Löschungen) – Boards seit R79 wurden von Hand ohne den 11. Eintrag gerechnet, Block 2 würde sonst verzerrt. BUG-058 (`suggestedPenalty` ignoriert Anspruchsfrist). Weekly 2.–8.11. am 09.11. geliefert, die für 26.10.–1.11. und 19.–25.10. nie gepostet. `planned_end_on` für Set 3 weiter leer.

**20.11. — Geister-Slug gelöscht (BUG-057):** `purge_manager r3hr-7625… all_steps` nach Freigabe, Bot-Board stimmt wieder ohne Handkorrektur. Gebucht seit 13.11.: Cap Sorare_Jens −5 (R83), R3HR −5 (R84), Sorare | MA −5 (R85); R88 No-Lineup ParisBoemboem −10 und Sorare_Jens −10 (unentschuldigt, je das erste im Set 3). Beide ❌❌❌ in Block 2 (Auswertung Fr 27.11.). Offen: Härtung BUG-057 (`stateOf` aus neuester Zeile, Alias-Ladefehler), BUG-058 (`suggestedPenalty`/Anspruchsfrist), Weekly 16.–22.11. am Mo 23.11.

**25.11. — Captain: keine verspäteten Strafen.** NICHT gebucht: R89 Cap Namiunk_022 (Nico Williams) und FFGAJ (Jonas Urbig), R90 (21.11., Stage 1) kein Lineup Sorare_Jens (bei Sorare direkt geprüft: 9 Lineups), damit auch kein Strike. Grund: seither weitere Stages gespielt. Hinweis: `posts` prüft nur die letzte Runde; liegen zwischen zwei Abrufen mehrere Runden, bleiben Verstöße der älteren ungemeldet (R89-R92 einzeln prüfen).

**29.11. — Block 2 DIVINATION abgeschlossen, 2 Strikes gebucht (Captain: „Beide Strikes“):** ParisBoemboem (id 6) und Sorare_Jens (id 7), `block_index` 1, `kind: strike`, `expires_after_clean_block: true`. Bedingungen: Paris Block 34 < 44,16, Saison 69 < 86,24, stage-fähig 4/11; Jens 38 / 67 / 2/11. Nach 19.10.-Regel (zwei Strikes = Platz weg) sind beide einen Strike davon entfernt; je 1 unentschuldigtes No-Lineup (R88) zählt im Set, das nächste wäre der zweite Strike. Offen: Weekly 23.–29.11. am Mo 30.11.

**30.11. — BUG-063 behoben und deployt** (`action=blocks`: Saisonwert/-linie je Block nur bis zu dessen letzter Runde). Deploy mit der gecachten CLI 3.3.0 (`%LOCALAPPDATA%\npm-cache\_npx\aa8e5c70f9d8d161\node_modules\.bin\supabase functions deploy squad-poll --yes`); die global installierte 2.78.1 kann `config.toml` seit dem 24.11. nicht mehr lesen (`[local_smtp]`).

**30.11. (2) — Weekly zeigt aktive Strikes** (Vorgabe Captain): Block `🚨 STRIKES SO FAR (2 = out)` unter der Kandidatenzeile in den Strike Conditions; nur gebuchte, nicht verfallene Strikes aktueller Manager. Deployt und geprüft (Paris, Jens je 1, Block 2).

## IDEA-007: Squad-Bot als Angebot auf sorion.pro (Machbarkeit, 30.11.2026)

Frage Jonas: Wie viele Squads koennten wir bedienen, und was braucht man vom Nutzer?
Gemessen am laufenden Betrieb (ein Squad, seit August):

| Groesse | Wert je Squad | Quelle |
|---|---|---|
| Edge-Function-Aufrufe | 432/Tag (144 Poll alle 10 min + 288 Claim-Cron, der ausserhalb 17:30-19:15 sofort abbricht) | cron.job |
| Sorare-Calls | ~165/Tag (nur die Laeufe, die nicht vorher abbrechen) | 1 Call je Poll |
| DB-Anfragen | ~31 REST-Calls je vollem Poll, also ~4.500/Tag | Zaehlung im Poll-Pfad |
| Speicher | ~25 MB in 4 Monaten, davon 18 MB `squad_score_snapshots` (71.698 Zeilen) | pg_stat_user_tables |

**Engpass ist nicht Sorare, sondern unsere Compute-Instanz.** Das Sorare-Limit (200/min,
geteilt) trifft nur, wenn alle Squads in derselben Minute pollen: Cron versetzen loest das.
Die 2 Mio inkludierten Edge-Aufrufe reichen rechnerisch fuer ~150 Squads. Aber 4.500
DB-Anfragen je Squad und Tag auf Micro-Compute sind die Groesse, die INC-005 ausgeloest hat.
**Ehrliche Schaetzung: 10 bis 20 Squads ohne Umbau, 50+ nach Rollup der Score-Snapshots,
weniger REST-Calls je Poll und gestaffelten Poll-Zeiten.**

**Vom Nutzer gebraucht:**
1. **Sorare-OAuth eines Squad-Mitglieds**, KEIN API-Key. Der Bot liest `currentUser.squad`,
   sieht den Squad also durch die Augen dieses Kontos. Der Weg existiert (`sorare-oauth`).
2. **Discord-Webhook-URLs** (Alerts, Lineups, Ticker). Keine Bot-Einladung noetig, der
   Server-Admin legt sie an. Mit Webhook kann der Bot auch `@everyone` pingen.
3. **Zuordnung Sorare-Slug zu Discord-ID** je Mitglied, sonst keine echten Pings.
4. **Ihre Hausregeln**: Cap-Hoehe, Strafpunkte, Fristen. Unsere sind Jonas' Squad-Regeln.

**Der eigentliche Aufwand ist nicht Performance, sondern Mandantenfaehigkeit:** Alle 22
`squad_*`-Tabellen haben KEINE `squad_id`, und `squad_tokens` wird mit `id=eq.1` gelesen.
Jede Abfrage, jede Auswertung und das Schaltpult muessten einen Mandanten kennen.
Dazu kommt: Wir wuerden fremde OAuth-Tokens dauerhaft speichern (Pflichten, Rotation,
Widerruf) und mit einem Webhook `@everyone` auf fremden Servern pingen koennen.

### IDEA-007, Stueckkosten je Bot nach dem Umbau (30.11.2026)

Annahmen nach den drei Anpassungen: Claim-Cron auf das Zeitfenster begrenzen
(`*/5 17-19 * * *` statt `*/5 * * * *`, 36 statt 288 Aufrufe/Tag), Poll-Zeiten gestaffelt,
REST-Calls je Poll von 31 auf ~12 gebuendelt, Score-Snapshots gerollt.

| Posten | Verbrauch je Bot/Monat | Preis ueber dem Kontingent | Kosten je Bot |
|---|---|---|---|
| Edge-Aufrufe | ~5.500 (von 2 Mio inklusive) | 2 USD je Mio | 0,011 USD |
| DB-Speicher | ~2 MB (25 MB/Jahr, von 8 GB inklusive) | 0,125 USD je GB | 0,003 USD |
| Egress | ~150 MB geschaetzt (von 250 GB inklusive) | ~0,09 USD je GB | 0,014 USD |
| **Summe Mengenkosten** | | | **unter 0,03 USD** |

**Solange die Kontingente reichen, ist der Grenzpreis null.** Der Kostentreiber sind die
Compute-Stufen, und die springen in Treppen, nicht linear: Micro ist im Pro-Preis
enthalten (10 USD Guthaben), Small kostet netto +5 USD, Medium +50 USD, Large +100 USD.

Bei welcher Squad-Zahl die Stufe springt, ist NICHT gemessen und laesst sich nur im Betrieb
oder per Lasttest klaeren. Erwartung aus der gemessenen Last (je Bot ~1.700 DB-Anfragen/Tag
nach dem Umbau, gestaffelt also ein gleichmaessiger Strom statt Bursts): Micro traegt
einige Dutzend, Small den unteren dreistelligen Bereich. Daraus:

| Szenario | Compute | Zusatzkosten gesamt | je Bot und Monat |
|---|---|---|---|
| 20 Bots | Micro (enthalten) | 0 USD | ~0,03 USD |
| 50 Bots | Small | 5 USD | ~0,13 USD |
| 150 Bots | Medium | 50 USD | ~0,36 USD |

**Fazit: Infrastruktur ist nicht das Thema, selbst konservativ bleibt es unter 0,50 USD je
Bot und Monat.** Discord und die Sorare-API kosten nichts. Was wirklich kostet, ist die
Pflege: fremde OAuth-Tokens (Rotation, Widerruf), Support fuer fremde Squad-Regeln und die
Haftung, wenn der Bot auf einem fremden Server falsch meldet oder `@everyone` pingt.

**01.12. — Sorare_Jens hat 2 Strikes (Platz weg):** R96 (30.11., Stage 2) kein Lineup, unentschuldigt: Strafe −10 (id 25). 2. gezähltes Fehlen im Set (R88, R96; R90 nicht gezählt) → Strike `missed_lineups`, block_index 2, ohne Verfall (Captain: „buchen“). Zusammen mit dem Block-2-Strike (id 7) = 2 Strikes. **Offen:** Nachfolger nach Regelwerk 7.3 (`squad_successions`) erst, wenn der Captain einen benennt; bis dahin bleibt Jens in den Tabellen.

**03.12. — run bis R98 (02.12., Stage 2 geschafft):** Nichts gebucht. Jens ohne Lineup in R97 und R98 (hat bereits 2 Strikes). R97 (01.12., Stage 1) Cap-Überschreitungen nach Claim-Frist 19:00 laut `report.overCap` (`firstSeen`): Namiunk_022 (Torp, Thomas, Rushworth, Rudoni), McBeast (Torp, Thomas, Rushworth), Sorare | MA (Thomas, Rushworth), andreihaha (Torp). Erst nach R98 bemerkt, daher nach Captain-Regel „keine verspäteten Strafen“ nicht zum Buchen angeboten. `suggestedPenalty` nannte FFGAJ, obwohl rechtzeitig (BUG-058). Weekly 30.11.–06.12. fällig Mo 07.12.

**03.12. (2) — Sorare_Jens ist nicht mehr im Squad, kein Nachfolger.** Board von Hand korrigiert (`_squad_snapshots/posts/posts_R98_ohne_jens.txt`), Annahme: ausgeschieden nach R96, R97/R98 mit 9 Plätzen (wie R55): Block Ø 20,6 / Linie 16,5, Saisonlinie 102,69 (HenryTemo 103, Puffer 0,31), Häkchen unverändert. **Offen:** Der Bot kennt keinen Abgang ohne Nachfolger (`squad_successions.to_slug` ist Pflicht, `computeStandings` führt ihn weiter). Bis zum Umbau zeigen `posts`/`weekly` Jens weiter und rechnen 10 Plätze; Umbau + Deploy erst nach Freigabe des Captains.

**05.12. — run R99 (Stage 3 geschafft 1258,84 / 1060):** Neuzugang **DR1** (offenbar auf Jens' Platz, noch nicht bestätigt). Bot-Ausgabe falsch (BUG-064), Board von Hand korrigiert (`posts_R99_korrigiert.txt`, Annahme Nachfolge ab R99, R97/R98 unbesetzt). Block 3 korrigiert: HenryTemo und Sorare | MA ❌❌❌ (Block endet 10.12.). **Offen beim Captain:** (1) DR1 als Nachfolger eintragen, (2) Cap R99 McBeast −5 (Tom Bischof, Anweisung id 140 nicht befolgt).

**05.12. (2) — DR1 als Nachfolger bestätigt, McBeast bestraft:** `squad_successions` (3, sorare_jens → dr1, from 96, to_after 98) eingetragen; Strafe McBeast −5 Cap R99 (Tom Bischof, id 26). Bot-Posts danach korrekt (Block Ø 25,8 / Linie 20,6; HenryTemo und Sorare | MA ❌❌❌). Weekly Results führen Ausgeschiedene mit Nachfolger nicht mehr (deployt 05.12. nach Freigabe). Offen: BUG-064-Härtung (Neuzugänge erst ab erster eigener Runde).

**08.12. — run R102 (07.12., Stage 2 geschafft):** R101 andreihaha ohne Lineup nicht gebucht (Captain nicht entschieden, seither gespielt). **Offen beim Captain, Cap R102:** ignorierte Anweisungen 143–146 (FFGAJ Odysseas; Enexxx Correia + Odysseas; McBeast Odysseas), nach Ablehnung trotzdem aufgestellt: Sorare | MA (Odysseas, Correia, Suazo), FFGAJ (Fofana). Schon −5 für Sorare | MA ergibt ❌❌❌ in Block 3.

**08.12. (2) — Neue Vorgabe: Strafen direkt buchen, Captain korrigiert** (Skill `squad-leaderboard` angepasst, Strikes weiter nur nach Ja). Gebucht: andreihaha −10 (R101, id 27). Die 8 Cap-Strafen zu R102 (ids 28–35) sofort wieder entfernt: Captain: am 07.12. gab es keinen Player-Cap. Kein Override war gesetzt, der Bot hatte trotzdem Tauschanweisungen verschickt. Die offene Entscheidung oben ist damit erledigt.

### 08.12. (3) — R102: Sorare hat Scores nachträglich korrigiert
- Nach dem ersten Post haben sich die R102-Werte geändert (Stage-Summe 988,05 → 992,58). FFGAJ 322,27 liegt jetzt vor Enexxx 322,06.
- Neu gerendert: FFGAJ 218 (+4), Enexxx 182 (−4), Last Stage Platz 3 = FFGAJ. Keine Strafen geändert.
- Laut Jonas zeigt Sorare selbst FFGAJ trotz mehr Punkten noch hinter Enexxx. Der Bot sortiert nach Score.
- Merken: Scores können sich auch nach `CLAIMED` noch ändern. Bei Rückfragen zuerst neu rendern.

### 08.12. (4) — Entscheidung zu R102: keine Anpassung
- Jonas: Die Korrektur kam nach Sorares Wertung und zaehlt nicht fuer die Platzierung. Der Stand unter (3) wird NICHT verwendet.
- Korrigiert wurde Gabriel Suazo (+1,20; FFGAJ als Captain +1,80), zwischen 10:51 und 12:10 Uhr.
- `posts_R102.txt` ist wieder auf dem gueltigen Stand (FFGAJ 214, Enexxx 186). Rohdaten: `_squad_snapshots/r102_score_correction/`.
- Offen: BUG-065 (Bot uebernimmt die neuen Werte), wartet auf Jonas' Ja zum Deploy. Bis dahin nicht ungeprueft rendern.

### 08.12. (5) — BUG-065 gefixt und deployed (Jonas: "ja deploy")
- Ab R102 zaehlt fuer Platzierungspunkte Sorares `ranking`, nicht der nachtraeglich korrigierte Score.
- Board wieder FFGAJ 214, Enexxx 186; Last Stage Platz 3 Enexxx (angezeigt mit 322,06). `posts_R102.txt` ist aktuell.
- R84, R86, R90 bleiben bewusst unveraendert.

### 09.12. — R103 (08.12., Stage 3 geschafft 1110,97 / 1060)
- Strafe gebucht: id 36, namiunk_022 −5 (cap, Sven Ulreich). Tauschanweisung nach Claim von ParisBoemboem (13:00 MEZ, Frist 18:15 MEZ) nicht befolgt. Kein Cap-Override aktiv.
- Alle 10 Lineups vorhanden. Kein Strike offen (Pariss Block-1-Vorschlag ist der gebuchte, id 6).
- Board: FFGAJ 227 · McBeast 190 · Enexxx 188 · Namiunk 176 · R3HR 140 · andreihaha 134 · HenryTemo 133 · MA 132 · Paris 114 · DR1 85.
- Block 3 endet 10.12., Urteil Fr 11.12.

### 10.12. — R104 (09.12., Stage 4 verfehlt 1071,31 / 1140)
- Keine Strafen: alle 10 Lineups, Cap bei Anpfiff eingehalten (2 Tauschanweisungen befolgt).
- Sorare hat die Werte nach der Wertung nach unten korrigiert (1056,87; zwischen 10:50 und 11:21 Uhr gesehen). Reihenfolge Platz 1–5 gleich. Gepostet wird der Stand der Wertung (Regel 08.12.); die DB behaelt ihn, weil das alte Board nicht mehr gepollt wird.
- Offen: Die Gegenprobe meldet in solchen Faellen "SORARE WEICHT AB", obwohl gepostet werden kann.
- Board: FFGAJ 228 · Enexxx 197 · McBeast 196 · Namiunk 180 · R3HR 145 · HenryTemo 141 · andreihaha 136 · MA 135 · Paris 115 · DR1 94.
- Block 3 endet heute (10.12.), die heutige Runde zaehlt noch. Urteil Fr 11.12.
