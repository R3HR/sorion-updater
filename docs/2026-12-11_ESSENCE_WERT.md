# Was ist Essence wert? Schaetzung aus gecrafteten Nutzerkarten (11.12.2026)

## Frage
Craft_LOG sammelt kaum Craft-Daten (fast nur Jonas). Stattdessen: In den gespiegelten Portfolios
(`manager_cards`) steht je Karte die Herkunft. `buy_type = 'SHARDS'` ist eine mit Essence
gecraftete Karte (Sorare nennt Essence intern "shards"). 12.835 solche Karten in 266 Portfolios.

## Modell (Korrektur durch Jonas, 11.12.)
Ein Craft ist ein **Los**: man kann die Sterne nicht waehlen. Jeder Craft kostet 1000 Essence
Grundpreis. Zeigt Sorare an, dass ein Top-Spieler unter den verdeckten Karten liegt, setzen
Spieler alle Hinweise ein (Kaufwert laut Craft_LOG `CLUE_COSTS` standard: best5 1000, Nation 500,
Liga 500, zusammen 2000, ein voll aufgedeckter Craft also rund 3000). Den Hinweis "Highest Tier"
(300) rechnen wir auf Jonas' Wunsch (11.12.) **nicht** mit: selten genutzt, bringt wenig, blaeht
die Kosten nur auf. Oft stammen die Hinweise aus taeglichen Missionen.

Folge fuer die Rechnung: Der Wert von Essence ist der **Erwartungswert des Loses**:
Summe Marktwert aller gecrafteten Karten / Summe eingesetzter Essence. Also Mittelwert, **nicht
Median** (die erste Fassung dieses Dokuments nahm den Median und unterschaetzte damit den Wert
um den Faktor 2,5, weil die Gewinne eines Loses gerade in den seltenen Treffern stecken).

Angenommene Kosten je Craft (nach heutigem `gameplay_tier`): GOAT 3000, STAR 2000, IMPACT 1500,
sonst 1000. Gegenprobe mit GOAT 4000 / STAR 2500: Ergebnis aendert sich um hoechstens 3 %, weil
nur rund 4 % der Crafts 4*/5* sind. **Die Hinweis-Annahme ist damit fast egal.**

## Datenbasis
Saison 2026/27, In-Season, Craft ab 01.08.2026: Limited 3.336, Rare 761, Super Rare 88 Karten.
Wert = FMV aus `price_history` am Craft-Tag (letzter Eintrag bis buy_date + 1 Tag).

## Ergebnis: Euro je 1000 Essence (Erwartungswert am Craft-Tag)

| Seltenheit | gesamt | Aug | Sep | Okt | Nov |
|---|---|---|---|---|---|
| Limited | **4,31** | 5,76 | 4,35 | 2,31 | 1,30 |
| Rare | **13,92** | 11,01 | 17,59 | 14,32 | 4,64 (73 Karten) |
| Super Rare | **~82** (88 Karten) | 77 | 91 | zu wenig | zu wenig |

Durchschnittlicher Marktwert einer gecrafteten Karte: Limited 4,66 EUR, Rare 14,99 EUR,
Super Rare 87 EUR (typische Karte, Median: 1,84 / 5,92 / 31).

## Befunde
1. **Essence verliert im Saisonverlauf**, Limited von 5,76 (August) auf 1,30 (November).
2. **Jackpot-Los:** das beste 1 % der Crafts traegt 18-24 % des Gesamtwerts (z. B. Pedri,
   Raphinha, Kimmich in Limited; Kane, Upamecano in Rare). Ohne das beste 1 %: Limited 3,87 EUR
   statt 4,66 je Karte. Monatswerte sind deshalb unruhig, besonders bei Rare und SR.
3. 4*/5*-Karten sind nur ~4 % der Crafts, tragen aber 22-31 % des Werts.

## Grenzen
- **`gameplay_tier` ist der heutige Stand und nicht sicher die Sterne-Stufe.** Harry Kane und
  Kvaratskhelia stehen auf DNP, das heisst wohl "zuletzt nicht gespielt" (Verletzung), nicht 1*.
  Fuer das Ergebnis kaum relevant (siehe Gegenprobe), fuer eine Auswertung je Sterne-Stufe schon.
- **Nur Karten, die noch im Besitz sind.** Gecraftete und wieder verkaufte Karten fehlen.
  Richtung der Verzerrung unbekannt.
- **Auswahl:** Nutzer und gesuchte Manager, eher aktive Sammler.
- **Super Rare** beruht auf 9 Managern.

## Abfrage
Read-only gegen Produktion, `manager_cards` x `card_prices` (Stufe) x `price_history` (FMV am
Craft-Tag). Kein Schreibzugriff.

## Nachtrag 12.12.: Tageswert live, Super Rare korrigiert
- **Live auf der Marktseite:** Limited 1,34 · Rare 4,79 · Super Rare ~25 EUR je 1000 Essence. Korb: Crafts der letzten
  180 Tage, heutige Preise. `snapshot_essence_value()` per pg_cron 06:05 UTC -> `essence_value_daily`, gelesen ueber
  `essence_market_value()` (Migration 2026-12-12_essence_value.sql).
- **SR-Zahlen oben (~82, Aug 77, Sep 91) und der am 11.12. genannte Tageswert 89 sind NICHT belastbar:** SR In-Season wurde
  von September bis 11.12. nicht neu gerechnet (BUG-067), die Werte beruhten auf Preisen von August.
- **Kartenwert verfeinert:** FMV hoechstens 3x Verkaufsschnitt (BUG-069). Karten ohne FMV zaehlen jetzt mit (das Niedrigere
  aus Verkaufsschnitt und Floor, sonst 0), vorher fielen sie weg, obwohl sie Essence gekostet haben (Rare 9 %, SR 35 %).
- Im SR-Korb (112 Karten, 11 Manager) stammen 45 % von einem einzigen Manager, daher "few crafts" auf der Seite.
