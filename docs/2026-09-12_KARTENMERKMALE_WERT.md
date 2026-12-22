# Was ein einzelnes Exemplar wert macht: Level, Spezialedition, Trikotnummer (12.09.2026)

**Frage (Jonas):** Karten unterscheiden sich in Level (0 bis 10), Spezialedition und darin, ob
die Seriennummer der Trikotnummer entspricht. Alle drei erhoehen die Kartenpunkte und damit das
Gewicht in der Vereinssammlung. Sollte der FMV das beruecksichtigen?

> **⚠️ KORREKTUR 13.09.: Der Level-Befund in Abschnitt 1 ist FALSCH.** Level hat bei Classic-Karten
> einen echten Preiseffekt von rund +2,5 % je Level. Siehe Nachtrag "Level, neu gemessen" am Ende.

**Antwort in einem Satz:** Nur die Spezialedition ist den Aufwand wert. Das Level ist nachweislich
wertlos fuer den Kaeufer, und der Trikotnummer-Treffer ist zu selten, um messbar zu sein.

## Datengrundlage

`TokenPrice.card` liefert zu JEDEM vergangenen Verkauf das konkrete Exemplar
(`serialNumber`, `grade`, `xp`, `specialEdition`). 160 meistgehandelte Spieler, 3.188 Verkaeufe,
davon 395 Spezialeditionen.

**Methode:** paarweiser Vergleich INNERHALB derselben Karte, gleiche Verkaufsart, hoechstens
7 Tage auseinander (9.395 Paare). So fallen Zeittrend und Verkaufsart als Stoerfaktoren heraus.
Ohne diese Kontrolle haette man sich leicht getaeuscht: In einer ersten Stichprobe hatten die
aelteren Verkaeufe zufaellig hoehere Level, und der Markt fiel gerade. Naiv ausgewertet haette
das wie ein satter Level-Bonus ausgesehen.

## 1. Level (grade): KEIN Preiseffekt

| Level-Differenz | Paare | Preisunterschied |
|---|---|---|
| +1 | 1.568 | −3,4 % |
| +2 | 250 | +0,7 % |
| +3 | 34 | +4,6 % |

Im Schnitt rund **−0,5 % je Level**, ohne erkennbare Richtung. Das ist Rauschen.

**Warum, und das ist der eigentliche Befund: Beim Transfer wird die XP halbiert.**
Gemessen an echten Karten (`xp` gegen `xpAfterTransfer`):

| XP beim Verkaeufer | nach dem Transfer | Level vorher | nachher |
|---|---|---|---|
| 678 | 339 | 2 | 1 |
| 673 | 336 | 2 | 1 |
| 600 | 300 | 2 | 1 |
| 200 | 100 | 1 | 0 |
| 100 | 50 | 0 | 0 |

Der Bonus faellt entsprechend (1,07 auf 1,06). Der Kaeufer bekommt das Level also gar nicht,
und deshalb bezahlt er es auch nicht. **Level gehoert nicht in den FMV.** Wer es doch einbaut,
baut einen Fehler ein.

## 2. Spezialedition: +6,3 %

425 Paare gleichen Levels, in denen sich nur die Edition unterscheidet: **+6,3 %**.
Das ist ein echter, gerichteter Effekt bei brauchbarer Fallzahl, und Spezialeditionen sind mit
12,4 % der Verkaeufe haeufig genug, um den Durchschnitt zu verschieben.

## 3. Trikotnummer gleich Seriennummer: nicht messbar

Pro Spieler und Rarity gibt es genau EIN passendes Exemplar. Bei Rare (typisch 100 Stueck) ist
das 1 %, bei Limited (1.000) ein Promille. In 3.188 Verkaeufen sind kaum Treffer zu erwarten,
und fuer eine belastbare Zahl braeuchte es ein Vielfaches. Das Merkmal existiert in der API
(`CardCollectionCardScoreBreakdown.shirtMatchingSerialNumber`, Trikotnummer ueber
`anyPlayer.shirtNumber`), lohnt aber erst, wenn wir Kartenmerkmale dauerhaft mitschreiben.

## Empfehlung

1. **Spezialedition einbauen**, zweiseitig: Bei der FMV-Berechnung Verkaeufe von
   Spezialeditionen um den gemessenen Aufschlag nach unten korrigieren, damit sie den Wert
   normaler Exemplare nicht heben. Und umgekehrt im Portfolio auf eine Spezialedition
   aufschlagen. Dasselbe Muster wie `FALLBACK_FACTOR` in v3.6.
2. **Level NICHT einbauen.** Der Befund ist eindeutig und hat einen klaren Grund.
3. **Trikotnummer vertagen**, bis Kartenmerkmale je Verkauf gespeichert werden.

## Der groessere Punkt

Der FMV ist heute ein Wert je (Spieler, Rarity, Eligibility), also ein Durchschnitt ueber
Exemplare. Im Portfolio sieht Jonas damit fuer SEINE konkrete Karte den Durchschnittswert.
Sobald Kartenmerkmale mitlaufen, liesse sich daraus ein Wert je Exemplar machen. Die
Spezialedition waere der erste Baustein, die Seriennummer (niedrige Nummern sind gesucht)
der naechste Kandidat fuer eine Messung.

---

## NACHTRAG (12.09., nach dem Backtest): Der Einbau lohnt NICHT

Oben stand die Empfehlung, die Spezialedition einzubauen. **Der Backtest widerlegt das.**
Der paarweise Vergleich (+6,3 %) misst den Aufschlag bei sonst gleichen Bedingungen. Ob eine
Korrektur die SCHAETZUNG verbessert, ist eine andere Frage, und die Antwort ist nein.

Gemessen auf zwei Datensaetzen, Walk-Forward wie immer, Ziel ist ein Manager-Verkauf:
160 meistgehandelte Karten (3.188 Verkaeufe) und 180 duenn gehandelte (3.515 Verkaeufe,
555 Spezialeditionen).

**Meistgehandelte Karten** (Median, in Klammern der Bias):

| Korrektur | Ziel normal | Basis MIT Spezialedition | Ziel Spezialedition |
|---|---|---|---|
| aus | ±11,6 % (+0,4 %) | **±14,6 % (+0,4 %)** | ±9,9 % (+2,1 %) |
| immer | ±12,1 % (+1,0 %) | ±16,2 % (+2,7 %) | ±10,0 % (+3,8 %) |
| nur bei duenner Basis | ±11,6 % (+0,9 %) | ±15,7 % (+2,3 %) | ±9,7 % (+3,2 %) |

**Duenn gehandelte Karten:**

| Korrektur | Ziel normal | Basis MIT Spezialedition | Ziel Spezialedition |
|---|---|---|---|
| aus | ±26,0 % (−1,5 %) | ±28,6 % (**−4,1 %**) | ±23,7 % (+0,8 %) |
| immer | ±26,4 % (−0,8 %) | ±28,4 % (**−1,0 %**) | ±23,1 % (+2,6 %) |
| nur bei duenner Basis | ±26,2 % (−1,1 %) | ±28,5 % (−1,8 %) | ±23,7 % (+1,2 %) |

**Lesart:**
- Der **Median**, unser Hauptmassstab, verbessert sich NIRGENDS nennenswert. Bei den
  meistgehandelten Karten wird er sogar schlechter.
- Nur der **Bias** bei duenner Basis mit Spezialedition profitiert deutlich (−4,1 auf −1,0 %).
  Genau dort greift das Ausreisser-Trimmen nicht, das erst ab 5 Verkaeufen einsetzt: Bei
  liquider Basis raeumt das Trimmen den Editionsaufschlag ohnehin weg.
- Dieser Gewinn wird aber durch den Bias-VERLUST bei liquiden Karten aufgehoben
  (+0,4 auf +2,3 %). Auch die Variante "nur bei duenner Basis" loest das nicht, weil auch
  liquide Karten Phasen mit duenner Basis haben.
- Ein Aufschlag beim ANZEIGEN einer Spezialedition lohnt ebenfalls nicht: Der Bias bei
  Spezialeditions-Zielen ist mit +2,1 % / +0,8 % schon klein. Der Aufschlag steckt
  groesstenteils bereits im FMV, weil die Basis selbst Spezialeditionen enthaelt.

**Entscheidung: kein v3.7.** Die Formel bleibt bei v3.6. Der Effekt ist real, aber zu klein
und zu uneinheitlich, um die Mehrkomplexitaet zu rechtfertigen: Der Updater muesste je Verkauf
ein weiteres Feld holen und speichern, und die Formel bekaeme eine weitere Fallunterscheidung.

**Was dadurch NICHT erledigt ist:** Der Wert je Exemplar bleibt eine offene, lohnende Idee
(siehe oben). Er scheitert heute nicht an der Formel, sondern daran, dass `manager_cards`
keine Kartenmerkmale speichert. Wer das angeht, misst zuerst die Seriennummer: niedrige
Nummern gelten als gesucht, und anders als Level und Edition ist dieser Effekt noch ungeprueft.

---

## Seriennummer (12.09., Messung auf Wunsch Jonas)

Gleiche Methode, zusaetzlich kontrolliert um Level UND Edition: 17.217 Paare gesamt,
davon 7.820 mit identischem Level und identischer Edition. Beide Datensaetze zusammen
(6.703 Verkaeufe). Normiert, "positiv" heisst also immer: die NIEDRIGERE Nummer ist teurer.

**Die Seriennummer als solche: kein Effekt.** Eine Verdopplung der Nummer aendert den Preis
um 0,0 % (limited, n=1.293 Paare) und 0,0 % (rare, n=1.082).

| Rarity | Vergleich | Paare | Aufschlag der niedrigeren Nummer |
|---|---|---|---|
| limited | 1-10 gegen 11-50 | 78 | 0,0 % |
| limited | 11-50 gegen 51-200 | 539 | 0,0 % |
| limited | 51-200 gegen 201+ | 271 | +1,1 % |
| rare | 1-3 gegen 4-10 | 107 | 0,0 % |
| rare | 4-10 gegen 11-30 | 407 | +1,4 % |
| rare | 11-30 gegen 31+ | 352 | −0,4 % |

**Eine Ausnahme, und zwar eine deutliche: die Nummer 1.**

| Rarity | Aufschlag | Paare |
|---|---|---|
| limited | **+9,7 %** | 26 |
| rare | **+15,7 %** | 68 |

In beiden Raritaeten dieselbe Richtung und eine Groessenordnung, die kein Rauschen mehr ist.
Das ist ein Sammlereffekt: Die #1 einer Auflage ist begehrt, die #2 schon nicht mehr.

**Fuer den FMV trotzdem irrelevant.** Die Nummer 1 macht 0,56 % (meistgehandelt) bis 1,17 %
(duenn gehandelt) der Verkaeufe aus. Backtest mit Abwertung um 12 %:

| Datensatz | Korrektur | Ziel normal | Basis enthielt Nummer 1 |
|---|---|---|---|
| meistgehandelt | aus | ±11,5 % (+0,5 %) | ±20,0 % (n=57) |
| meistgehandelt | an | ±11,5 % (+0,5 %) | ±20,5 % (n=57) |
| duenn | aus | ±25,3 % (−0,8 %) | ±36,7 % (n=40) |
| duenn | an | ±25,3 % (−0,7 %) | ±35,3 % (n=40) |

Der Median bewegt sich auf zwei Nachkommastellen nicht. Die Fallzahlen bei "Basis enthielt
Nummer 1" sind zweistellig und die Bias-Werte dort extrem (+13,5 % / −25,3 %), das ist Rauschen.

## Gesamtbild aller drei Merkmale

| Merkmal | Preiseffekt | In den FMV? | Warum |
|---|---|---|---|
| Level (grade) | ~0 | **nein** | XP wird beim Transfer halbiert, der Kaeufer bekommt das Level nicht |
| Spezialedition | +6,3 % | **nein** | Backtest zeigt keinen Gewinn, das Trimmen raeumt es ohnehin weg |
| Seriennummer allgemein | ~0 | **nein** | kein Effekt vorhanden |
| Seriennummer 1 | +10 bis +16 % | **nein** | real, aber unter 1,2 % der Verkaeufe |

**Die Formel bleibt bei v3.6.** Alle drei Merkmale sind fuer einen Durchschnitt ueber Exemplare
bedeutungslos. Das ist ein Ergebnis, kein Rueckschlag: Es haelt die Formel schlank und ist
jetzt belegt statt vermutet.

**Wo die Merkmale SEHR WOHL hingehoeren: der Wert je Exemplar.** Wer eine #1 besitzt, haelt
10 bis 16 % mehr Wert in der Hand, als das Portfolio heute anzeigt. Dafuer muesste
`manager_cards` die Merkmale mitschreiben (heute: nur card_slug, rarity, in_season, Kaufdaten).
Die Seriennummer steckt bereits im `card_slug` (`<spieler>-<jahr>-<rarity>-<serial>`), waere
also ohne neue Abfrage zu haben. Die Edition braeuchte ein Feld mehr im Portfolio-Sync.


---

## KORREKTUR (13.09.): Level, neu gemessen. Der Trader hat recht, jedenfalls bei Classic

**Anlass:** Ein Trader sagte Jonas, XP mache beim Handeln einen deutlichen Wertunterschied.
Das widersprach Abschnitt 1 ("KEIN Preiseffekt"). Die Nachpruefung zeigt: **Abschnitt 1 ist falsch.**

### Warum die erste Messung nichts fand (zwei Fehler)

1. **Falscher Kartenzustand.** `TokenPrice.card` liefert die Karte so, wie sie HEUTE ist, nicht wie
   sie beim Verkauf war. Eine vor drei Wochen verkaufte Karte hat seitdem beim Kaeufer XP
   gesammelt. Genau das war der "Zufall", den Abschnitt 1 beschreibt ("die aelteren Verkaeufe
   hatten zufaellig hoehere Level"): kein Zufall, sondern der Messfehler selbst.
2. **Preisgleichstaende.** 15 % der Paare haben exakt denselben Preis, fast alle davon Sorare-
   Sofortkaeufe zum Festpreis. Sie ziehen jeden Median auf 0,0 % und verdecken den Effekt.

### Neue Methode

Nur Verkaeufe der **letzten 24 Stunden**: Dort entspricht der heutige Kartenzustand fast genau dem,
was der Kaeufer bekommen hat. 1.000 Karten mit frischen Verkaeufen (`tools/analysen/2026-09-13_xp-frische-verkaeufe.mjs`),
3.819 Verkaeufe, davon 516 Classic mit Saisonjahr. Paare derselben Karte, gleiche Verkaufsart,
**ohne** Preisgleichstaende, ohne Nummer 1 und ohne Spezialedition. Steigung je Level mit
Bootstrap-Konfidenzintervall.

### Ergebnis (nur Manager-Verkaeufe)

| Segment | Paare | hoeheres Level teurer | je Level | 95 %-Intervall |
|---|---|---|---|---|
| **limited/classic, GLEICHE Saison** | 257 | 55 % | **+2,5 %** | +1,3 bis +3,9 % |
| limited/classic, alle | 711 | 57 % | +1,6 % | +0,9 bis +2,3 % |
| limited/classic, gleiche Saison, Level >= 4 | 70 | 67 % | +1,5 % | +0,2 bis +2,8 % |
| limited/in_season, Level 0 gegen 1 | 281 | 50 % | −1,5 % | −4,9 bis +2,0 % |
| limited/in_season, beide Level >= 1 | 60 | 55 % | +3,1 % | +0,5 bis +5,5 % |
| Sorare-Sofortkaeufe | 1.872 | 47 % | −0,6 % | −1,5 bis +0,4 % |
| rare (beide) | < 10 | | zu wenige | |

**Lesart:**
- **Classic: echter Effekt, rund +2,5 % je Level.** Er ueberlebt die Kontrolle auf das Saisonjahr,
  ist also KEIN Alterseffekt (aeltere Karten haben tatsaechlich hoehere Level: 2021/2022 im Mittel
  Level 4,2, 2024/2025 nur 1,4). Grob hochgerechnet ist eine Level-6-Karte rund 15 % mehr wert als
  dieselbe Karte auf Level 0.
- **In-Season: Level 0 gegen 1 bringt nichts.** Ab Level 1 aufwaerts deutet sich ein Effekt an,
  aber auf 60 Paaren. In-Season-Karten erreichen selten hohe Level.
- **Sorare-Sofortkaeufe:** kein Effekt, erwartbar, das sind frisch gepraegte Karten zum Festpreis.
- **Rare:** noch zu wenige frische Verkaeufe fuer eine Aussage.

### Was von Abschnitt 1 stehen bleibt

Die **XP-Halbierung beim Transfer** ist real (eigenes API-Feld `xpAfterTransfer`). Sie erklaert aber
nicht, dass Level wertlos ist, sondern nur, dass der Kaeufer weniger bekommt, als der Verkaeufer hatte.
Bezahlt wird fuer das, was nach der Halbierung uebrig bleibt. Die Aussage "Wer Level einbaut, baut
einen Fehler ein" ist zurueckgenommen.

### Folgen, noch nicht umgesetzt (Entscheidung Jonas)

1. **FMV:** Ob Level in die Formel gehoert, ist eine andere Frage als ob es den Preis beeinflusst
   (Lehre Spezialedition: Effekt real, Backtest trotzdem ohne Gewinn). Noetig vor jeder Entscheidung
   ein Backtest. Dafuer muss der Updater den Kartenzustand ZUM ZEITPUNKT DER ERFASSUNG speichern,
   denn nachtraeglich laesst er sich nicht rekonstruieren.
2. **Wert je Exemplar im Portfolio:** Level ist damit der staerkste bisher gefundene Hebel,
   staerker als Spezialedition (+6,3 % pauschal) und fuer viel mehr Karten relevant als die
   Nummer 1. Das Portfolio muesste dafuer den Kartenzustand je Karte kennen.
3. **Nebenwirkung auf die Seriennummer-Messung:** Dort wurde "gleiches Level" als Kontrolle
   benutzt, mit demselben fehlerhaften Zustand. Da die Seriennummer selbst unveraenderlich ist,
   bleibt der Befund (kein Effekt ausser Nummer 1) plausibel, sollte bei Gelegenheit aber mit
   frischen Verkaeufen bestaetigt werden.
