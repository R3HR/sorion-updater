# Handpicked Leaderboard — vollständige Spezifikation

> **Quelle:** Jonas (Captain), 24.08.2026, nach Runde 21; **fortgeschrieben bis 24.09.2026**.
> **Maßgeblich** für alle Squad-Regeln. Bei Widersprüchen zu älteren Notizen in HANDOFF.md
> gilt dieses Dokument. Umsetzung im Bot: Edge Function `squad-poll` (siehe HANDOFF.md → Squad-Manager).
>
> **Neu seit dem 24.08.:** Kapitel 15 (Sets), 16 (Blöcke und Strikes) und 17 (aktuelle
> Discord-Formate). Kapitel 18 führt alle Änderungen mit Datum. Die Kapitel 1–13 gelten
> unverändert weiter; Kapitel 14 ist historisch (Set 1 ist beendet).

---

## 1. Grundidee

Wir spielen Sorare **Set** (PvE). Pro Runde stellt jeder der 10 Manager ein Team aus
5 Karten auf und erzielt einen **Score** (Dezimalzahl, z. B. 474,10). Das Spiel selbst
wertet nur den **Squad Score** = Summe der 3 besten Team-Scores gegen ein Stage-Ziel.

Das **Handpicked Leaderboard** ist unser eigener, zusätzlicher Wettbewerb obendrauf:
Es verteilt Punkte für die Platzierung innerhalb des Squads, belohnt die 3 Stage-
Contributor und bestraft Regelverstöße. Es hat mit Sorares eigener Wertung nichts zu tun.

---

## 2. Datenmodell

### 2.1 Manager
```
Manager {
  name: String            // exakt wie in Sorare, z.B. "Sorare | MA", "Namiunk_022"
  joinedAtRound: Int      // 1 für die Gründer, 2 für McBeast und Sorare | MA
  totalPoints: Int        // Leaderboard-Punkte kumuliert
  scoreSum: Decimal       // Summe aller Runden-Scores (für Ø)
  roundsPlayed: Int       // Anzahl gewerteter Runden (inkl. 0-Runden!)
}
```

### 2.2 Runde
```
Round {
  number: Int
  date: Date              // Spieltag (nicht Auswertungstag)
  cycle: Int              // laufender Stage-Zyklus
  stageAttempted: 1..5
  squadScore: Decimal     // Summe der 3 besten Scores
  cleared: Boolean
  results: [ { manager, score: Decimal|null, lineupSubmitted: Boolean } ]
  capSuspended: "none" | "all" | "GK"   // Aussetzung durch Captain, siehe 6.6
}
```

### 2.3 Lineup (für den Cap-Check — kommt aus der Sorare-API)
```
LineupEntry {
  manager: String
  round: Int
  playerId: String        // realer Spieler, NICHT die Karte
  cardRarity: String      // Standard | Shiny | Holo | Holo Action Shot
  cardBonusPercent: Decimal  // maßgeblich ist DIESER Wert, nicht die Rarity-Bezeichnung
  position: "GK"|"DF"|"MD"|"FW"
  submittedAt: Timestamp  // Zeitpunkt der Aufstellung DIESES Spielers
}
```
`submittedAt` ist der Schlüssel für die Cap-Logik. Ohne Zeitstempel ist die Regel
nicht sauber anwendbar (siehe 6.4).

---

## 3. Stage-System (Zyklen)

### 3.1 Ziele — konstant, in jedem Zyklus identisch

| Stage | Ziel (Squad Score) | Bonus für Contributor |
|---|---|---|
| 1 | 700 | +1 |
| 2 | 980 | +2 |
| 3 | 1060 | +3 |
| 4 | 1140 | +4 |
| 5 | 1280 | +5 |

### 3.2 Ablauf
- Ein Zyklus startet immer bei **Stage 1**.
- **Pro Runde wird genau EINE Stage versucht** — auch wenn der Squad Score das Ziel
  weit überschreitet. Beispiel R1: 1023,08 clearte nur Stage 1 (700), nicht gleich Stage 2.
- `squadScore >= ziel` → **cleared**, nächste Runde versucht die nächste Stage.
- `squadScore < ziel` → **failed**, der Zyklus endet. Die nächste Runde beginnt einen
  **neuen Zyklus bei Stage 1**.
- Nach Stage 5 (gecleart) beginnt ebenfalls ein neuer Zyklus bei Stage 1.

### 3.3 Pseudocode
```
if squadScore >= TARGET[currentStage]:
    cleared = true
    awardStageBonus(top3Managers, BONUS[currentStage])
    currentStage = (currentStage == 5) ? 1 : currentStage + 1
    if currentStage == 1: cycle += 1
else:
    cleared = false
    // KEIN Bonus für niemanden
    currentStage = 1
    cycle += 1
```

**Wichtig:** Bei einer verfehlten Stage bekommt **niemand** einen Bonus — auch die
3 Besten nicht. Belegt in R10, R14, R16, R21.

---

## 4. Punktevergabe pro Runde

### 4.1 Placement Points (nach Score sortiert, absteigend)

| Platz | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
|---|---|---|---|---|---|---|---|---|---|---|
| Punkte | 10 | 9 | 8 | 6 | 5 | 4 | 3 | 2 | 1 | 0 |

Beachte den Sprung: Platz 3 → 4 kostet 2 Punkte, alle anderen Schritte 1 Punkt.
Das macht die Top 3 überproportional wertvoll.

**Späte Score-Korrekturen (Captain 08.12.):** Korrigiert Sorare Scores, nachdem die Stage
gewertet ist, ändert das die Platzierung nicht. Ab R102 zählt Sorares `ranking` (Stand der
Wertung), auch für den Stage Bonus.

### 4.2 Stage Bonus
Nur die **3 Manager, deren Scores den Squad Score gebildet haben** (= Platz 1–3 der
Runde), bekommen den Bonus der geclearten Stage. Der Bonus ist **nicht kumulativ**:
Bei Stage 3 gibt es +3, nicht +1+2+3.

### 4.3 Rundenpunkte
```
rundenPunkte = placementPoints + stageBonus - penalties
```
Der Wert kann negativ werden (z. B. Platz 10 mit Cap-Verstoß = 0 − 5 = −5).

---

## 5. Strafen

### 5.1 Kein Lineup abgegeben

| Fall | Leaderboard | Ø-Wertung |
|---|---|---|
| unentschuldigt | **−5** | zählt als **0-Runde** |
| entschuldigt (vorher angekündigt) | **0** | zählt als **0-Runde** |
| noch nicht im Squad | keine Wertung | zählt gar nicht |

**Eskalation:** Beim **2. unentschuldigten** Fehlen muss der Bot den Captain
benachrichtigen → Verwarnung. Zähler pro Manager mitführen.

### 5.2 Cap-Verstoß

| Zeitraum | Strafe |
|---|---|
| 10.08.–23.08.2026 | −2 |
| ab 24.08.2026 | **−5** |

Altfälle werden **nicht** rückwirkend angepasst. Der Bot muss die Strafe nach dem
**Spieltag** der Runde bestimmen, nicht nach dem Auswertungstag.

---

## 6. Der Player Cap — die komplizierteste Regel

### 6.1 Kern
Kein realer Spieler darf in mehr als **4 der 10 Lineups** einer Runde stehen. Gezählt
wird der reale Spieler, nicht die Karte — verschiedene Seltenheiten desselben Spielers
zählen zusammen.

### 6.2 Wertigkeit
Die 4 wertvollsten Kopien behalten ihren Platz. Wertigkeit = **angezeigter %-Bonus auf
der Karte** (inkl. Collection-Bonus), nicht die Seltenheitsstufe an sich. Reihenfolge
typischerweise Standard 0% < Shiny < Holo < Holo Action Shot, aber **immer den
tatsächlichen %-Wert vergleichen**.

Bei exakt gleichem %-Bonus: Der Manager mit der **niedrigeren Leaderboard-Platzierung**
hat Vorrang (Ausgleichsmechanik — der Schlechtere darf behalten).

### 6.3 Claim-Verfahren

> **⚠️ ÜBERHOLT seit der Squad-Ansage vom 24.08.2026.** Der **Bot claimt automatisch**
> („the new bot now claims lineups for you"). Ein manueller Post ist nicht mehr nötig;
> der Bot-Post IST der Claim. Der Absatz unten dokumentiert nur noch das alte
> Verfahren, nach dem die Altfälle bis R21 bewertet wurden.
>
> Weiterhin gültig aus der Ansage:
> - Claims richten sich nach dem **höchsten Bonus %**, nicht nach der Seltenheit.
> - Bei gleichem Bonus % entscheidet die **Leaderboard-Platzierung** (tiefer platziert behält).
> - Frist **19:00**. Startet ein Spiel des Betroffenen früher, muss der Claim
>   **mindestens 35 Minuten vor dessen Anpfiff** stehen (bis 10.12.2026: 30 Minuten,
>   Beispiel B der Ansage: Betroffener spielt 18:30 → Claim bis 17:55, obwohl der
>   Spieler selbst erst 04:30 spielt). **Warum 35 statt 30 (Entscheidung Jonas 10.12.):**
>   Sorare liefert keinen Abgabe-Zeitstempel, wir sehen nur, wann der Poller eine
>   Aufstellung erstmals erblickt, im Claim-Fenster bis zu 5 Minuten später. Diese
>   Unschärfe wird der Frist VORGESCHALTET statt dem Betroffenen von der Tauschzeit
>   abgezogen: Er behält seine vollen 30 Minuten, und wer knapp vor der Frist
>   aufstellt, wird nicht mehr für Sekunden bestraft (BUG-050).
> - Cap-Strafe ab 24.08.: **-5** statt -2.
> - **Bestaetigt 10.10.2026 (Captain):** Die Frist bleibt individuell. Ist ein Claim gegen
>   den Schwaechsten zu spaet, ist er ungueltig - **keine Umlenkung** auf den Naechstschwaecheren.
>   Endet die Frist gegen einen Manager vor 19:00, warnt der Bot 30 Minuten vorher in #lineups,
>   welche seiner Kopien danach nicht mehr geclaimt werden koennen.

*Altes Verfahren (bis 23.08.):*
- Post im Kanal **#Lineup** mit **@-Mention** des Managers, der tauschen muss
- **Deadline: 19:00 Uhr am Tag des Rundenschlusses**
- Kein Post = kein Claim. Zu später Post = kein Claim.

### 6.4 Wer zahlt — Entscheidungsbaum
```
1. Zähle Aufstellungen pro realem Spieler in dieser Runde.
2. Für jeden Spieler mit count > 4:
   a. Sortiere die Aufsteller nach submittedAt (aufsteigend).
   b. Die ersten 4 sind IMMER safe — unabhängig von ihrer Seltenheit.
   c. Jeder ab Position 5 ohne gültigen Claim bekommt EIGENE Strafe.
      → Bei 6 Kopien zahlen also ZWEI Manager (Beispiel R17).
   d. Mit gültigem Claim (rechtzeitig + höherer %-Bonus): keine Strafe für den
      Claimenden; der gementionte Manager muss tauschen. Tauscht er nicht,
      zahlt ER.
3. Fallback, falls submittedAt NICHT ermittelbar ist:
   → Strafe an den Manager mit dem NIEDRIGSTEN %-Bonus unter allen Kopien.
   → Bei Gleichstand: an den Manager mit der HÖCHSTEN Leaderboard-Platzierung.
```

**Hinweis:** Seit dem API-Tracking (ab 24.08.) sollte Schritt 3 nie mehr greifen —
die Zeitstempel liegen vor. Die Klausel bleibt nur als Notfall bestehen.

### 6.5 Keine nachträglichen Ausnahmen
Die Höhe der Stage, die Wichtigkeit des Teams für den Stage-Clear oder gute Absichten
sind **irrelevant**. Der Bot verbucht immer. (Verbindliche Captain-Entscheidung vom 19.08.)

### 6.6 Aussetzung durch den Captain
Der Captain darf den Cap **nur im Voraus** aussetzen, wenn das Slate objektiv
unspielbar ist:
- **komplett** (Präzedenzfall R16: nur 2 Spiele im Slate)
- **positionsweise** (Präzedenzfall R19: nur Torhüter ausgesetzt)

Im Post erscheint dann `ℹ️ Player cap suspended for this round` bzw.
`… for goalkeepers this round`.

**So wird ausgesetzt (Verfahren, erprobt 30.11.2026):** Eine Zeile in `squad_overrides`
mit der `step_id` der laufenden Runde. Fuer eine KOMPLETTE Aussetzung
`kind='cap', value='99'` statt vier `position_exempt`-Zeilen: Der Wert ersetzt in allen
drei Code-Pfaden von `squad-poll` die Konstante CAP (Live-Meldungen, `overview`,
Strafen-Pfad), und weil niemand 99 Kopien hat, entfaellt auch die Meldung
"X / X managers, no longer available". Ohne `step_id` gilt ein Override DAUERHAFT,
also immer die Runde eintragen.

> **Praezedenzfall R… (30.11.2026):** Nur EIN Spiel im Slate. Captain setzt den Cap fuer
> diesen Tag komplett aus (`squad_overrides` id 2, Step `BoardStep:3c664f4a`). Stand bei
> der Aussetzung: 4 Manager aufgestellt, Leandro Cabrera bereits 4x. Ohne Aussetzung
> waere sofort die Limit-Meldung und beim fuenften Aufsteller eine Tauschanweisung
> rausgegangen. Reiht sich ein neben R16 (nur 2 Spiele, komplett) und R19 (nur GK).

---

## 6.7 Schaltpult fuer Benachrichtigungen (ab 30.11.2026)

`railway run -s "Updater Limited" node tools/squad-notify.mjs` zeigt alle Kanaele des
Bots und schaltet sie einzeln ab: dauerhaft, bis Mitternacht oder nur fuer die laufende
Runde. Kein Deploy noetig, der Bot liest `squad_notify_switches` bei jedem Lauf.

| Kanal | Was verstummt |
|---|---|
| `cap` | Tauschanweisungen, "4/4 belegt", Claim-Fristen |
| `cap_gk` | nur Torhueter: sie zaehlen dann nicht gegen den Cap |
| `lineup` | "X has set their line-up" |
| `reminder` | Abend-Erinnerung vor Claim-Schluss |
| `ticker` | Live-Ticker |
| `target` | Ziel erreicht/verpasst |
| `no_lineups_today` | Sonderfall, siehe unten |

**Im Browser, LOKAL (ab 03.12.2026):**

    railway run -s "Updater Limited" node tools/squad-console.mjs

startet `http://127.0.0.1:7788/` und oeffnet den Browser. Gleiche Wirkung wie das CLI,
nur mit Schaltern. `tools/squad-console.html` ist die Seite, `squad-console.mjs` der
Server dazu.

**Der Bot sagt jeden Schalterwechsel an (seit 03.12.2026):** Beim naechsten Lauf
erscheint im Lineup-Kanal eine ruhige Zeile ohne Ping, etwa
`🔕 **Cap messages**: off for this round. Reason: ...`, beim Zurueckschalten
`🔔 **Cap messages**: back on.` Bei `cap` steht ausdruecklich dabei, dass die REGEL
weiter gilt und am Rundenende gestraft wird, bei `cap_gk`, dass Torhueter wirklich
ausgenommen sind. Ohne diesen Hinweis waere ein stummer Kanal eine Falle: Wer sich auf
die Warnungen verlaesst, laeuft hinein.

**Falle (03.12., gefixt):** Beide Ansagen (Schalterwechsel UND die @everyone-Meldung
"No line-ups today") standen zuerst INNERHALB der Step-Schleife, also hinter
`if (isActive && ...)`. Jonas schaltete um 11:45 den Spieltag ab, es lief keine Runde,
und es kam nichts. Genau dann ist die Ansage am wichtigsten. Sie laufen jetzt VOR der
Schleife, einmal je Lauf, mit einem Schluessel aus Kanal und `updated_at` (bzw. dem
Berliner Tag), und nur fuer Wechsel der letzten 6 Stunden, damit ein Deploy nicht alle
Kanaele auf einmal meldet.

**Warum lokal und nicht auf sorion.pro (Ansage Jonas 03.12.):** Das Schaltpult ist ein
Betreiber-Werkzeug fuer EINEN Squad, kein Produktteil. Lokal braucht es keinen Login,
kein Gate und keine oeffentlich aufrufbare Funktion. Der Prozess haelt den Service-Key
aus der Umgebung, die Seite selbst kennt keine Zugangsdaten, und der Server lauscht nur
auf 127.0.0.1, ist also auch im eigenen WLAN nicht erreichbar.

Der erste Anlauf lag als `sorion.pro/squad.html` mit Captain-Gate oeffentlich (Migration
`2026-12-03_squad_switches_rpc.sql`). Seite und RPCs sind zurueckgebaut
(`..._rpc_drop.sql`): eine oeffentlich aufrufbare Funktion ist Angriffsflaeche, auch
eine gegatete.

Ohne Rueckfragen: `--list`, `--aus cap --runde --grund "nur 1 Spiel"`, `--an cap`.
Zeitraeume: `--runde` (nur dieser BoardStep), `--heute` (bis Mitternacht Berlin),
ohne beides dauerhaft. Fehlt ein Eintrag, ist der Kanal AN: ein vergessener Schalter
darf den Bot nie still machen.

**"Spieltag findet statt" auf NEIN** (`no_lineups_today` aus) ist der Fall "heute stellen
wir nicht auf": Der Bot schreibt EINE `@everyone`-Ansage in den Lineup-Kanal
("No line-ups today", mit dem eingegebenen Grund) und haelt danach Cap-, Lineup- und
Erinnerungsmeldungen zurueck. Ticker und Zielmeldung laufen weiter, damit eine doch
noch gewertete Runde nicht unbemerkt bleibt.

**Abgrenzung zu 6.6:** Der Schalter macht den Bot STILL, das Override aus 6.6 hebt die
REGEL auf. Wer den Cap aussetzt, nimmt das Override (dann entfallen auch die Strafen am
Rundenende). Wer nur den Laerm nicht will, die Regel aber behalten moechte, nimmt den
Schalter. Beides gleichzeitig ist unnoetig.

---

## 7. Durchschnitte (Ø)

### 7.1 Saison-Ø
```
saisonØ = scoreSum / roundsPlayed
```
- `roundsPlayed` zählt **alle** Runden ab Squad-Eintritt, auch die mit 0 (kein Lineup).
- Manager, die später dazukamen, haben entsprechend weniger Runden (McBeast und
  Sorare | MA starten bei R2 → nach R21 haben sie 20 Runden, alle anderen 21).
- Rundung: **2 Nachkommastellen**, Dezimal**komma**.

### 7.2 Squad-Ø
```
squadØ = summe(alle squadScores) / anzahlRunden
```

### 7.3 Neues Mitglied
Ein Ersatzmanager **übernimmt den Punktestand** seines Vorgängers, sein **Ø startet
aber bei null** (scoreSum = 0, roundsPlayed = 0).

---

## 8. Tiebreak

Bei **gleicher Punktzahl** entscheidet der **höhere Ø**:
- Gesamt-Leaderboard → Saison-Ø
- Weekly → Wochen-Ø

Der Bot muss das **vor jeder Ausgabe** prüfen. Das ist die häufigste Fehlerquelle.
```
sort by (totalPoints DESC, seasonAverage DESC)
```

---

## 9. Weekly Results

- Wird **jeden Montag** gepostet, unaufgefordert.
- Periode: **Montag bis Montag**. Eine Runde gehört zu der Woche, in der sie
  **gespielt** wurde (nicht ausgewertet). Eine Runde vom Sonntag, die Montag früh
  ausgewertet wird, gehört noch zur alten Woche; eine Runde vom Montag gehört zur neuen.
- **Wochenpunkte** = Summe der Rundenpunkte (inkl. Bonus und Strafen) aller Runden
  der Periode.
- **Wochen-Ø** = Mittel der Scores dieser Runden (0-Runden zählen mit).
- Nach dem Post wird der Zähler auf null gesetzt.
- Die Anzahl Runden schwankt (bisher 4–6 pro Woche) und wird im Post ausgewiesen.

---

## 10. Discord-Ausgaben

Alle Posts sind **auf Englisch**, alle Zahlen mit **Dezimalkomma**, alle Blöcke als
Code-Block (Triple-Backticks). Trennlinie = 36× `━`. Keine Farben, keine Markierung
des 90-Punkte-Status.

### 10.1 Gesamt-Leaderboard → Kanal *Leaderboard*

> Der Aufbau unten ist der Stand vom 24.08. Das heutige Leaderboard trägt zusätzlich
> die drei Bedingungs-Kästchen und die Blockzeilen — siehe **17.1**.

```
🏆 HANDPICKED LEADERBOARD
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
🥇 ParisBoemboem  147 pts  Ø 356,66  –
🥈 Sorare | MA    127 pts  Ø 349,05  –
🥉 Sorare_Jens    126 pts  Ø 342,98  –
4️⃣ andreihaha     122 pts  Ø 326,76  –
5️⃣ FFGAJ          117 pts  Ø 338,39  ▲2
6️⃣ JR3HR          114 pts  Ø 331,10  ▼1
7️⃣ MaisonPanda    109 pts  Ø 311,43  ▼1
8️⃣ McBeast        105 pts  Ø 334,89  –
9️⃣ Enexxx          76 pts  Ø 303,71  –
🔟 Namiunk_022     65 pts  Ø 298,94  –
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
⭐ STAGE CLEARS
⭐         x5
⭐⭐        x4
⭐⭐⭐       x4
⭐⭐⭐⭐      x3
⭐⭐⭐⭐⭐     x1
📊 Squad Ø: 1161,94 PKT
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Last Update: 24.08.2026
```

**Formatregeln:**
- Rang-Emojis in dieser Reihenfolge: `🥇 🥈 🥉 4️⃣ 5️⃣ 6️⃣ 7️⃣ 8️⃣ 9️⃣ 🔟`
- Name: linksbündig, auf **13 Zeichen** aufgefüllt, danach **2 Leerzeichen**
- Punkte: **3 Zeichen rechtsbündig**, dann ` pts`, dann 2 Leerzeichen
- `Ø ` + Wert mit 2 Nachkommastellen, dann 2 Leerzeichen
- Bewegung gegenüber der Vorrunde: `▲N`, `▼N` oder `–`
- Stage-Clears-Block: **untereinander**, kumuliert über die ganze Saison. Sterne +
  Leerzeichen so, dass die x-Zähler bündig stehen (1 Stern + 9 Leerzeichen, 2 + 8,
  3 + 7, 4 + 6, 5 + 5)
- Trennlinie **vor** „Last Update"

### 10.2 „Last Stage"-Post → Kanal *General Chat*

> Zwei Abweichungen im heutigen Format: Sterne stehen **nur hinter dem Doppelpunkt**,
> und gebuchte Strafen stehen als eigene Zeile darunter — siehe **17.2**.

```
🏅 LAST STAGE
🥇 FFGAJ          474,10 PKT  +10
🥈 andreihaha     407,82 PKT  +9
🥉 Sorare_Jens    391,95 PKT  +8
❌ Stage Failed (1273,87 / 1280)
ℹ️ 6,13 points short — back to Stage 1
```

Zeilenbausteine:

| Situation | Zeile |
|---|---|
| Stage gecleart | `⭐ Stage Cleared: ⭐⭐⭐ (Stage 3 — 1254,07 / 1060)` |
| Stage verfehlt | `❌ Stage Failed (1273,87 / 1280)` |
| kein Lineup, unentschuldigt | `❌ No lineup: <Name> (-5)` |
| kein Lineup, entschuldigt | `⚪ No lineup (excused): <Name>` |
| Cap-Verstoß (eine Zeile je Verstoß) | `⚠️ Player cap violated: <Name> (-5)` |
| Kontext zum Cap-Fall | `ℹ️ Messi in 6 lineups, no claims posted` |
| Cap ausgesetzt | `ℹ️ Player cap suspended for this round` |

`+XX` hinter dem Score = die **Rundenpunkte inklusive** Bonus und Strafen.

### 10.3 Weekly Results → Kanal *General Chat*, montags
```
📆 WEEKLY RESULTS (17.08.–24.08.)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
🥇 FFGAJ          +48  Ø 380,20
🥈 Sorare_Jens    +48  Ø 378,51
🥉 MaisonPanda    +40  Ø 350,69
4️⃣ ParisBoemboem  +38  Ø 368,72
5️⃣ Sorare | MA    +32  Ø 352,79
6️⃣ andreihaha     +31  Ø 355,86
7️⃣ Enexxx         +30  Ø 340,97
8️⃣ Namiunk_022    +19  Ø 302,94
9️⃣ McBeast        +16  Ø 316,63
🔟 JR3HR          +10  Ø 314,62
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Rounds this week: 6
```

---

## 11. Ablauf einer Auswertung (Reihenfolge zwingend einhalten)
```
 1. Scores aller 10 Manager einlesen.
 2. Fehlende Lineups identifizieren → entschuldigt oder nicht? (Captain fragen,
    außer vorher angekündigt) → Missed-Lineup-Zähler hochsetzen,
    bei Zähler == 2 den Captain benachrichtigen.
 3. Squad Score = Summe der 3 höchsten Scores.
 4. Aktuelle Stage aus dem Zyklus-State bestimmen → cleared / failed.
 5. Cap-Check STILL durchführen (nicht laut mitdenken, erst rechnen):
    Aufstellungen je realem Spieler zählen, Über-Cap-Fälle nach 6.4 auflösen.
    Bei fehlenden %-Boni: beim Captain nachfragen, NIEMALS aus dem
    Ergebnis-Screenshot raten (Seltenheiten sind dort nicht zuverlässig lesbar).
 6. Rundenpunkte je Manager: Placement + Bonus − Strafen.
 7. Totale, scoreSum, roundsPlayed, Wochenzähler fortschreiben.
 8. Sortieren mit Tiebreak (Punkte, dann Ø). Bewegungspfeile aus dem
    Vergleich zur Vorrunden-Platzierung.
 9. Blöcke rendern und ausgeben. Montags zusätzlich Weekly.
10. State persistieren.
```

---

## 12. Verifikationsbeispiel — Runde 21 (23.08.2026)

Der Bot sollte mit diesen Eingaben exakt die Ausgaben aus Abschnitt 10 erzeugen.

**Eingabe:** FFGAJ 474,10 · andreihaha 407,82 · Sorare_Jens 391,95 · Enexxx 370,19 ·
ParisBoemboem 352,77 · Sorare | MA 338,68 · Namiunk_022 331,39 · JR3HR 327,31 ·
MaisonPanda 275,35 · McBeast 242,71. Zyklus 5, Stage 5. Alle 10 haben aufgestellt.

**Rechnung:**
- Squad Score = 474,10 + 407,82 + 391,95 = **1273,87**
- Ziel Stage 5 = 1280 → **1273,87 < 1280 → failed**, kein Bonus, Zyklus 6 startet bei Stage 1
- Cap: Joan García 4×, Eric García 4×, Almirón 4×, Yamal 4×, Hakimi 3×, Haaland 3×,
  Neves 3× → **kein Verstoß**
- Punkte = reine Placement Points: 10 / 9 / 8 / 6 / 5 / 4 / 3 / 2 / 1 / 0
- Squad-Ø = 24400,80 / 21 = **1161,94**

---

## 13. Fallstricke, die in der Praxis Fehler verursacht haben

1. **Tiebreak vergessen.** Passiert am häufigsten. Immer nach Ø nachsortieren, auch im Weekly.
2. **Bonus bei verfehlter Stage vergeben.** Bei `failed` bekommt niemand etwas.
3. **Mehrere Stages in einer Runde clearen.** Es ist immer genau eine.
4. **Seltenheit aus dem Ergebnis-Screenshot ablesen.** Nicht zuverlässig — %-Boni beim
   Captain erfragen oder aus der API ziehen.
5. **0-Runden aus dem Ø herauslassen.** Ein nicht aufgestelltes Team zählt als 0 und
   senkt den Schnitt.
6. **Nur einen Manager bestrafen, obwohl 6 Kopien im Spiel waren.** Jeder unangekündigte
   Über-Cap-Aufsteller zahlt einzeln.
7. **Strafhöhe nach Auswertungstag statt Spieltag bestimmen.** Der Stichtag 24.08.
   bezieht sich auf den Spieltag.
8. **Cap-Zählung laut mitdenken.** Erst still durchrechnen, dann das fertige Ergebnis
   ausgeben — halbfertige Verdachtsmomente sorgen für unnötige Diskussionen.

---

## 14. Kontext, den der Bot kennen sollte

> **Historisch.** Set 1 endete am 07.09.2026, die 90-Punkte-Schwelle war an dieses Set
> gebunden. Der laufende Stand steht in Kapitel 15.


- Der Set läuft bis **07.09.2026**. Danach beginnt ein neues Set **um echtes Geld**.
- Öffentlich angekündigt: Wer bis **06.09.** keine **90 Leaderboard-Punkte** hat,
  verliert seinen Platz im Squad. Der Bot führt diesen Status **nur intern** mit —
  im Discord-Post erscheint **keine** Markierung.
- Angekündigte Regeln werden **nie rückwirkend verschärft oder gelockert**. Änderungen
  gelten ab Ankündigung, in der Regel ab dem folgenden Montag.

---

## 15. Sets

Ein **Set** ist der Wertungszeitraum des Leaderboards — **nicht** ein Sorare-Board.
Sorare ersetzt das Board, sobald alle fünf Stages gewonnen sind; in Set 1 geschah das
dreimal mitten im Set. Ein Boardwechsel legt deshalb **nie** ein Set an.

| Set | Name | Zeitraum | Block-Anker (Montag) |
|---|---|---|---|
| 1 | Set 1 | 21.07.–07.09.2026 | 20.07.2026 |
| 2 | Hyperglitch | seit 08.09.2026, geplantes Ende 29.10.2026 | 07.09.2026 |

- **Punkte und Ø starten mit jedem Set bei null.** Der Endstand des Vorsets bleibt
  erhalten und wird nur noch an zwei Stellen benutzt: als Saisonwert im ersten Block
  (16.2) und als Begründung eines übernommenen Strikes (16.4).
- **Rundennummern:** `round_no` läuft global durch (Strafen, Historie und Dedup-Schlüssel
  hängen daran), `set_round_no` zählt zusätzlich je Set ab 1.
- Sets werden **ausschließlich vom Captain** geöffnet und geschlossen (`action=set_admin`).
  `planned_end_on` begrenzt nur den letzten Block, `ended_on` schließt das Set wirklich ab.
  Ein geschlossenes Set erzeugt keine Strike-Vorschläge mehr.

---

## 16. Blöcke und Strikes

### 16.1 Blöcke
Ein **Block** umfasst **14 Tage**, gerechnet ab dem Montag vor dem Set-Start
(`set_start_monday`). Block 1 von Hyperglitch lief vom **07.09. bis 20.09.2026**,
ausgewertet wird am Montag danach. Der letzte Block eines Sets endet mit dem Set,
nicht mit dem 14-Tage-Raster.

### 16.2 Die drei Bedingungen
Ein Strike entsteht **nur, wenn alle drei** Bedingungen in demselben Block reißen.
Jede wird einzeln ausgewiesen (Wert, Linie, Abstand), damit ein Strike gegenüber dem
Betroffenen belegbar ist.

| # | Bedingung | Linie |
|---|---|---|
| 1 | **Blockpunkte** unter der Linie | 80 % des Punkte-Ø aller Manager in diesem Block |
| 2 | **Saisonwert** unter der Linie | 80 % des entsprechenden Ø |
| 3 | **Stage-fähig** in weniger als der Hälfte der Blockrunden | halbe Rundenzahl, aufgerundet |

- **Stage-fähig** heißt: der eigene Score erreicht rechnerisch ein Drittel des
  Stage-Ziels dieser Runde.
- Benötigte stage-fähige Runden = aufgerundete Hälfte: 7 Runden → 4, 9 → 5, 12 → 6.
- **Saisonwert im ERSTEN Block eines Sets** (Entscheidung Captain, 16.09.2026):
  **Blockpunkte + Endstand des Vorsets**, verglichen mit 80 % des Mittels derselben
  Summe. Grund: Im ersten Block wäre der laufende Saisonstand mit dem Blockstand
  identisch — Bedingung 2 wäre eine Kopie von Bedingung 1 und damit wirkungslos.
  Gleichzeitig soll die Leistung aus dem Vorset weiterzählen.
  **Ab Block 2 fällt das Vorset heraus**, dann zählt allein die laufende Set-Tabelle.
- Ein Manager **ohne Eintrag im Vorset** (Neuzugang) reißt Bedingung 2 nicht.

### 16.3 Wer bucht
Der Bot **schlägt vor** (`proposedStrikes`) und bucht nie von allein — wie bei Strafen
entscheidet ausschließlich der Captain (`action=strikes, op=add`).

### 16.4 Strike-Konto
- `block_index` = der Block, in dem der Strike **erworben** wurde. **−1 = Übertrag aus
  dem Vorset**, aktiv ab Block 0.
- Ein Strike mit `expires_after_clean_block` verfällt nach einem **später** abgeschlossenen
  sauberen Block. Er wird nicht von seinem eigenen Erwerbsblock getilgt, und jeder Strike
  wird genau **einmal** aufgenommen — ein verfallener lebt nicht wieder auf.
- Offener Stand: **enexxx** trägt eine Bewährung aus Set 1 (116 Punkte gegen eine Linie
  von 133,8 = 80 % vom Punkte-Ø 167,3). Sie ist die einzige Eintragung und ändert sich nicht.
- **Block 1 von Hyperglitch endete ohne Strike.**

---

## 17. Discord-Ausgaben — aktueller Stand

Ergänzt Kapitel 10. Weiterhin gilt: englische Texte, Dezimalkomma, Code-Block,
Trennlinie 36× `━`.

### 17.1 Leaderboard
Zusätzlich zu 10.1 trägt der Kopf die Legende der drei Bedingungen und jede Zeile die
drei Kästchen (`✅` erfüllt, `❌` gerissen), dazu unter der Trennlinie:

```
🎯 Block Ø: 67,0 pts · 80% line: 53,6
🗓️ Block 1 ends 20.09. — evaluated Mon 21.09.
📊 Squad Ø: 1229,33 PKT
```

`Last Update` trägt das **Datum des Posts** (Klarstellung Captain 27.09.2026; so auch im
Beispiel in 10.1: Runde 21 vom 23.08., Last Update 24.08.). Der Spieltag steht im Last-Stage-Post
nicht, er ist nur für Rundenzuordnung und Weekly maßgeblich.

### 17.2 Last Stage
- Die Sterne stehen **nur einmal, hinter dem Doppelpunkt**:
  `Stage Cleared: ⭐⭐ (Stage 2 — 1157,64 / 980)`
- Jede gebuchte Strafe dieser Runde bekommt eine eigene Zeile darunter, z. B.
  `⚠️ Cap penalty: MaisonPanda -5 — 5th Lamine Yamal, swap instruction (13:20, deadline 15:30) not followed`

### 17.3 Weekly
Unter „Rounds this week" folgt ein eigener Code-Block mit den Strike-Bedingungen:
Wert und Abstand zur Linie je Bedingung, darunter eine `⚖️`-Zeile mit den aktuellen
Strike-Kandidaten. An einem Blockende-Montag ist dieser Teil das **endgültige Urteil**
für den Block.

---

## 18. Änderungen seit dem 24.08.2026

| Datum | Änderung |
|---|---|
| 08.09.2026 | **Sets** als eigenes Konzept (Kapitel 15). Set 2 „Hyperglitch" startet bei null; ein Boardwechsel legt kein Set an. |
| 08.09.2026 | **Strikes** liegen in der Datenbank statt in einem Aufrufparameter; Tauschanweisungen werden protokolliert und sind die Grundlage jeder Cap-Strafe. |
| 10.09.2026 | `block_index = −1` als Übertrag aus dem Vorset; jeder Strike wird genau einmal aufgenommen (16.4). |
| 11.09.2026 | `planned_end_on` begrenzt den letzten Block eines Sets. |
| 16.09.2026 | **Saisonwert im ersten Block = Blockpunkte + Endstand des Vorsets**, ab Block 2 nur noch das laufende Set (16.2). |
| 16.09.2026 | Jede Bedingung weist zusätzlich den **Abstand zur Linie** aus, Bedingung 3 dazu die benötigte Rundenzahl. |
| 19.09.2026 | **Strike Conditions** sind Teil der Wochennachricht (17.3); Sterne im Last-Stage-Post nur noch hinter dem Doppelpunkt (17.2). |
| 20.09.2026 | **Gebuchte Strafen erscheinen in der Tagesnachricht** (17.2). Erster Fall: MaisonPanda −5, fünfter Lamine Yamal in Runde 43. |
| 27.09.2026 | `Last Update` im Leaderboard = Datum des Posts, nicht der Spieltag (17.1). |
| 04.10.2026 | Entscheidung Captain + Co-Captain: **2× unentschuldigt kein Lineup in einem Block = Strike** (präzisiert 19.10.: gezählt wird je **Set**, siehe unten) (eigene Art `missed_lineups`, zusätzlich zum Bedingungs-Strike). Erster Fall: MaisonPanda, Block 2 (02.10. und 04.10.). Reißt er zusätzlich alle drei Bedingungen, sind es 2 Strikes. Die Punkte bleiben unangetastet. |
| 05.10.2026 | MaisonPanda nach dem 3. unentschuldigten Fehlen entfernt, **HenryTemo übernimmt den Platz** (7.3). Umsetzung: Leaderboard-Punkte gehen über (96), Ø startet bei null; Spalte 1 und 3 nur eigene Runden; Spalte 2 = Punkte des Vorgängers + eigene. Die Runde mit unbesetztem Platz (R55) zählt für den Platz nicht und nicht in die Durchschnitte der Linien. Strikes und Cap-Verstöße bleiben beim Vorgänger. Tabelle `squad_successions`. |
| 19.10.2026 | Klarstellung Captain: Fehlzeiten zählen je **Set**, nicht je Block. **2× unentschuldigt kein Lineup im Set = Strike**, das **3. Mal = zweiter Strike** und damit Platz weg (zwei Strikes = raus). |
| 21.10.2026 | **Weekly wird ab Set 3 wieder jeden Montag gepostet** (Entscheidung Captain). Der Bot rendert es selbst (Action `weekly`): Weekly Results + Strike Conditions des laufenden Blocks, an einem Blockende mit `(FINAL)` und dem Urteil in der ⚖️-Zeile. |
| 30.11.2026 | Das **Weekly zeigt, wer schon Strikes hat** (Vorgabe Captain): Liste `STRIKES SO FAR (2 = out)` in den Strike Conditions, nur gebuchte und nicht verfallene (16.4). |
| 09.12.2026 | **Sorare_Jens ausgeschieden (2 Strikes), DR1 uebernimmt den Platz** ab R99; R97/R98 liefen mit unbesetztem Platz (Nachfolge am 05.12. in `squad_successions` id 3 eingetragen, Punkte des Vorgaengers 96 gehen ueber, Oe startet bei null, Regel 7.3). Discord-Zuordnung `dr1` -> 508661029362728965 am 09.12. ergaenzt. Jens' Zeile in `squad_discord_users` bleibt stehen, wie bei MaisonPanda: alte Posts und Rueckblicke brauchen die Zuordnung weiterhin. |
| 30.10.2026 | **Set 3 „DIVINATION“** startet (Block 1 ab 30.10.). **Unentschuldigtes Fehlen kostet ab Set 3 -10 statt -5.** Für Bedingung 2 zählt im ersten Block wieder Block + Endstand des Vorsets (Hyperglitch, Stand nach R73). |
