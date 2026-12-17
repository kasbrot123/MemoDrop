# MemoDrop

![Screenshot MemoDrop](media/Screenshot_MemoDrop.png)


Nimmt Audiodateien per Webhook entgegen, transkribiert sie mit (Faster-)Whisper und zeigt sie als Notizliste an. Die neuesten Notizen stehen oben.

```
anderes Programm ──POST audio──▶ MemoDrop (app) ──▶ whisper (faster_whisper)
                                    │
                                    ├─ data/memodrop.db   (Text, Status, Papierkorb)
                                    ├─ data/audio/        (Original-Audiodateien)
                                    └─ Web-UI  http://localhost:8080
```

## Starten

```bash
cp .env.example .env      # optional, Werte anpassen
docker compose up -d --build
```

Beim ersten Start lädt der Whisper-Container das Modell herunter (bei `small` ca. 500 MB). Bis dahin bleiben Notizen auf „In Warteschlange“ und werden danach automatisch verarbeitet.

## Webhook

`POST http://<host>:8080/api/webhook`

Akzeptiert werden:

- **multipart/form-data** mit einem beliebigen Dateifeld:
  ```bash
  curl -F "file=@memo.m4a" http://localhost:8080/api/webhook
  ```
- **Rohe Audiodaten** im Body (Dateiname optional über `?filename=` oder den Header `X-Filename`):
  ```bash
  curl --data-binary @memo.m4a -H "Content-Type: audio/mp4" "http://localhost:8080/api/webhook?filename=memo.m4a"
  ```

Ist `WEBHOOK_TOKEN` gesetzt, muss das Token als Header `X-Webhook-Token` oder als `?token=` mitgeschickt werden.

Antwort: `202 {"id": "...", "status": "pending"}`

Alle Formate, die ffmpeg lesen kann, funktionieren (mp3, m4a, wav, ogg, opus, webm usw.).

## Weboberfläche

- Notizen nach Datum sortiert, die neuesten oben; Suche über den Text
- Auf den Text klicken, um ihn zu bearbeiten
- Audio abspielen, Text kopieren, neu transkribieren
- **Papierkorb**: Notizen landen dort statt auf der Startseite, lassen sich wiederherstellen oder endgültig löschen (mit Audiodatei)
- **Senden**: schickt den Text per HTTP POST an `FORWARD_URL` (nur sichtbar, wenn konfiguriert)
- Audiodateien lassen sich auch direkt in der Oberfläche hochladen

## Webhook-Felder (Signal-Bot)

Der Signal-Bot schickt multipart/form-data mit:

| Feld | Inhalt |
|---|---|
| `file` | die Audiodatei |
| `sender` | Telefonnummer des Absenders (wird zum Empfänger der Antwort) |
| `text` | optional: Nachrichtentext zur Sprachnachricht, wird über dem Transkript angezeigt |

## Transkript zurückschicken

Nach der **ersten** erfolgreichen Transkription schickt MemoDrop automatisch (`AUTO_SEND=true`) einen POST an `FORWARD_URL`:

```json
{ "recipient": "<sender der Notiz oder DEFAULT_RECIPIENT>", "message": "<Transkript>" }
```

„Neu transkribieren“ schickt eine bereits gesendete Notiz nicht erneut. Über den Button „Signal“ lässt sich der (ggf. bearbeitete) Text jederzeit manuell schicken. Schlägt das Senden fehl, steht der Fehler rot an der Notiz.

## Einstellungen

Unter **Einstellungen** (Zahnrad oben links) lässt sich getrennt ein- und ausschalten, wohin ein neues Transkript nach der ersten Transkription geht:

- **Per Signal antworten** – Sprachnachrichten vom Signal-Bot werden per POST an die Signal-Bot-URL zurückgeschickt
- **Auch Browser-Aufnahmen schicken** – standardmäßig aus: Aufnahmen/Uploads in der Oberfläche lösen keine Signal-Nachricht aus
- **In Trilium schreiben** – Text wird an eine Trilium-Notiz angehängt

Dort werden auch Signal-Bot-URL, Standard-Empfänger, Trilium-URL, Notiz-ID und die Tokens eingetragen. Die Werte in der `.env` sind nur Startwerte. Tokens werden nie an den Browser zurückgegeben; wird eine URL geändert, muss das zugehörige Token neu eingegeben werden.

Unabhängig davon gibt es an jeder Notiz die Buttons „Signal“ und „Trilium“ zum manuellen Übertragen.

## Trilium

MemoDrop nutzt die Trilium-ETAPI. Da es dort keinen „Anhängen“-Befehl gibt, liest MemoDrop den Inhalt der Ziel-Notiz (`GET /etapi/notes/{id}/content`), hängt einen Block mit Überschrift (Datum/Uhrzeit) und dem Text an und schreibt alles zurück (`PUT …/content`, `Content-Type: text/plain`).

1. In Trilium: **Optionen → ETAPI → Neues Token erstellen**
2. Ziel-Notiz in Trilium anlegen (Typ **Text**), ihre Notiz-ID kopieren – steht in der Adresszeile nach dem letzten `/` (`#root/…/<ID>`) bzw. im Reiter „Notizinformationen“
3. In MemoDrop unter Einstellungen: Trilium-URL (z. B. `http://host.docker.internal:8081` oder `http://<Server-IP>:<Port>`), Token und Notiz-ID eintragen, „Verbindung testen“, Schalter einschalten

## REST-API

| Methode | Pfad | Zweck |
|---|---|---|
| GET | `/api/notes?view=active\|trash` | Notizen auflisten |
| GET | `/api/notes/{id}` | Einzelne Notiz |
| PATCH | `/api/notes/{id}` | Text ändern (`{"text": "…"}`) |
| GET | `/api/notes/{id}/audio` | Audiodatei |
| POST | `/api/notes/{id}/trash` / `/restore` | In den Papierkorb / zurück |
| DELETE | `/api/notes/{id}` | Endgültig löschen |
| DELETE | `/api/trash` | Papierkorb leeren |
| POST | `/api/notes/{id}/retranscribe` | Erneut transkribieren |
| POST | `/api/notes/{id}/send` | An `FORWARD_URL` senden |

## Hinweise

- **Login:** Ist `APP_PASSWORD` gesetzt, fragt die Weboberfläche nach dem Passwort. Ein Gerät bleibt `SESSION_DAYS` Tage angemeldet (Standard 30); ändert man das Passwort, sind alle Geräte abgemeldet. Nach 5 Fehlversuchen in 5 Minuten wird die IP kurz gesperrt. Ohne `APP_PASSWORD` ist die Seite offen.
- Der **Webhook** braucht keinen Login (der Signal-Bot kann sich nicht anmelden) – dafür `WEBHOOK_TOKEN` setzen.
- Über das Internet erreichbar nur mit **HTTPS** (Reverse-Proxy), sonst geht das Passwort im Klartext übers Netz.
- GPU: im `docker-compose.yml` das Image `onerahmet/openai-whisper-asr-webservice:latest-gpu` verwenden und eine GPU-Reservierung hinzufügen.
- Daten liegen in `./data` – für ein Backup reicht es, diesen Ordner zu sichern.
