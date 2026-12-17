"""MemoDrop - receives audio via webhook, transcribes it with Whisper, shows notes."""

import asyncio
import hashlib
import hmac
import html
import logging
import mimetypes
import os
import re
import secrets
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from starlette.datastructures import UploadFile

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
AUDIO_DIR = DATA_DIR / "audio"
DB_PATH = DATA_DIR / "memodrop.db"
STATIC_DIR = Path(__file__).parent / "static"
LOGIN_PAGE = Path(__file__).parent / "login.html"

# Password for the web UI. Empty = no login (everything open).
APP_PASSWORD = os.getenv("APP_PASSWORD", "")
SESSION_DAYS = int(os.getenv("SESSION_DAYS", "30"))

WHISPER_URL = os.getenv("WHISPER_URL", "http://whisper:9000").rstrip("/")
WHISPER_LANGUAGE = os.getenv("WHISPER_LANGUAGE", "de").strip()
WEBHOOK_TOKEN = os.getenv("WEBHOOK_TOKEN", "").strip()
# The following values are only *initial* values for the settings. Once a value
# has been saved in the UI (Einstellungen), the stored value wins.
FORWARD_URL = os.getenv("FORWARD_URL", "").strip()
FORWARD_TOKEN = os.getenv("FORWARD_TOKEN", "").strip()
# Recipient for notes without a sender (e.g. uploaded via the web UI)
DEFAULT_RECIPIENT = os.getenv("DEFAULT_RECIPIENT", "").strip()
AUTO_SEND = os.getenv("AUTO_SEND", "true").strip().lower() in ("1", "true", "yes", "on")
# Trilium ETAPI, e.g. http://192.168.1.10:8081 (with or without /etapi)
TRILIUM_URL = os.getenv("TRILIUM_URL", "").strip().rstrip("/")
TRILIUM_TOKEN = os.getenv("TRILIUM_TOKEN", "").strip()
TRILIUM_NOTE_ID = os.getenv("TRILIUM_NOTE_ID", "").strip()
MAX_UPLOAD_BYTES = int(os.getenv("MAX_UPLOAD_MB", "200")) * 1024 * 1024

log = logging.getLogger("memodrop")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

queue: asyncio.Queue[str] = asyncio.Queue()
# Trilium has no append endpoint (GET + PUT), so appends must not overlap.
trilium_lock = asyncio.Lock()


# --------------------------------------------------------------------------- db

def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    AUDIO_DIR.mkdir(parents=True, exist_ok=True)
    with db() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS notes (
                id                TEXT PRIMARY KEY,
                created_at        TEXT NOT NULL,
                text              TEXT NOT NULL DEFAULT '',
                audio_file        TEXT NOT NULL,
                original_filename TEXT,
                status            TEXT NOT NULL DEFAULT 'pending',  -- pending|processing|done|error
                error             TEXT,
                trashed_at        TEXT,
                sent_at           TEXT
            )
            """
        )
        existing = {r["name"] for r in conn.execute("PRAGMA table_info(notes)")}
        # source: 'webhook' (signal bot) or 'web' (upload/recording in the browser)
        for col in ("sender", "caption", "send_error", "trilium_at", "trilium_error", "source"):
            if col not in existing:
                conn.execute(f"ALTER TABLE notes ADD COLUMN {col} TEXT")
        conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")


# --------------------------------------------------------------------- settings

SETTING_DEFAULTS = {
    "signal_reply": AUTO_SEND,        # reply to memos from the signal bot
    "signal_reply_web": False,        # also reply to uploads/recordings from the browser
    "forward_url": FORWARD_URL,
    "forward_token": FORWARD_TOKEN,
    "default_recipient": DEFAULT_RECIPIENT,
    "trilium_enabled": False,
    "trilium_timestamp": True,        # heading with date/time above each entry
    "trilium_url": TRILIUM_URL,
    "trilium_token": TRILIUM_TOKEN,
    "trilium_note_id": TRILIUM_NOTE_ID,
}
# Never sent to the browser - the UI only learns whether they are set.
SECRET_KEYS = ("forward_token", "trilium_token")


def get_settings() -> dict:
    with db() as conn:
        stored = {r["key"]: r["value"] for r in conn.execute("SELECT key, value FROM settings")}
    out = {}
    for key, default in SETTING_DEFAULTS.items():
        if key not in stored:
            out[key] = default
        elif isinstance(default, bool):
            out[key] = stored[key] == "1"
        else:
            out[key] = stored[key]
    return out


def save_settings(values: dict) -> None:
    with db() as conn:
        for key, value in values.items():
            if isinstance(value, bool):
                value = "1" if value else "0"
            conn.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)"
                " ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_note(note_id: str) -> sqlite3.Row:
    with db() as conn:
        row = conn.execute("SELECT * FROM notes WHERE id = ?", (note_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "Notiz nicht gefunden")
    return row


def update_note(note_id: str, **fields) -> None:
    cols = ", ".join(f"{k} = ?" for k in fields)
    with db() as conn:
        conn.execute(f"UPDATE notes SET {cols} WHERE id = ?", (*fields.values(), note_id))


# ---------------------------------------------------------------- transcription

async def prepare_audio(path: Path) -> bytes | None:
    """Loudness-normalise and convert to 16 kHz mono WAV.

    Quiet phone recordings otherwise come back from Whisper as empty text.
    Returns None if ffmpeg fails, so the original file is used instead.
    """
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-nostdin", "-loglevel", "error", "-i", str(path),
        "-af", "loudnorm", "-ar", "16000", "-ac", "1", "-f", "wav", "-",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    if proc.returncode != 0 or not out:
        log.warning("ffmpeg preprocessing failed for %s: %s", path.name, err.decode(errors="replace")[:300])
        return None
    return out


async def transcribe(client: httpx.AsyncClient, note_id: str) -> None:
    note = get_note(note_id)
    path = AUDIO_DIR / note["audio_file"]
    update_note(note_id, status="processing", error=None)

    filename = note["original_filename"] or path.name
    mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
    audio = await prepare_audio(path)
    if audio is not None:
        filename, mime = "audio.wav", "audio/wav"
    else:
        audio = path.read_bytes()
    params = {"task": "transcribe", "output": "json", "encode": "true"}
    if WHISPER_LANGUAGE:
        params["language"] = WHISPER_LANGUAGE

    # Whisper may still be starting / downloading its model -> retry connection errors.
    for attempt in range(60):
        try:
            resp = await client.post(
                f"{WHISPER_URL}/asr",
                params=params,
                files={"audio_file": (filename, audio, mime)},
            )
            break
        except (httpx.ConnectError, httpx.RemoteProtocolError) as exc:
            log.warning("Whisper not reachable (%s), retry %d", exc, attempt + 1)
            await asyncio.sleep(10)
    else:
        raise RuntimeError("Whisper-Dienst nicht erreichbar")

    resp.raise_for_status()
    try:
        text = resp.json().get("text", "")
    except ValueError:
        text = resp.text
    update_note(note_id, text=text.strip(), status="done", error=None)
    log.info("Transcribed note %s (%d chars)", note_id, len(text))

    if text.strip():
        await deliver(client, note)


async def deliver(client: httpx.AsyncClient, note: sqlite3.Row) -> None:
    """Pass a freshly transcribed note on to the targets enabled in the settings.

    Each target only fires the first time: a note that was already delivered keeps
    its sent_at / trilium_at, so "Neu transkribieren" doesn't deliver it again.
    """
    s = get_settings()
    note_id = note["id"]

    # Browser uploads/recordings have their own switch; notes without any recipient
    # (no sender, no default recipient) are never sent.
    from_web = note["source"] == "web"
    wants_reply = s["signal_reply_web"] if from_web else s["signal_reply"]
    has_recipient = bool(note["sender"] or s["default_recipient"])
    if wants_reply and s["forward_url"] and has_recipient and note["sent_at"] is None:
        try:
            await forward_note(client, note_id, s)
        except Exception as exc:  # noqa: BLE001
            log.warning("Signal reply failed for %s: %s", note_id, exc)
            update_note(note_id, send_error=str(exc)[:500])

    if s["trilium_enabled"] and trilium_ready(s) and note["trilium_at"] is None:
        try:
            await trilium_append(client, note_id, s)
        except Exception as exc:  # noqa: BLE001
            log.warning("Trilium append failed for %s: %s", note_id, exc)
            update_note(note_id, trilium_error=str(exc)[:500])


async def forward_note(client: httpx.AsyncClient, note_id: str, s: dict) -> None:
    """POST the transcript: {"recipient": ..., "message": ...}."""
    if not s["forward_url"]:
        raise RuntimeError("Keine Signal-Bot-URL eingetragen")
    note = get_note(note_id)
    recipient = note["sender"] or s["default_recipient"]
    if not recipient:
        raise RuntimeError("Kein Empfänger (weder Absender noch Standard-Empfänger)")
    if not note["text"].strip():
        raise RuntimeError("Kein Text zum Senden")
    headers = {"Authorization": f"Bearer {s['forward_token']}"} if s["forward_token"] else {}
    resp = await client.post(
        s["forward_url"],
        json={"recipient": recipient, "message": note["text"]},
        headers=headers,
        timeout=30,
    )
    if resp.status_code >= 400:
        raise RuntimeError(f"Hook antwortete mit {resp.status_code}: {resp.text[:200]}")
    update_note(note_id, sent_at=now(), send_error=None)
    log.info("Sent note %s to %s", note_id, recipient)


# ---------------------------------------------------------------------- trilium

def trilium_ready(s: dict) -> bool:
    return bool(s["trilium_url"] and s["trilium_token"] and s["trilium_note_id"])


def trilium_api(s: dict, path: str) -> str:
    base = s["trilium_url"].rstrip("/")
    if not base.endswith("/etapi"):
        base += "/etapi"
    return f"{base}{path}"


def trilium_check(resp: httpx.Response, target: str) -> None:
    if resp.status_code == 401:
        raise RuntimeError("Trilium: Token ungültig (401)")
    if resp.status_code == 404:
        raise RuntimeError(f"Trilium: Notiz '{target}' nicht gefunden (404)")
    if resp.status_code >= 400:
        raise RuntimeError(f"Trilium antwortete mit {resp.status_code}: {resp.text[:200]}")


async def trilium_append(client: httpx.AsyncClient, note_id: str, s: dict) -> None:
    """Append the transcript to the Trilium note configured in the settings.

    ETAPI has no append endpoint: read the note's HTML (GET /notes/{id}/content),
    add a block and write everything back (PUT, Content-Type text/plain).
    """
    note = get_note(note_id)
    text = note["text"].strip()
    if not text:
        raise RuntimeError("Kein Text zum Übertragen")

    body = "<br>".join(html.escape(line) for line in text.splitlines())
    entry = f"<p>{body}</p>"
    if s["trilium_timestamp"]:
        stamp = datetime.fromisoformat(note["created_at"]).astimezone().strftime("%d.%m.%Y %H:%M")
        entry = f"<h3>{stamp}</h3>{entry}"

    target = s["trilium_note_id"]
    headers = {"Authorization": s["trilium_token"]}
    url = trilium_api(s, f"/notes/{target}/content")
    async with trilium_lock:
        resp = await client.get(url, headers=headers, timeout=30)
        trilium_check(resp, target)
        resp = await client.put(
            url,
            content=(resp.text + entry).encode(),
            headers={**headers, "Content-Type": "text/plain"},
            timeout=30,
        )
        trilium_check(resp, target)
    update_note(note_id, trilium_at=now(), trilium_error=None)
    log.info("Appended note %s to Trilium note %s", note_id, target)


async def worker() -> None:
    timeout = httpx.Timeout(3600, connect=10)
    async with httpx.AsyncClient(timeout=timeout) as client:
        while True:
            note_id = await queue.get()
            try:
                await transcribe(client, note_id)
            except HTTPException:
                pass  # note was deleted meanwhile
            except Exception as exc:  # noqa: BLE001
                log.exception("Transcription failed for %s", note_id)
                update_note(note_id, status="error", error=str(exc)[:500])
            finally:
                queue.task_done()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    with db() as conn:
        rows = conn.execute(
            "SELECT id FROM notes WHERE status IN ('pending', 'processing') ORDER BY created_at"
        ).fetchall()
    for row in rows:
        queue.put_nowait(row["id"])
    task = asyncio.create_task(worker())
    yield
    task.cancel()


app = FastAPI(title="MemoDrop", lifespan=lifespan)


# ------------------------------------------------------------------------ login

SESSION_COOKIE = "memodrop_session"
# Reachable without login: the login itself, the webhook (has its own token) and the health check.
PUBLIC_PATHS = {"/login", "/api/login", "/api/webhook", "/healthz"}
failed_logins: dict[str, list[float]] = {}


def session_key() -> bytes:
    """Signing key for session cookies.

    Random secret stored in /data (survives restarts), mixed with the password,
    so changing APP_PASSWORD logs out every device.
    """
    path = DATA_DIR / "session.key"
    if not path.exists():
        path.write_bytes(secrets.token_bytes(32))
    return hmac.new(path.read_bytes(), APP_PASSWORD.encode(), hashlib.sha256).digest()


def sign(value: str) -> str:
    return hmac.new(session_key(), value.encode(), hashlib.sha256).hexdigest()


def is_logged_in(request: Request) -> bool:
    cookie = request.cookies.get(SESSION_COOKIE, "")
    expires, _, signature = cookie.partition(".")
    if not expires.isdigit() or int(expires) < time.time():
        return False
    return hmac.compare_digest(signature, sign(expires))


@app.middleware("http")
async def require_login(request: Request, call_next):
    if not APP_PASSWORD or request.url.path in PUBLIC_PATHS or is_logged_in(request):
        return await call_next(request)
    if request.url.path.startswith("/api/"):
        return JSONResponse({"detail": "Nicht angemeldet"}, status_code=401)
    return RedirectResponse("/login", status_code=303)


@app.get("/login", include_in_schema=False)
def login_page(request: Request):
    if not APP_PASSWORD or is_logged_in(request):
        return RedirectResponse("/", status_code=303)
    return FileResponse(LOGIN_PAGE, headers={"Cache-Control": "no-store"})


class LoginBody(BaseModel):
    password: str


@app.post("/api/login")
async def login(body: LoginBody, request: Request):
    if not APP_PASSWORD:
        return {"ok": True}
    ip = request.client.host if request.client else "?"
    recent = [t for t in failed_logins.get(ip, []) if t > time.time() - 300]
    if len(recent) >= 5:
        raise HTTPException(429, "Zu viele Fehlversuche – bitte 5 Minuten warten")
    if not hmac.compare_digest(body.password.encode(), APP_PASSWORD.encode()):
        failed_logins[ip] = recent + [time.time()]
        log.warning("Failed login from %s", ip)
        await asyncio.sleep(1)  # slow down guessing
        raise HTTPException(401, "Falsches Passwort")
    failed_logins.pop(ip, None)

    expires = str(int(time.time()) + SESSION_DAYS * 86400)
    resp = JSONResponse({"ok": True})
    resp.set_cookie(
        SESSION_COOKIE, f"{expires}.{sign(expires)}",
        max_age=SESSION_DAYS * 86400, httponly=True, samesite="lax",
        secure=request.url.scheme == "https",
    )
    return resp


@app.post("/api/logout")
def logout():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(SESSION_COOKIE)
    return resp


# ---------------------------------------------------------------------- intake

def safe_ext(filename: str | None, content_type: str | None) -> str:
    ext = Path(filename or "").suffix.lower()
    if not ext and content_type:
        ext = mimetypes.guess_extension(content_type.split(";")[0].strip()) or ""
    return ext if re.fullmatch(r"\.[a-z0-9]{1,5}", ext) else ".bin"


async def store_audio(request: Request, source: str) -> dict:
    """Accepts multipart/form-data (any file field, optional text fields
    `sender` and `text`) or a raw audio body. `source` is 'webhook' or 'web'."""
    content_type = request.headers.get("content-type", "")
    sender = caption = None
    if content_type.startswith("multipart/form-data"):
        form = await request.form()
        upload = next((v for v in form.values() if isinstance(v, UploadFile)), None)
        if upload is None:
            raise HTTPException(400, "Keine Datei im Formular gefunden")
        data = await upload.read()
        filename, ftype = upload.filename, upload.content_type
        sender = form.get("sender") if isinstance(form.get("sender"), str) else None
        caption = form.get("text") if isinstance(form.get("text"), str) else None
        caption = (caption or "").strip() or None
    else:
        data = await request.body()
        filename = request.query_params.get("filename") or request.headers.get("x-filename")
        ftype = content_type

    if not data:
        raise HTTPException(400, "Leere Datei")
    if len(data) > MAX_UPLOAD_BYTES:
        raise HTTPException(413, "Datei zu groß")

    note_id = uuid.uuid4().hex
    audio_file = note_id + safe_ext(filename, ftype)
    (AUDIO_DIR / audio_file).write_bytes(data)
    with db() as conn:
        conn.execute(
            "INSERT INTO notes (id, created_at, audio_file, original_filename, sender, caption, source)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (note_id, now(), audio_file, filename, sender, caption, source),
        )
    await queue.put(note_id)
    log.info("Stored audio %s (%d bytes) as note %s", filename, len(data), note_id)
    return {"id": note_id, "status": "pending"}


@app.post("/api/webhook", status_code=202)
async def webhook(request: Request):
    if WEBHOOK_TOKEN:
        token = request.headers.get("x-webhook-token") or request.query_params.get("token")
        if token != WEBHOOK_TOKEN:
            raise HTTPException(401, "Ungültiges Token")
    return await store_audio(request, "webhook")


@app.post("/api/upload", status_code=202)
async def upload(request: Request):
    """Upload or recording from the web UI."""
    return await store_audio(request, "web")


# ------------------------------------------------------------------------ notes

def to_dict(row: sqlite3.Row) -> dict:
    d = dict(row)
    d["audio_url"] = f"/api/notes/{row['id']}/audio"
    return d


@app.get("/api/config")
def config():
    s = get_settings()
    return {
        "forward_enabled": bool(s["forward_url"]),
        "trilium_enabled": trilium_ready(s),
        "auth_enabled": bool(APP_PASSWORD),
    }


@app.get("/api/settings")
def read_settings():
    # Tokens are never sent to the browser, only whether they are set.
    s = get_settings()
    for key in SECRET_KEYS:
        s[f"{key}_set"] = bool(s.pop(key))
    return s


class SettingsUpdate(BaseModel):
    signal_reply: bool | None = None
    signal_reply_web: bool | None = None
    forward_url: str | None = None
    forward_token: str | None = None      # None = keep, "" = remove
    default_recipient: str | None = None
    trilium_enabled: bool | None = None
    trilium_timestamp: bool | None = None
    trilium_url: str | None = None
    trilium_token: str | None = None      # None = keep, "" = remove
    trilium_note_id: str | None = None


@app.put("/api/settings")
def write_settings(body: SettingsUpdate):
    values = body.model_dump(exclude_none=True)
    current = get_settings()
    for key, value in values.items():
        if isinstance(value, str):
            values[key] = value.strip()

    for key in ("forward_url", "trilium_url"):
        url = values.get(key)
        if url and not re.match(r"https?://", url):
            raise HTTPException(400, "URL muss mit http:// oder https:// beginnen")
    note_id = values.get("trilium_note_id")
    if note_id and not re.fullmatch(r"[A-Za-z0-9_]{4,32}", note_id):
        raise HTTPException(400, "Ungültige Notiz-ID (4–32 Zeichen, nur Buchstaben, Ziffern, _)")

    # A stored token is only ever sent to the URL it was entered for: changing the
    # URL requires entering the token again (or removing it).
    for url_key, token_key in (("forward_url", "forward_token"), ("trilium_url", "trilium_token")):
        url_changed = url_key in values and values[url_key].rstrip("/") != current[url_key].rstrip("/")
        if url_changed and current[token_key] and token_key not in values:
            raise HTTPException(400, "URL geändert – bitte das Token erneut eingeben")

    save_settings(values)
    return read_settings()


@app.post("/api/settings/trilium-test")
async def trilium_test():
    """Check URL, token and note ID by reading the target note's metadata."""
    s = get_settings()
    if not (s["trilium_url"] and s["trilium_token"]):
        raise HTTPException(400, "Trilium-URL und Token eintragen")
    target = s["trilium_note_id"]
    if not target:
        raise HTTPException(400, "Keine Notiz-ID eingetragen")
    try:
        async with httpx.AsyncClient() as client:
            resp = await client.get(trilium_api(s, f"/notes/{target}"),
                                    headers={"Authorization": s["trilium_token"]}, timeout=10)
        trilium_check(resp, target)
        meta = resp.json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"Trilium nicht erreichbar: {exc}") from exc
    except RuntimeError as exc:
        raise HTTPException(502, str(exc)) from exc
    if meta.get("type") != "text":
        raise HTTPException(400, f"Notiz '{meta.get('title')}' ist vom Typ '{meta.get('type')}', erwartet: Text")
    return {"ok": True, "title": meta.get("title")}


@app.get("/api/notes")
def list_notes(view: str = "active"):
    where = "trashed_at IS NOT NULL" if view == "trash" else "trashed_at IS NULL"
    with db() as conn:
        rows = conn.execute(f"SELECT * FROM notes WHERE {where} ORDER BY created_at DESC").fetchall()
        trash_count = conn.execute("SELECT COUNT(*) FROM notes WHERE trashed_at IS NOT NULL").fetchone()[0]
    return {"notes": [to_dict(r) for r in rows], "trash_count": trash_count}


@app.get("/api/notes/{note_id}")
def read_note(note_id: str):
    return to_dict(get_note(note_id))


class NoteUpdate(BaseModel):
    text: str


@app.patch("/api/notes/{note_id}")
def edit_note(note_id: str, body: NoteUpdate):
    get_note(note_id)
    update_note(note_id, text=body.text)
    return to_dict(get_note(note_id))


@app.get("/api/notes/{note_id}/audio")
def note_audio(note_id: str):
    note = get_note(note_id)
    path = AUDIO_DIR / note["audio_file"]
    if not path.exists():
        raise HTTPException(404, "Audiodatei fehlt")
    return FileResponse(path, filename=note["original_filename"] or path.name)


@app.post("/api/notes/{note_id}/trash")
def trash_note(note_id: str):
    get_note(note_id)
    update_note(note_id, trashed_at=now())
    return {"ok": True}


@app.post("/api/notes/{note_id}/restore")
def restore_note(note_id: str):
    get_note(note_id)
    update_note(note_id, trashed_at=None)
    return {"ok": True}


def purge(row: sqlite3.Row) -> None:
    (AUDIO_DIR / row["audio_file"]).unlink(missing_ok=True)
    with db() as conn:
        conn.execute("DELETE FROM notes WHERE id = ?", (row["id"],))


@app.delete("/api/notes/{note_id}")
def delete_note(note_id: str):
    purge(get_note(note_id))
    return {"ok": True}


@app.delete("/api/trash")
def empty_trash():
    with db() as conn:
        rows = conn.execute("SELECT * FROM notes WHERE trashed_at IS NOT NULL").fetchall()
    for row in rows:
        purge(row)
    return {"deleted": len(rows)}


@app.post("/api/notes/{note_id}/retranscribe", status_code=202)
async def retranscribe(note_id: str):
    get_note(note_id)
    update_note(note_id, status="pending", error=None)
    await queue.put(note_id)
    return {"ok": True}


@app.post("/api/notes/{note_id}/send")
async def send_note(note_id: str):
    s = get_settings()
    if not s["forward_url"]:
        raise HTTPException(400, "Signal ist nicht eingerichtet")
    get_note(note_id)
    try:
        async with httpx.AsyncClient() as client:
            await forward_note(client, note_id, s)
    except (httpx.HTTPError, RuntimeError) as exc:
        update_note(note_id, send_error=str(exc)[:500])
        raise HTTPException(502, f"Senden fehlgeschlagen: {exc}") from exc
    return {"ok": True}


@app.post("/api/notes/{note_id}/trilium")
async def trilium_note(note_id: str):
    s = get_settings()
    if not trilium_ready(s):
        raise HTTPException(400, "Trilium ist nicht eingerichtet")
    get_note(note_id)
    try:
        async with httpx.AsyncClient() as client:
            await trilium_append(client, note_id, s)
    except (httpx.HTTPError, RuntimeError) as exc:
        update_note(note_id, trilium_error=str(exc)[:500])
        raise HTTPException(502, f"Trilium fehlgeschlagen: {exc}") from exc
    return {"ok": True}


@app.get("/healthz")
def health():
    return {"ok": True, "queue": queue.qsize()}


app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")
