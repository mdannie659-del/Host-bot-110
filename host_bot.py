"""
HOST BOT - a Telegram bot that hosts other Telegram bots.

Users send a .py file (or a .zip project), set env vars (BOT_TOKEN ...), and the host runs it,
restarts it when it crashes, shows logs and lets them stop / update / delete it.

Env vars: BOT_TOKEN, ADMIN_IDS (comma separated), MAX_BOTS (default 5), MAX_PER_USER (default 5),
          DATA_DIR (default ./data), PORT
"""
import asyncio
import hashlib
import html
import io
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import sys
import threading
import time
import zipfile
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer

from telegram import InlineKeyboardButton as Btn
from telegram import InlineKeyboardMarkup as Kb
from telegram import Update
from telegram.constants import ParseMode
from telegram.error import BadRequest
from telegram.ext import (Application, CallbackQueryHandler, CommandHandler,
                          ContextTypes, MessageHandler, filters)

logging.basicConfig(level=logging.INFO)

TOKEN = os.environ["BOT_TOKEN"]
ADMINS = {int(x) for x in os.environ.get("ADMIN_IDS", "").replace(" ", "").split(",") if x}
MAX_BOTS = int(os.environ.get("MAX_BOTS", "5"))
MAX_PER_USER = int(os.environ.get("MAX_PER_USER", "5"))
DATA_DIR = os.path.abspath(os.environ.get("DATA_DIR", "data"))
DB_PATH = os.path.join(DATA_DIR, "host.db")
MAX_UPLOAD = 5 * 1024 * 1024          # 5 MB per bot upload
MAX_UNZIPPED = 25 * 1024 * 1024       # zip-bomb guard
RESTART_DELAY = 5                     # seconds (grows with repeated crashes)
H = ParseMode.HTML
esc = lambda s: html.escape(str(s))  # noqa: E731

for sub in ("bots", "libs", "logs"):
    os.makedirs(os.path.join(DATA_DIR, sub), exist_ok=True)

FRESH = False
BOT_APP = None

# ---------------- database ----------------
_lock = threading.RLock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS bots(id INTEGER PRIMARY KEY AUTOINCREMENT, owner INTEGER, name TEXT, kind TEXT,
    main TEXT, blob BLOB, reqs TEXT DEFAULT '', env TEXT DEFAULT '{}', autostart INTEGER DEFAULT 0, ts INTEGER);
CREATE TABLE IF NOT EXISTS allowed(id INTEGER PRIMARY KEY, name TEXT, ts INTEGER);
"""
COLS = "id,owner,name,kind,main,reqs,env,autostart,ts,approved,pending_kind"   # everything except the blobs


@contextmanager
def db():
    with _lock:
        con = sqlite3.connect(DB_PATH)
        con.row_factory = sqlite3.Row
        try:
            yield con
            con.commit()
        finally:
            con.close()


def one(sql, args=()):
    with db() as c:
        return c.execute(sql, args).fetchone()


def many(sql, args=()):
    with db() as c:
        return c.execute(sql, args).fetchall()


def run(sql, args=()):
    with db() as c:
        return c.execute(sql, args).lastrowid


def init_db():
    with db() as c:
        c.executescript(SCHEMA)
        have = [r["name"] for r in c.execute("PRAGMA table_info(bots)").fetchall()]
        for col, ddl in (("approved", "INTEGER DEFAULT 1"), ("pending_blob", "BLOB"), ("pending_kind", "TEXT"),
                         ("pending_main", "TEXT"), ("pending_reqs", "TEXT")):
            if col not in have:
                c.execute(f"ALTER TABLE bots ADD COLUMN {col} {ddl}")


# ---------------- paths / files ----------------
def bot_dir(bid):
    return os.path.join(DATA_DIR, "bots", str(bid))


def libs_dir(bid):
    return os.path.join(DATA_DIR, "libs", str(bid))


def log_path(bid):
    return os.path.join(DATA_DIR, "logs", f"{bid}.log")


def find_main(names):
    py = [n for n in names if n.endswith(".py") and "__MACOSX" not in n]
    if not py:
        return None
    depth = lambda n: n.count("/")  # noqa: E731
    for pref in ("main.py", "bot.py", "app.py", "run.py", "start.py"):
        cands = [n for n in py if n.lower().rsplit("/", 1)[-1] == pref and depth(n) <= 1]
        if cands:
            return sorted(cands, key=depth)[0]
    return sorted(py, key=depth)[0]


def parse_upload(filename, raw):
    """-> (kind, main, reqs). Raises ValueError with a user-friendly message."""
    fn = (filename or "").lower()
    if fn.endswith(".py"):
        return "py", "main.py", ""
    if fn.endswith(".zip"):
        try:
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                names = z.namelist()
                main = find_main(names)
                if not main:
                    raise ValueError("There is no .py file inside that zip.")
                reqs = ""
                for n in names:
                    if n.lower().rsplit("/", 1)[-1] == "requirements.txt" and n.count("/") <= 1:
                        reqs = z.read(n).decode("utf-8", "ignore")
                        break
        except zipfile.BadZipFile:
            raise ValueError("That zip file is damaged.")
        return "zip", main, reqs
    raise ValueError("Send a <b>.py</b> file or a <b>.zip</b> project.")


def safe_extract(blob, dest):
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        if sum(i.file_size for i in z.infolist()) > MAX_UNZIPPED:
            raise ValueError("The zip is too big when unpacked.")
        root = os.path.realpath(dest)
        for i in z.infolist():
            if "__MACOSX" in i.filename:
                continue
            target = os.path.realpath(os.path.join(dest, i.filename))
            if not (target == root or target.startswith(root + os.sep)):
                continue
            if i.is_dir():
                os.makedirs(target, exist_ok=True)
            else:
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with z.open(i) as src, open(target, "wb") as out:
                    shutil.copyfileobj(src, out)


def materialize(bid):
    b = one("SELECT * FROM bots WHERE id=?", (bid,))
    d = bot_dir(bid)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    if b["kind"] == "zip":
        safe_extract(b["blob"], d)
    else:
        with open(os.path.join(d, b["main"]), "wb") as f:
            f.write(b["blob"])
    if (b["reqs"] or "").strip():
        with open(os.path.join(d, "requirements.txt"), "w", encoding="utf-8") as f:
            f.write(b["reqs"])
    open(os.path.join(d, ".ready"), "w").close()


# ---------------- process supervision ----------------
RUN = {}   # bot id -> {"task", "proc", "started", "restarts", "status"}


async def notify(uid, text):
    try:
        await BOT_APP.bot.send_message(uid, text, parse_mode=H)
    except Exception:
        logging.warning("could not notify %s", uid)


async def kill_proc(proc):
    if not proc or proc.returncode is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except Exception:
        pass
    try:
        await asyncio.wait_for(proc.wait(), 5)
    except asyncio.TimeoutError:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:
            pass


async def prepare(bid):
    """Unpack the code and install requirements if needed. Returns (ok, error_text)."""
    b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
    if not os.path.exists(os.path.join(bot_dir(bid), ".ready")):
        try:
            await asyncio.to_thread(materialize, bid)
        except Exception as e:
            return False, f"Could not unpack the code: {e}"
    reqs = (b["reqs"] or "").strip()
    if not reqs:
        return True, ""
    libs = libs_dir(bid)
    stamp = os.path.join(libs, ".stamp")
    want = hashlib.md5(reqs.encode()).hexdigest()
    try:
        if os.path.exists(stamp) and open(stamp).read() == want:
            return True, ""
    except OSError:
        pass
    shutil.rmtree(libs, ignore_errors=True)
    os.makedirs(libs)
    reqfile = os.path.join(bot_dir(bid), "requirements.txt")
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "pip", "install", "--no-cache-dir", "--disable-pip-version-check",
        "--retries", "2", "--timeout", "15", "--target", libs, "-r", reqfile,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    try:
        out, _ = await asyncio.wait_for(proc.communicate(), 600)
    except asyncio.TimeoutError:
        proc.kill()
        return False, "pip install timed out (10 minutes)."
    except asyncio.CancelledError:
        proc.kill()
        raise
    if proc.returncode != 0:
        return False, "pip install failed:\n" + out.decode("utf-8", "ignore")[-1200:]
    with open(stamp, "w") as f:
        f.write(want)
    return True, ""


def build_env(bid):
    """Clean environment: the host's own secrets are NOT passed to hosted bots."""
    b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
    env = {"PATH": os.environ.get("PATH", ""), "HOME": bot_dir(bid), "LANG": "C.UTF-8",
           "PYTHONUNBUFFERED": "1", "PYTHONPATH": libs_dir(bid), "PORT": str(30000 + bid)}
    try:
        env.update({str(k): str(v) for k, v in json.loads(b["env"] or "{}").items()})
    except Exception:
        pass
    return env


def trim_log(bid, keep=100_000, limit=300_000):
    p = log_path(bid)
    try:
        if os.path.getsize(p) > limit:
            with open(p, "rb") as f:
                f.seek(-keep, os.SEEK_END)
                data = f.read()
            with open(p, "wb") as f:
                f.write(b"...(older log trimmed)...\n" + data)
    except OSError:
        pass


def log_line(bid, text):
    with open(log_path(bid), "ab") as f:
        f.write((f"[host] {time.strftime('%H:%M:%S')} {text}\n").encode())


async def supervise(bid):
    st = RUN[bid]
    crashes = []
    try:
        while True:
            st["status"] = "installing"
            ok, err = await prepare(bid)
            if not ok:
                st["status"] = "failed"
                log_line(bid, err)
                b = one("SELECT owner,name FROM bots WHERE id=?", (bid,))
                if b:
                    await notify(b["owner"], f"❌ <b>{esc(b['name'])}</b> could not start:\n<pre>{esc(err[-1500:])}</pre>")
                return
            b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
            main_abs = os.path.join(bot_dir(bid), b["main"])
            trim_log(bid)
            logf = open(log_path(bid), "ab")
            st["status"], st["started"] = "running", time.time()
            try:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable, "-u", main_abs, cwd=os.path.dirname(main_abs), env=build_env(bid),
                    stdout=logf, stderr=asyncio.subprocess.STDOUT, start_new_session=True)
                st["proc"] = proc
                code = await proc.wait()
            finally:
                logf.close()
            st["proc"] = None
            log_line(bid, f"process exited with code {code}")
            now = time.time()
            crashes = [t for t in crashes if now - t < 120] + [now]
            st["restarts"] += 1
            if len(crashes) >= 5:
                st["status"] = "crashed"
                run("UPDATE bots SET autostart=0 WHERE id=?", (bid,))
                log_line(bid, "crashed 5 times in 2 minutes, stopped")
                if b:
                    await notify(b["owner"], f"💥 <b>{esc(b['name'])}</b> crashed 5 times in 2 minutes and was stopped. "
                                             "Check 📜 Logs, fix it, then press ▶️ Start.")
                return
            st["status"] = "restarting"
            await asyncio.sleep(min(RESTART_DELAY * len(crashes), 30))
    except asyncio.CancelledError:
        await kill_proc(st.get("proc"))
        st["status"] = "stopped"
        raise


def is_running(bid):
    st = RUN.get(bid)
    return bool(st and st["task"] and not st["task"].done() and st["status"] in ("installing", "running", "restarting"))


def start_bot(bid):
    if is_running(bid):
        return
    RUN[bid] = {"task": None, "proc": None, "started": 0, "restarts": 0, "status": "installing"}
    RUN[bid]["task"] = asyncio.create_task(supervise(bid))
    run("UPDATE bots SET autostart=1 WHERE id=?", (bid,))


async def stop_bot(bid, persist=True):
    st = RUN.get(bid)
    if persist:
        run("UPDATE bots SET autostart=0 WHERE id=?", (bid,))
    if st and st["task"] and not st["task"].done():
        st["task"].cancel()
        try:
            await st["task"]
        except asyncio.CancelledError:
            pass
    RUN.pop(bid, None)


async def restart_bot(bid):
    await stop_bot(bid)
    start_bot(bid)


def is_approved(bid):
    r = one("SELECT approved FROM bots WHERE id=?", (bid,))
    return bool(r and r["approved"])


def status_text(bid):
    if not is_approved(bid):
        return "⏳ Waiting for admin approval"
    st = RUN.get(bid)
    if not st or not st["task"] or st["task"].done():
        if st and st["status"] in ("failed", "crashed"):
            return "💥 Crashed" if st["status"] == "crashed" else "❌ Failed to start"
        return "🔴 Stopped"
    s = st["status"]
    if s == "running":
        return f"🟢 Running ({fmt_dur(time.time() - st['started'])}) • restarts: {st['restarts']}"
    return {"installing": "🟡 Installing / starting…", "restarting": "🟠 Restarting…"}.get(s, s)


def status_icon(bid):
    if not is_approved(bid):
        return "⏳"
    st = RUN.get(bid)
    if is_running(bid):
        return "🟢" if st["status"] == "running" else "🟡"
    return "💥" if st and st["status"] in ("failed", "crashed") else "🔴"


def fmt_dur(sec):
    sec = int(sec)
    d, r = divmod(sec, 86400)
    h, r = divmod(r, 3600)
    m = r // 60
    return (f"{d}d " if d else "") + (f"{h}h " if h or d else "") + f"{m}m"


def tail_log(bid, n=2500):
    try:
        with open(log_path(bid), "rb") as f:
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - n))
            return f.read().decode("utf-8", "ignore")
    except OSError:
        return ""


# ---------------- access control ----------------
def allowed(uid):
    return uid in ADMINS or bool(one("SELECT 1 FROM allowed WHERE id=?", (uid,)))


def can_touch(uid, b):
    return bool(b) and (uid in ADMINS or b["owner"] == uid)


def check_limits(uid):
    if one("SELECT COUNT(*) n FROM bots")["n"] >= MAX_BOTS:
        return f"The server is full ({MAX_BOTS} bots maximum). Delete a bot first."
    if one("SELECT COUNT(*) n FROM bots WHERE owner=?", (uid,))["n"] >= MAX_PER_USER:
        return f"You can host at most {MAX_PER_USER} bots."
    return None


# ---------------- admin approval ----------------
RISKY = [(r"\bsubprocess\b|os\.system|os\.popen", "runs shell commands"),
         (r"\beval\(|\bexec\(|__import__", "eval/exec"),
         (r"\bbase64\b|marshal|zlib\.decompress", "possible obfuscation"),
         (r"\bsocket\b|paramiko|\bpty\b", "raw sockets / ssh"),
         (r"shutil\.rmtree|os\.remove|os\.unlink|os\.rmdir", "deletes files"),
         (r"host\.db|DATA_DIR|/proc/|/etc/", "touches host files"),
         (r"xmrig|minerd|cryptonight|stratum\+", "miner keywords")]


def scan_code(kind, blob):
    """Very rough heuristic to help the admin review. NOT a security guarantee."""
    texts = []
    try:
        if kind == "zip":
            with zipfile.ZipFile(io.BytesIO(blob)) as z:
                for i in z.infolist():
                    if i.filename.endswith(".py") and i.file_size < 1_000_000:
                        texts.append(z.read(i).decode("utf-8", "ignore"))
        else:
            texts.append(blob.decode("utf-8", "ignore"))
    except Exception:
        return ["could not scan"]
    joined = "\n".join(texts)
    return [label for pat, label in RISKY if re.search(pat, joined)]


def approval_kb(bid):
    return Kb([[Btn("✅ Approve", callback_data=f"bapp:{bid}"), Btn("❌ Reject", callback_data=f"brej:{bid}")],
               [Btn("📄 Get file", callback_data=f"gf:{bid}")]])


def review_text(bid):
    b = one("SELECT id,owner,name,approved,pending_kind,pending_main,pending_blob,pending_reqs,reqs FROM bots WHERE id=?", (bid,))
    if not b or not b["pending_kind"]:
        return "Nothing waiting for approval."
    flags = scan_code(b["pending_kind"], b["pending_blob"])
    rq = (b["pending_reqs"] or "").strip() or (b["reqs"] or "").strip()
    reqtxt = ", ".join(x.strip() for x in rq.splitlines() if x.strip() and not x.strip().startswith("#"))[:250]
    return (f"{'🆕 <b>New bot</b>' if not b['approved'] else '🔄 <b>Code update</b>'} waiting for approval\n\n"
            f"Name: <b>{esc(b['name'])}</b> (#{bid})\n"
            f"Owner: <a href=\"tg://user?id={b['owner']}\">{b['owner']}</a>\n"
            f"File: {b['pending_kind']} • entry <code>{esc(b['pending_main'])}</code> • {len(b['pending_blob']) // 1024} KB\n"
            f"Requirements: {esc(reqtxt) if reqtxt else 'none'}\n"
            f"Quick scan: {esc(', '.join(flags)) if flags else 'nothing suspicious found'} "
            "<i>(rough check, read the file)</i>")


async def send_pending_file(bot, chat_id, bid, with_buttons=False):
    b = one("SELECT name,pending_kind,pending_blob FROM bots WHERE id=?", (bid,))
    if not b or not b["pending_kind"]:
        return False
    bio = io.BytesIO(b["pending_blob"])
    bio.name = re.sub(r"[^\w.-]", "_", b["name"]) + (".zip" if b["pending_kind"] == "zip" else ".py")
    if with_buttons:
        await bot.send_document(chat_id, bio, caption=review_text(bid), parse_mode=H, reply_markup=approval_kb(bid))
    else:
        await bot.send_document(chat_id, bio)
    return True


REQUESTED = set()     # bots whose current pending upload was already sent to the admins
REQ_WAIT = 180        # seconds to wait for the requirements answer before asking the admin anyway


async def request_approval(bot, bid):
    REQUESTED.add(bid)
    for a in ADMINS:
        try:
            await send_pending_file(bot, a, bid, with_buttons=True)
        except Exception:
            logging.warning("could not send approval request to %s", a)


def apply_pending(bid):
    with db() as c:
        b = c.execute("SELECT pending_blob,pending_kind,pending_main,pending_reqs,reqs FROM bots WHERE id=?", (bid,)).fetchone()
        new_reqs = b["pending_reqs"] if (b["pending_reqs"] or "").strip() else (b["reqs"] or "")
        c.execute("UPDATE bots SET kind=?, main=?, blob=?, reqs=?, approved=1, pending_blob=NULL, pending_kind=NULL, "
                  "pending_main=NULL, pending_reqs=NULL WHERE id=?",
                  (b["pending_kind"], b["pending_main"], b["pending_blob"], new_reqs, bid))
    shutil.rmtree(bot_dir(bid), ignore_errors=True)


# ---------------- UI ----------------
async def show(update, text, kb=None):
    q = update.callback_query
    if q:
        try:
            await q.edit_message_text(text, parse_mode=H, reply_markup=kb)
            return
        except BadRequest as e:
            if "not modified" in str(e).lower():
                return
    await update.effective_chat.send_message(text, parse_mode=H, reply_markup=kb)


def menu_kb(uid):
    rows = [[Btn("🤖 My Bots", callback_data="my"), Btn("➕ New Bot", callback_data="new")],
            [Btn("ℹ️ Help", callback_data="help")]]
    if uid in ADMINS:
        rows.append([Btn("🛠 Admin", callback_data="adm")])
    return Kb(rows)


HOME = ("🚀 <b>Bot Hosting</b>\n\nUpload your Telegram bot (.py or .zip) and I'll keep it running 24/7.\n"
        "Auto-restart on crash • logs • env vars • easy updates.")

HELP = ("ℹ️ <b>How it works</b>\n\n"
        "1. ➕ <b>New Bot</b>: give it a name and send your <b>.py</b> file (or a <b>.zip</b> project).\n"
        "2. 🔐 <b>Env vars</b>: add <code>BOT_TOKEN=123:ABC</code> (or whatever your code reads with os.environ). "
        "If your token is written in the code you can skip this.\n"
        "3. 📦 <b>Requirements</b>: send a requirements.txt (a zip with one inside is detected automatically). "
        "python-telegram-bot, pyTelegramBotAPI, aiogram, requests, aiohttp and Flask are already installed.\n"
        "4. ▶️ <b>Start</b>. Use 📜 <b>Logs</b> if something is wrong.\n\n"
        "Your bot must use <b>polling</b> (not a webhook). To update code: send /update (or open the bot → 📥 Update code).\n\n"
        "🔎 New bots and code updates are checked by the admin before they go live.")


async def start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    ctx.user_data.pop("state", None)
    if not allowed(u.id):
        await update.message.reply_text(
            f"🔒 Access required.\nYour ID: <code>{u.id}</code>\nI sent your request to the admin.", parse_mode=H)
        who = f"@{u.username}" if u.username else u.first_name
        for a in ADMINS:
            try:
                await ctx.bot.send_message(a, f"🔔 Access request from {esc(who)} (<code>{u.id}</code>)", parse_mode=H,
                                           reply_markup=Kb([[Btn("✅ Approve", callback_data=f"ap:{u.id}")]]))
            except Exception:
                pass
        return
    await update.message.reply_text(HOME, parse_mode=H, reply_markup=menu_kb(u.id))


def bot_page(bid):
    b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
    if not b:
        return "Bot not found.", Kb([[Btn("◀️ Back", callback_data="my")]])
    try:
        n_env = len(json.loads(b["env"] or "{}"))
    except Exception:
        n_env = 0
    text = (f"🤖 <b>{esc(b['name'])}</b> (#{bid})\n\n"
            f"Status: {status_text(bid)}\n"
            f"Entry file: <code>{esc(b['main'] or '-')}</code>\n"
            f"Env vars: {n_env} • Requirements: {'yes' if (b['reqs'] or '').strip() else 'none'}"
            + ("\n📝 Update waiting for approval (the current version keeps running)"
               if b["approved"] and b["pending_kind"] else ""))
    kb = Kb([
        [Btn("▶️ Start", callback_data=f"st:{bid}"), Btn("⏹ Stop", callback_data=f"sp:{bid}"),
         Btn("🔄 Restart", callback_data=f"rs:{bid}")],
        [Btn("📜 Logs", callback_data=f"lg:{bid}"), Btn("🔐 Env vars", callback_data=f"ev:{bid}")],
        [Btn("📥 Update code", callback_data=f"uc:{bid}"), Btn("📦 Requirements", callback_data=f"rq:{bid}")],
        [Btn("🗑 Delete", callback_data=f"dl:{bid}"), Btn("🔃 Refresh", callback_data=f"b:{bid}")],
        [Btn("◀️ My Bots", callback_data="my")],
    ])
    return text, kb


async def my_bots(update, ctx):
    rows_db = many(f"SELECT {COLS} FROM bots WHERE owner=? ORDER BY id", (update.effective_user.id,))
    rows = [[Btn(f"{status_icon(b['id'])} {b['name']}", callback_data=f"b:{b['id']}")] for b in rows_db]
    rows.append([Btn("🏠 Menu", callback_data="menu")])
    total = one("SELECT COUNT(*) n FROM bots")["n"]
    await show(update, f"🤖 <b>My bots</b> ({len(rows_db)})\nServer slots used: {total}/{MAX_BOTS}"
               + ("" if rows_db else "\n\nYou have no bots yet. Tap ➕ New Bot."), Kb(rows))


async def admin_panel(update, ctx):
    n_bots = one("SELECT COUNT(*) n FROM bots")["n"]
    n_run = sum(1 for b in RUN if is_running(b))
    n_pend = one("SELECT COUNT(*) n FROM bots WHERE pending_kind IS NOT NULL AND pending_kind != ''")["n"]
    rows = [[Btn(f"⏳ Pending approvals ({n_pend})", callback_data="apend")],
            [Btn("🤖 All bots", callback_data="abots"), Btn("👥 Users", callback_data="ausers")],
            [Btn("💾 Backup", callback_data="abackup")],
            [Btn("🏠 Menu", callback_data="menu")]]
    await show(update, f"🛠 <b>Admin</b>\n\nBots: {n_bots}/{MAX_BOTS} • running: {n_run}", Kb(rows))


async def send_backup(bot, chat_id):
    with _lock:
        with open(DB_PATH, "rb") as f:
            data = f.read()
    bio = io.BytesIO(data)
    bio.name = "host_backup.db"
    await bot.send_document(chat_id, bio, caption="💾 Backup (contains all bot files + env vars). "
                                                  "If the host ever resets: /restore then send this file.")


_backup_task = None


def schedule_backup():
    """Send a fresh backup to the admins ~45 s after the last change."""
    global _backup_task
    if _backup_task and not _backup_task.done():
        _backup_task.cancel()

    async def later():
        await asyncio.sleep(45)
        for a in ADMINS:
            try:
                await send_backup(BOT_APP.bot, a)
            except Exception:
                logging.warning("backup to %s failed", a)
    _backup_task = asyncio.create_task(later())


# ---------------- callbacks ----------------
async def on_cb(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    uid = q.from_user.id
    await q.answer()
    d = q.data.split(":")
    k = d[0]
    # access request approval (admin only)
    if k == "ap":
        if uid not in ADMINS:
            return
        t = int(d[1])
        run("INSERT OR IGNORE INTO allowed(id,name,ts) VALUES(?,?,?)", (t, "", int(time.time())))
        await notify(t, "✅ You're approved! Send /start")
        schedule_backup()
        return await show(update, f"✅ Approved <code>{t}</code>.")
    if not allowed(uid):
        return
    try:
        if k == "menu":
            ctx.user_data.pop("state", None)
            return await show(update, HOME, menu_kb(uid))
        if k == "help":
            return await show(update, HELP, Kb([[Btn("🏠 Menu", callback_data="menu")]]))
        if k == "my":
            ctx.user_data.pop("state", None)
            return await my_bots(update, ctx)
        if k == "new":
            err = check_limits(uid)
            if err:
                return await show(update, f"⚠️ {esc(err)}", Kb([[Btn("🏠 Menu", callback_data="menu")]]))
            ctx.user_data["state"] = ("newname",)
            return await show(update, "➕ <b>New bot</b>\n\nSend a <b>name</b> for it (example: <code>giveaway</code>).",
                              Kb([[Btn("✖️ Cancel", callback_data="menu")]]))
        # admin area
        if k in ("adm", "abots", "ausers", "abackup", "rm", "apend", "apv", "bapp", "brej", "gf") and uid not in ADMINS:
            return
        if k == "apend":
            rows_db = many("SELECT id,owner,name,approved FROM bots WHERE pending_kind IS NOT NULL AND pending_kind != '' ORDER BY id")
            rows = [[Btn(f"{'🆕' if not r['approved'] else '🔄'} {r['name']} • {r['owner']}", callback_data=f"apv:{r['id']}")]
                    for r in rows_db]
            rows.append([Btn("◀️ Admin", callback_data="adm")])
            return await show(update, "⏳ <b>Waiting for your approval</b>" if rows_db else "✅ Nothing waiting for approval.", Kb(rows))
        if k == "apv":
            return await show(update, review_text(int(d[1])), approval_kb(int(d[1])))
        if k == "gf":
            await send_pending_file(ctx.bot, uid, int(d[1]))
            return
        if k in ("bapp", "brej"):
            abid = int(d[1])
            try:
                await q.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
            ab = one(f"SELECT {COLS} FROM bots WHERE id=?", (abid,))
            if not ab or not ab["pending_kind"]:
                return await show(update, "Already handled.")
            if k == "bapp":
                was = is_running(abid)
                apply_pending(abid)
                if was:
                    await restart_bot(abid)
                await notify(ab["owner"], f"✅ <b>{esc(ab['name'])}</b> was approved. "
                             + ("The new code is now running." if was else "Open it in 🤖 My Bots and press ▶️ Start."))
                schedule_backup()
                return await show(update, f"✅ Approved <b>{esc(ab['name'])}</b>.")
            if not ab["approved"]:
                await stop_bot(abid)
                run("DELETE FROM bots WHERE id=?", (abid,))
                for pth in (bot_dir(abid), libs_dir(abid)):
                    shutil.rmtree(pth, ignore_errors=True)
                await notify(ab["owner"], f"❌ <b>{esc(ab['name'])}</b> was rejected by the admin and removed.")
            else:
                run("UPDATE bots SET pending_blob=NULL, pending_kind=NULL, pending_main=NULL, pending_reqs=NULL WHERE id=?", (abid,))
                await notify(ab["owner"], f"❌ Your update for <b>{esc(ab['name'])}</b> was rejected. "
                                          "The previous version is unchanged.")
            schedule_backup()
            return await show(update, f"❌ Rejected <b>{esc(ab['name'])}</b>.")
        if k == "adm":
            return await admin_panel(update, ctx)
        if k == "abots":
            rows_db = many(f"SELECT {COLS} FROM bots ORDER BY id")
            rows = [[Btn(f"{status_icon(b['id'])} {b['name']} • {b['owner']}", callback_data=f"b:{b['id']}")] for b in rows_db]
            rows.append([Btn("◀️ Admin", callback_data="adm")])
            return await show(update, "🤖 <b>All bots</b> (name • owner id)", Kb(rows))
        if k == "ausers":
            rows_db = many("SELECT * FROM allowed ORDER BY ts")
            rows = [[Btn(f"❌ Remove {u['id']}", callback_data=f"rm:{u['id']}")] for u in rows_db]
            rows.append([Btn("◀️ Admin", callback_data="adm")])
            return await show(update, "👥 <b>Approved users</b>\nAdmins are always allowed. "
                                      "Approve someone with /approve &lt;id&gt;.", Kb(rows))
        if k == "rm":
            run("DELETE FROM allowed WHERE id=?", (int(d[1]),))
            schedule_backup()
            return await show(update, "Removed. (Their bots keep running until you delete them.)",
                              Kb([[Btn("◀️ Users", callback_data="ausers")]]))
        if k == "abackup":
            await send_backup(ctx.bot, uid)
            return
        # per-bot actions
        bid = int(d[1]) if len(d) > 1 and d[1].isdigit() else None
        b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,)) if bid else None
        if bid and not can_touch(uid, b):
            return await show(update, "Bot not found.", Kb([[Btn("🏠 Menu", callback_data="menu")]]))
        if k == "b":
            ctx.user_data.pop("state", None)
            t, kb = bot_page(bid)
            return await show(update, t, kb)
        if k == "rqs":
            stt = ctx.user_data.get("state")
            try:
                await q.edit_message_reply_markup(reply_markup=None)
            except Exception:
                pass
            if stt and stt[0] == "reqstep" and stt[1] == bid:
                return await finish_upload(ctx, q.from_user, bid, None, stt[2])
            return
        if k in ("st", "rs") and not b["approved"]:
            return await show(update, "⏳ This bot is waiting for admin approval. You'll get a message as soon as it's approved.",
                              Kb([[Btn("◀️ Back", callback_data=f"b:{bid}")]]))
        if k == "st":
            start_bot(bid)
            await asyncio.sleep(1)
            t, kb = bot_page(bid)
            return await show(update, t, kb)
        if k == "sp":
            await stop_bot(bid)
            t, kb = bot_page(bid)
            return await show(update, t, kb)
        if k == "rs":
            await restart_bot(bid)
            await asyncio.sleep(1)
            t, kb = bot_page(bid)
            return await show(update, t, kb)
        if k == "lg":
            log = tail_log(bid) or "(no output yet)"
            return await show(update, f"📜 <b>{esc(b['name'])}</b> logs\n<pre>{esc(log)[-3400:]}</pre>",
                              Kb([[Btn("🔃 Refresh", callback_data=f"lg:{bid}"), Btn("◀️ Back", callback_data=f"b:{bid}")]]))
        if k == "ev":
            ctx.user_data["state"] = ("env", bid)
            try:
                keys = list(json.loads(b["env"] or "{}").keys())
            except Exception:
                keys = []
            return await show(update, "🔐 <b>Env vars</b>\n\nCurrent: " + (", ".join(f"<code>{esc(x)}</code>" for x in keys) or "none")
                              + "\n\nSend them one per line:\n<code>BOT_TOKEN=123456:ABC\nADMIN_ID=12345</code>\n"
                                "This <b>replaces</b> all variables. Send <code>-</code> to clear. "
                                "I delete your message after saving.",
                              Kb([[Btn("✖️ Cancel", callback_data=f"b:{bid}")]]))
        if k == "uc":
            ctx.user_data["state"] = ("code", bid)
            return await show(update, "📥 Send the new <b>.py</b> or <b>.zip</b> file. The bot restarts automatically if it is running.",
                              Kb([[Btn("✖️ Cancel", callback_data=f"b:{bid}")]]))
        if k == "rq":
            ctx.user_data["state"] = ("reqs", bid)
            return await show(update, "📦 Send <b>requirements.txt</b> (as a file or pasted text). Send <code>-</code> to clear.\n\n"
                                      f"Current:\n<pre>{esc((b['reqs'] or '(none)')[:1500])}</pre>",
                              Kb([[Btn("✖️ Cancel", callback_data=f"b:{bid}")]]))
        if k == "dl":
            return await show(update, f"🗑 Delete <b>{esc(b['name'])}</b> and all its files? This cannot be undone.",
                              Kb([[Btn("✅ Yes, delete", callback_data=f"dly:{bid}"), Btn("✖️ No", callback_data=f"b:{bid}")]]))
        if k == "dly":
            await stop_bot(bid)
            run("DELETE FROM bots WHERE id=?", (bid,))
            for p in (bot_dir(bid), libs_dir(bid)):
                shutil.rmtree(p, ignore_errors=True)
            try:
                os.remove(log_path(bid))
            except OSError:
                pass
            schedule_backup()
            return await show(update, "🗑 Deleted.", Kb([[Btn("🤖 My Bots", callback_data="my")]]))
    except Exception:
        logging.exception("callback error")


# ---------------- messages (uploads / text input) ----------------
async def read_document(m, limit=MAX_UPLOAD):
    doc = m.document
    if doc.file_size and doc.file_size > limit:
        raise ValueError(f"File too big (max {limit // 1024 // 1024} MB).")
    f = await doc.get_file()
    return doc.file_name or "", bytes(await f.download_as_bytearray())


async def delayed_request(bot, bid):
    """If the user never answers the requirements question, still send the bot to the admin."""
    await asyncio.sleep(REQ_WAIT)
    r = one("SELECT pending_kind FROM bots WHERE id=?", (bid,))
    if r and r["pending_kind"] and bid not in REQUESTED:
        await request_approval(bot, bid)


async def ask_reqs(ctx, u, bid, is_new):
    ctx.user_data["state"] = ("reqstep", bid, is_new)
    await ctx.bot.send_message(
        u.id, "📦 <b>Add requirements or skip</b>\n\nDoes your bot need extra libraries? Send a <b>requirements.txt</b> "
              "(as a file or pasted text), or tap <b>Skip</b>.\n\nAlready installed: python-telegram-bot, "
              "pyTelegramBotAPI, aiogram, requests, aiohttp, Flask.",
        parse_mode=H, reply_markup=Kb([[Btn("⏭ Skip", callback_data=f"rqs:{bid}")]]))
    if u.id not in ADMINS:
        asyncio.create_task(delayed_request(ctx.bot, bid))


async def finish_upload(ctx, u, bid, reqs, is_new):
    """Last step of a new bot / code update. reqs=None means 'skip'."""
    ctx.user_data.pop("state", None)
    b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
    if not b:
        return
    if u.id in ADMINS:
        if reqs is not None:
            run("UPDATE bots SET reqs=? WHERE id=?", (reqs, bid))
            shutil.rmtree(bot_dir(bid), ignore_errors=True)
        was = is_running(bid)
        if was:
            await restart_bot(bid)
        note = ("✅ Created!\nNext: add 🔐 Env vars (BOT_TOKEN) if needed, then ▶️ Start." if is_new
                else "✅ Code updated" + (" and the bot was restarted." if was else "."))
    else:
        if reqs is not None:
            run("UPDATE bots SET pending_reqs=? WHERE id=?", (reqs, bid))
        if bid not in REQUESTED:
            await request_approval(ctx.bot, bid)
        elif reqs:
            for a in ADMINS:
                try:
                    await ctx.bot.send_message(a, f"📦 Requirements added for <b>{esc(b['name'])}</b> (#{bid}):\n"
                                                  f"<pre>{esc(reqs[:800])}</pre>", parse_mode=H, reply_markup=approval_kb(bid))
                except Exception:
                    pass
        note = ("📨 Sent to the admin for approval. You'll get a message when it's approved.\n"
                "Meanwhile you can add 🔐 Env vars." if is_new else
                "📨 Update sent to the admin for approval." + (" The current version keeps running until then." if b["approved"] else ""))
    schedule_backup()
    t, kb = bot_page(bid)
    await ctx.bot.send_message(u.id, note + "\n\n" + t, parse_mode=H, reply_markup=kb)


async def on_message(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u, m = update.effective_user, update.message
    if not allowed(u.id):
        return
    st = ctx.user_data.get("state")
    if not st:
        return
    kind = st[0]
    text = (m.text or "").strip()
    try:
        if kind == "newname":
            name = re.sub(r"\s+", " ", text)[:24]
            if not name:
                return await m.reply_text("Send the name as text.")
            ctx.user_data["state"] = ("newcode", name)
            return await m.reply_text(f"Now send the code for <b>{esc(name)}</b>: a <b>.py</b> file or a <b>.zip</b> project.",
                                      parse_mode=H)
        if kind == "newcode":
            if not m.document:
                return await m.reply_text("Please send the file (.py or .zip).")
            err = check_limits(u.id)
            if err:
                ctx.user_data.pop("state", None)
                return await m.reply_text(f"⚠️ {esc(err)}", parse_mode=H)
            fname, raw = await read_document(m)
            k, main, reqs = parse_upload(fname, raw)
            if u.id in ADMINS:
                bid = run("INSERT INTO bots(owner,name,kind,main,blob,reqs,ts) VALUES(?,?,?,?,?,?,?)",
                          (u.id, st[1], k, main, raw, reqs, int(time.time())))
            else:
                bid = run("INSERT INTO bots(owner,name,kind,main,blob,reqs,ts,approved,pending_kind,pending_main,"
                          "pending_blob,pending_reqs) VALUES(?,?,?,?,?,?,?,0,?,?,?,?)",
                          (u.id, st[1], "", "", b"", "", int(time.time()), k, main, raw, reqs))
            REQUESTED.discard(bid)
            schedule_backup()
            if reqs.strip():      # the zip already contains a requirements.txt
                return await finish_upload(ctx, u, bid, None, True)
            return await ask_reqs(ctx, u, bid, True)
        if kind == "code":
            bid = st[1]
            b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
            if not can_touch(u.id, b):
                return
            if not m.document:
                return await m.reply_text("Please send the file (.py or .zip).")
            fname, raw = await read_document(m)
            k, main, reqs = parse_upload(fname, raw)
            REQUESTED.discard(bid)
            if u.id not in ADMINS:
                run("UPDATE bots SET pending_kind=?, pending_main=?, pending_blob=?, pending_reqs=? WHERE id=?",
                    (k, main, raw, reqs, bid))
            else:
                new_reqs = reqs if reqs.strip() else (b["reqs"] or "")
                run("UPDATE bots SET kind=?, main=?, blob=?, reqs=?, approved=1 WHERE id=?", (k, main, raw, new_reqs, bid))
                shutil.rmtree(bot_dir(bid), ignore_errors=True)
            schedule_backup()
            if reqs.strip():
                return await finish_upload(ctx, u, bid, None, False)
            return await ask_reqs(ctx, u, bid, False)
        if kind == "reqstep":
            bid = st[1]
            if m.document:
                _, raw = await read_document(m)
                text = raw.decode("utf-8", "ignore").strip()
            if not text:
                return await m.reply_text("Send requirements.txt (file or text), or tap ⏭ Skip.")
            return await finish_upload(ctx, u, bid, None if text.lower() in ("-", "skip") else text, st[2])
        if kind == "reqs":
            bid = st[1]
            b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
            if not can_touch(u.id, b):
                return
            if m.document:
                _, raw = await read_document(m)
                text = raw.decode("utf-8", "ignore").strip()
            if not text:
                return await m.reply_text("Send the requirements as text or a .txt file.")
            new = "" if text == "-" else text
            run("UPDATE bots SET reqs=? WHERE id=?", (new, bid))
            shutil.rmtree(bot_dir(bid), ignore_errors=True)
            ctx.user_data.pop("state", None)
            was = is_running(bid)
            if was:
                await restart_bot(bid)
            schedule_backup()
            t, kb = bot_page(bid)
            return await m.reply_text("✅ Requirements saved" + (" (restarting to install them)." if was else "."),
                                      parse_mode=H, reply_markup=kb)
        if kind == "env":
            bid = st[1]
            b = one(f"SELECT {COLS} FROM bots WHERE id=?", (bid,))
            if not can_touch(u.id, b) or not text:
                return
            env = {}
            if text != "-":
                for line in text.splitlines():
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "=" not in line:
                        return await m.reply_text(f"Bad line: <code>{esc(line[:40])}</code>\nUse KEY=VALUE, one per line.",
                                                  parse_mode=H)
                    key, val = line.split("=", 1)
                    key = key.strip()
                    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                        return await m.reply_text(f"Bad name: <code>{esc(key[:30])}</code>", parse_mode=H)
                    env[key] = val.strip().strip('"').strip("'")
            run("UPDATE bots SET env=? WHERE id=?", (json.dumps(env), bid))
            ctx.user_data.pop("state", None)
            try:
                await m.delete()
            except Exception:
                pass
            was = is_running(bid)
            if was:
                await restart_bot(bid)
            schedule_backup()
            t, kb = bot_page(bid)
            return await ctx.bot.send_message(u.id, f"✅ {len(env)} variable(s) saved" + (" and bot restarted." if was else "."),
                                              parse_mode=H, reply_markup=kb)
        if kind == "restore":
            if u.id not in ADMINS:
                return
            if not m.document:
                return await m.reply_text("Send the backup .db file, or /cancel.")
            _, raw = await read_document(m, limit=20 * 1024 * 1024)
            if not raw.startswith(b"SQLite format 3"):
                return await m.reply_text("That is not a valid backup file.")
            for bid in list(RUN):
                await stop_bot(bid, persist=False)
            with _lock:
                with open(DB_PATH, "wb") as f:
                    f.write(raw)
            init_db()
            shutil.rmtree(os.path.join(DATA_DIR, "bots"), ignore_errors=True)
            os.makedirs(os.path.join(DATA_DIR, "bots"), exist_ok=True)
            ctx.user_data.pop("state", None)
            n = 0
            for b in many("SELECT id FROM bots WHERE autostart=1"):
                start_bot(b["id"])
                n += 1
            return await m.reply_text(f"✅ Restored. Restarting {n} bot(s).")
    except ValueError as e:
        return await m.reply_text(f"⚠️ {e}", parse_mode=H)
    except Exception:
        logging.exception("message error")
        return await m.reply_text("⚠️ Something went wrong. Try again.")


# ---------------- commands ----------------
async def update_cmd(update, ctx):
    u = update.effective_user
    if not allowed(u.id):
        return
    ctx.user_data.pop("state", None)
    if u.id in ADMINS:
        mine = many(f"SELECT {COLS} FROM bots ORDER BY id")      # admin can update any bot
    else:
        mine = many(f"SELECT {COLS} FROM bots WHERE owner=? ORDER BY id", (u.id,))
    if not mine:
        return await update.message.reply_text("You have no bots yet. Use ➕ New Bot in /start.")
    rows = [[Btn(f"{status_icon(b['id'])} {b['name']}" + (f" • {b['owner']}" if u.id in ADMINS else ""),
                 callback_data=f"uc:{b['id']}")] for b in mine]
    note = "" if u.id in ADMINS else "\n\n🔎 The admin checks updates before they go live."
    await update.message.reply_text("📥 <b>Which bot do you want to update?</b>" + note, parse_mode=H,
                                    reply_markup=Kb(rows))


async def approve_cmd(update, ctx):
    if update.effective_user.id not in ADMINS:
        return
    try:
        t = int(ctx.args[0])
    except Exception:
        return await update.message.reply_text("Usage: /approve <user id>")
    run("INSERT OR IGNORE INTO allowed(id,name,ts) VALUES(?,?,?)", (t, "", int(time.time())))
    schedule_backup()
    await update.message.reply_text(f"✅ Approved {t}")
    await notify(t, "✅ You're approved! Send /start")


async def backup_cmd(update, ctx):
    if update.effective_user.id in ADMINS:
        await send_backup(ctx.bot, update.effective_user.id)


async def restore_cmd(update, ctx):
    if update.effective_user.id not in ADMINS:
        return
    ctx.user_data["state"] = ("restore",)
    await update.message.reply_text("Send the backup <b>.db</b> file now (or /cancel).", parse_mode=H)


async def cancel_cmd(update, ctx):
    ctx.user_data.pop("state", None)
    await update.message.reply_text("Cancelled.", reply_markup=menu_kb(update.effective_user.id)
                                    if allowed(update.effective_user.id) else None)


# ---------------- keep-alive web server (Render + UptimeRobot) ----------------
class Ping(BaseHTTPRequestHandler):
    def _ok(self):
        self.send_response(200)
        self.end_headers()

    def do_GET(self):
        self._ok()
        self.wfile.write(b"ok")

    def do_HEAD(self):
        self._ok()

    def log_message(self, *a):
        pass


def run_web():
    HTTPServer(("0.0.0.0", int(os.environ.get("PORT", "10000"))), Ping).serve_forever()


async def boot_bots():
    for b in many("SELECT id FROM bots WHERE autostart=1 ORDER BY id"):
        start_bot(b["id"])
        await asyncio.sleep(3)   # stagger so pip installs / memory spikes don't overlap


async def post_init(app):
    global BOT_APP
    BOT_APP = app
    if FRESH:
        for a in ADMINS:
            try:
                await app.bot.send_message(a, "ℹ️ Started with a <b>fresh database</b>. If this was a restart, send /restore "
                                              "and then your latest backup file.", parse_mode=H)
            except Exception:
                pass
    asyncio.create_task(boot_bots())


def main():
    global FRESH
    FRESH = not os.path.exists(DB_PATH)
    init_db()
    threading.Thread(target=run_web, daemon=True).start()
    app = Application.builder().token(TOKEN).post_init(post_init).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("update", update_cmd))
    app.add_handler(CommandHandler("approve", approve_cmd))
    app.add_handler(CommandHandler("backup", backup_cmd))
    app.add_handler(CommandHandler("restore", restore_cmd))
    app.add_handler(CommandHandler("cancel", cancel_cmd))
    app.add_handler(CallbackQueryHandler(on_cb))
    app.add_handler(MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND & (filters.TEXT | filters.Document.ALL),
                                   on_message))
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()
