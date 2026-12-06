import asyncio
import os
import re
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

from pymongo import MongoClient

# Python 3.12+: an event loop must exist before Pyrogram is imported.
loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

from pyrogram import Client, filters, idle
from pyrogram.errors import FloodWait, MessageNotModified


# ---------------- CONFIG (ENV) ----------------
def required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Environment variable '{name}' is not set.")
    return value


def parse_ids(raw: str) -> set:
    ids = set()
    for part in re.split(r"[,\s]+", raw or ""):
        if part.lstrip("-").isdigit():
            ids.add(int(part))
    return ids


API_ID = int(required("API_ID"))
API_HASH = required("API_HASH")
BOT_TOKEN = required("BOT_TOKEN")
MONGO_URI = required("MONGO_URI")
DB_NAME = os.getenv("DB_NAME", "ForwardBotDB")

OWNER_ID = int(required("OWNER_ID"))
ADMIN_IDS = parse_ids(os.getenv("ADMIN_IDS", "")) | {OWNER_ID}

FORWARD_DELAY = float(os.getenv("FORWARD_DELAY", "1.5"))  # seconds between forwarded files
START_TIME = time.time()


# ---------------- HEALTH SERVER ----------------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, format, *args):
        pass


def start_health_server():
    port = int(os.getenv("PORT", "8000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"Health server listening on port {port}", flush=True)


# ---------------- DATABASE ----------------
mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=20000)
db = mongo_client[DB_NAME]
channels_col = db["channels"]
files_col = db["files"]
checkpoints_col = db["forward_checkpoints"]

try:
    mongo_client.admin.command("ping")
    print("MongoDB connected successfully!", flush=True)
except Exception as e:
    print("MongoDB connection error:", e, flush=True)

try:
    files_col.create_index([("chat_id", 1), ("date", 1), ("_id", 1)])
    files_col.create_index([("date", 1), ("_id", 1)])
    files_col.create_index("file_unique_id")
except Exception as e:
    print("Index error:", e, flush=True)


# ---------------- HELPERS ----------------
def human_size(size_bytes) -> str:
    size = float(size_bytes or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.2f} {unit}" if unit in ("GB", "TB") else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def human_duration(seconds) -> str:
    seconds = int(max(0, seconds))
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h:
        parts.append(f"{h}h")
    if m and not d:
        parts.append(f"{m}m")
    if not parts:
        parts.append(f"{s}s")
    return " ".join(parts)


def esc(value) -> str:
    return str(value).replace("`", "'")[:300]


def clean_md(text) -> str:
    return re.sub(r"[*_`\[\]]", "", str(text or ""))


def parse_chat_ref(raw: str):
    raw = (raw or "").strip()
    if re.fullmatch(r"-?\d+", raw):
        return int(raw)
    return raw.replace("https://t.me/", "").lstrip("@")


def read_rss_mb():
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except Exception:
        pass
    try:
        import resource
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    except Exception:
        return None


def read_mem_limit_mb():
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            with open(path) as f:
                raw = f.read().strip()
            if raw.isdigit() and int(raw) < (1 << 50):
                return int(raw) / 1024 / 1024
        except Exception:
            pass
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) / 1024
    except Exception:
        pass
    return None


def per_channel_stats() -> dict:
    out = {}
    pipeline = [{"$group": {"_id": "$chat_id", "count": {"$sum": 1}, "size": {"$sum": {"$ifNull": ["$size", 0]}}}}]
    for row in files_col.aggregate(pipeline):
        out[row["_id"]] = (row["count"], row["size"])
    return out


async def safe_edit(msg, text):
    try:
        await msg.edit_text(text)
    except MessageNotModified:
        pass
    except Exception:
        pass


# ---------------- STATE ----------------
CONNECTED = set()
RUNNING = {"forward": False, "import": False}
CANCEL = {"forward": False, "import": False}
BG_TASKS = set()
_ME = None


def reload_connected():
    CONNECTED.clear()
    for doc in channels_col.find({}, {"_id": 1}):
        CONNECTED.add(int(doc["_id"]))


def spawn(coro):
    task = asyncio.create_task(coro)
    BG_TASKS.add(task)
    task.add_done_callback(BG_TASKS.discard)
    return task


# ---------------- CLIENT ----------------
bot = Client(
    "ForwardBackupBot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)


async def get_me_cached(client):
    global _ME
    if _ME is None:
        _ME = await client.get_me()
    return _ME


async def bot_status_in(client, ref):
    """Returns (ok, is_admin, chat, error)."""
    try:
        chat = await client.get_chat(ref)
    except Exception as e:
        return False, False, None, e
    is_admin = False
    try:
        me = await get_me_cached(client)
        member = await client.get_chat_member(chat.id, me.id)
        status = str(getattr(member.status, "value", member.status)).lower()
        is_admin = status in {"owner", "creator", "administrator", "admin"}
    except Exception:
        is_admin = False
    return True, is_admin, chat, None


# ---------------- FILTERS ----------------
async def _is_admin(_, __, m):
    return bool(m.from_user) and m.from_user.id in ADMIN_IDS


async def _is_connected(_, __, m):
    return bool(m.chat) and int(m.chat.id) in CONNECTED


admin_filter = filters.create(_is_admin)
connected_filter = filters.create(_is_connected)
media_filter = filters.document | filters.video | filters.audio | filters.animation | filters.photo

MEDIA_KINDS = ("document", "video", "audio", "animation", "photo")


# ---------------- SAVING FILES ----------------
def extract_media(message):
    for kind in MEDIA_KINDS:
        media = getattr(message, kind, None)
        if media:
            return kind, media
    return None, None


def save_message(message) -> bool:
    kind, media = extract_media(message)
    if not media or not message.chat:
        return False

    caption = message.caption
    caption_html = None
    if caption:
        caption_html = getattr(caption, "html", None) or str(caption)

    raw_name = getattr(media, "file_name", None)
    if not raw_name:
        first_line = next((ln.strip() for ln in str(caption or "").splitlines() if ln.strip()), "")
        raw_name = first_line or kind.title()

    chat_id = int(message.chat.id)
    doc = {
        "chat_id": chat_id,
        "msg_id": int(message.id),
        "kind": kind,
        "file_id": media.file_id,
        "file_unique_id": media.file_unique_id,
        "file_name": str(raw_name)[:300],
        "size": int(getattr(media, "file_size", 0) or 0),
        "caption": caption_html,
        "date": message.date or datetime.fromtimestamp(0),
    }
    files_col.update_one(
        {"_id": f"{chat_id}_{message.id}"},
        {"$set": doc, "$setOnInsert": {"saved_at": time.time()}},
        upsert=True,
    )
    return True


@bot.on_message(connected_filter & media_filter)
async def on_new_file(client, message):
    try:
        if await asyncio.to_thread(save_message, message):
            chat_id = int(message.chat.id)
            await asyncio.to_thread(
                lambda: channels_col.update_one({"_id": chat_id}, {"$set": {"last_file_at": time.time()}})
            )
    except Exception as e:
        print(f"[SAVE ERROR] {type(e).__name__}: {e}", flush=True)


@bot.on_edited_message(connected_filter & media_filter)
async def on_edited_file(client, message):
    try:
        await asyncio.to_thread(save_message, message)
    except Exception as e:
        print(f"[SAVE EDITED ERROR] {type(e).__name__}: {e}", flush=True)


# ---------------- COMMANDS ----------------
HELP_TEXT = (
    "🛡 **Forward / Backup Bot**\n\n"
    "/connect -1001234567890 — connect one or more channels (send several IDs separated by spaces)\n"
    "/disconnect -1001234567890 — stop saving from a channel (saved files stay)\n"
    "/channels — connected channels and their status\n"
    "/status — files saved, total size, RAM, uptime\n"
    "/forward TARGET_ID — send all saved files to another channel\n"
    "/forward TARGET_ID SOURCE_ID — only files saved from one source channel\n"
    "/forward TARGET_ID fresh — start from the beginning again\n"
    "/import CHANNEL_ID — save the old posts of a connected channel (optional: START_ID END_ID)\n"
    "/stop — stop a running forward or import\n\n"
    "Make this bot an **admin** in every channel you connect, and in the target channel for /forward."
)


@bot.on_message(filters.private & filters.command(["start", "help"]) & admin_filter)
async def start_cmd(client, message):
    await message.reply_text(HELP_TEXT)


@bot.on_message(filters.private & filters.command(["start", "help"]) & ~admin_filter)
async def start_denied(client, message):
    await message.reply_text("🔒 This is a private bot.")


@bot.on_message(filters.private & admin_filter & filters.command("connect"))
async def connect_cmd(client, message):
    refs = message.command[1:]
    if not refs:
        await message.reply_text("Usage: `/connect -1001234567890`\nYou can send several IDs separated by spaces.")
        return

    lines = []
    for raw in refs:
        ref = parse_chat_ref(raw)
        ok, is_admin, chat, err = await bot_status_in(client, ref)
        if not ok:
            lines.append(
                f"❌ `{raw}` — {esc(err)}\n"
                "   Add this bot to that channel as an admin first. Channel IDs start with `-100`."
            )
            continue

        chat_id = int(chat.id)
        title = getattr(chat, "title", None) or str(chat_id)
        username = getattr(chat, "username", None)
        await asyncio.to_thread(
            lambda: channels_col.update_one(
                {"_id": chat_id},
                {
                    "$set": {"title": title, "username": username, "added_by": message.from_user.id},
                    "$setOnInsert": {"added_at": time.time()},
                },
                upsert=True,
            )
        )
        CONNECTED.add(chat_id)
        line = f"✅ **{clean_md(title)}** (`{chat_id}`) connected."
        if not is_admin:
            line += "\n⚠️ The bot is not an admin there. Telegram only delivers channel posts to admins — make it an admin."
        lines.append(line)

    lines.append("\nNew files posted there are saved automatically. Use /import to save the old ones.")
    await message.reply_text("\n".join(lines))


@bot.on_message(filters.private & admin_filter & filters.command("disconnect"))
async def disconnect_cmd(client, message):
    refs = message.command[1:]
    if not refs:
        await message.reply_text("Usage: `/disconnect -1001234567890`")
        return
    lines = []
    for raw in refs:
        ref = parse_chat_ref(raw)
        chat_id = ref if isinstance(ref, int) else None
        if chat_id is None:
            ok, _, chat, _ = await bot_status_in(client, ref)
            chat_id = int(chat.id) if ok else None
        if chat_id is None:
            lines.append(f"❌ `{raw}` — channel not found.")
            continue
        result = await asyncio.to_thread(lambda: channels_col.delete_one({"_id": chat_id}))
        CONNECTED.discard(chat_id)
        if result.deleted_count:
            lines.append(f"✅ `{chat_id}` disconnected. Saved files are kept.")
        else:
            lines.append(f"⚠️ `{chat_id}` was not connected.")
    await message.reply_text("\n".join(lines))


@bot.on_message(filters.private & admin_filter & filters.command("channels"))
async def channels_cmd(client, message):
    chans = await asyncio.to_thread(lambda: list(channels_col.find({}).sort("added_at", 1)))
    if not chans:
        await message.reply_text("No channels connected yet.\nUse `/connect -1001234567890`")
        return

    stats = await asyncio.to_thread(per_channel_stats)
    lines = ["📡 **Connected Channels**\n"]
    for ch in chans:
        cid = int(ch["_id"])
        ok, is_admin, _, err = await bot_status_in(client, cid)
        if ok and is_admin:
            state = "✅ Working"
        elif ok:
            state = "⚠️ Not admin (new posts are not received)"
        else:
            state = f"❌ No access ({esc(type(err).__name__)})"
        count, size = stats.get(cid, (0, 0))
        last = ch.get("last_file_at")
        last_txt = f"{human_duration(time.time() - last)} ago" if last else "never"
        lines.append(
            f"**{clean_md(ch.get('title') or cid)}** (`{cid}`)\n"
            f"   {state}\n"
            f"   📁 {count:,} files • 💾 {human_size(size)} • 🕒 last file: {last_txt}\n"
        )
    await message.reply_text("\n".join(lines)[:4000])


@bot.on_message(filters.private & admin_filter & filters.command("status"))
async def status_cmd(client, message):
    stats = await asyncio.to_thread(per_channel_stats)
    total_files = sum(c for c, _ in stats.values())
    total_size = sum(s for _, s in stats.values())

    chans = await asyncio.to_thread(lambda: list(channels_col.find({})))
    working = 0
    for ch in chans:
        ok, is_admin, _, _ = await bot_status_in(client, int(ch["_id"]))
        if ok and is_admin:
            working += 1

    rss = read_rss_mb()
    limit = read_mem_limit_mb()
    if rss and limit:
        ram = f"{rss:.0f} MB / {limit:.0f} MB ({rss / limit * 100:.0f}%)"
    elif rss:
        ram = f"{rss:.0f} MB"
    else:
        ram = "unknown"

    db_size = "unknown"
    try:
        info = await asyncio.to_thread(lambda: db.command("dbStats"))
        db_size = human_size(info.get("dataSize", 0) + info.get("indexSize", 0))
    except Exception:
        pass

    jobs = []
    if RUNNING["forward"]:
        jobs.append("forwarding")
    if RUNNING["import"]:
        jobs.append("importing")

    await message.reply_text(
        "📊 **Bot Status**\n\n"
        f"📁 **Files saved:** `{total_files:,}`\n"
        f"💾 **Total size:** `{human_size(total_size)}`\n"
        f"📡 **Channels:** `{len(chans)}` connected, `{working}` working\n"
        f"🧠 **RAM:** `{ram}`\n"
        f"🗄 **Database:** `{db_size}`\n"
        f"⏱ **Uptime:** `{human_duration(time.time() - START_TIME)}`\n"
        f"⚙️ **Jobs:** `{', '.join(jobs) if jobs else 'idle'}`"
    )


@bot.on_message(filters.private & admin_filter & filters.command("stop"))
async def stop_cmd(client, message):
    stopped = []
    for name in ("forward", "import"):
        if RUNNING[name]:
            CANCEL[name] = True
            stopped.append(name)
    if stopped:
        await message.reply_text(f"🛑 Stopping: {', '.join(stopped)} ...")
    else:
        await message.reply_text("Nothing is running.")


# ---------------- FORWARD JOB ----------------
FATAL_HINT = (
    "Make sure this bot is an **admin** in the target channel with permission to post."
)


def position_query(base: dict, last):
    q = dict(base)
    if last:
        q["$or"] = [
            {"date": {"$gt": last[0]}},
            {"date": last[0], "_id": {"$gt": last[1]}},
        ]
    return q


def fetch_batch(base: dict, last, limit: int = 100):
    return list(
        files_col.find(position_query(base, last)).sort([("date", 1), ("_id", 1)]).limit(limit)
    )


def save_checkpoint(key: str, pos, sent_inc: int):
    checkpoints_col.update_one(
        {"_id": key},
        {
            "$set": {"last_date": pos[0], "last_id": pos[1], "updated": time.time()},
            "$inc": {"sent": sent_inc},
        },
        upsert=True,
    )


async def send_one(client, target_id: int, doc: dict):
    """Returns (ok, error)."""
    last_err = None
    for _ in range(4):
        try:
            await client.send_cached_media(target_id, doc["file_id"], caption=doc.get("caption") or "")
            return True, None
        except FloodWait as e:
            await asyncio.sleep(int(e.value) + 1)
            continue
        except Exception as e:
            last_err = e

        # The file_id failed: try copying the original post instead.
        try:
            await client.copy_message(target_id, int(doc["chat_id"]), int(doc["msg_id"]))
            return True, None
        except FloodWait as e:
            await asyncio.sleep(int(e.value) + 1)
            continue
        except Exception as e:
            last_err = e
            break
    return False, last_err


def forward_progress(done, total, sent, skipped, failed, started) -> str:
    pct = int(done * 100 / total) if total else 100
    return (
        f"⏳ **Forwarding...** {done}/{total} ({pct}%)\n\n"
        f"✅ Sent: `{sent}`\n"
        f"⏭ Duplicates skipped: `{skipped}`\n"
        f"❌ Failed: `{failed}`\n"
        f"⏱ Elapsed: `{human_duration(time.time() - started)}`\n\n"
        "Send /stop to cancel."
    )


async def run_forward(client, status_msg, target_id, source, last, total, cp_key):
    RUNNING["forward"] = True
    CANCEL["forward"] = False
    base = {"chat_id": source} if source else {}
    sent = skipped = failed = 0
    fails_in_row = 0
    last_error = None
    seen = set()
    ckpt = last
    pos = last
    unsaved = 0
    since_ckpt = 0
    last_edit = 0.0
    started = time.time()
    reason = "done"

    try:
        while True:
            batch = await asyncio.to_thread(fetch_batch, base, pos, 100)
            if not batch:
                break
            for doc in batch:
                if CANCEL["forward"]:
                    reason = "stopped"
                    break
                pos = (doc["date"], doc["_id"])
                uid = doc.get("file_unique_id")

                if uid and uid in seen:
                    skipped += 1
                    ckpt = pos
                else:
                    ok, err = await send_one(client, target_id, doc)
                    if ok:
                        sent += 1
                        unsaved += 1
                        fails_in_row = 0
                        ckpt = pos
                        if uid:
                            seen.add(uid)
                    else:
                        failed += 1
                        fails_in_row += 1
                        last_error = err
                        print(f"[FORWARD ERROR] {doc['_id']}: {type(err).__name__}: {err}", flush=True)
                        if fails_in_row >= 5:
                            reason = "errors"
                            break
                    await asyncio.sleep(FORWARD_DELAY)

                since_ckpt += 1
                if since_ckpt >= 20 and ckpt:
                    await asyncio.to_thread(save_checkpoint, cp_key, ckpt, unsaved)
                    since_ckpt = 0
                    unsaved = 0

                now = time.time()
                if now - last_edit > 10:
                    last_edit = now
                    await safe_edit(
                        status_msg,
                        forward_progress(sent + skipped + failed, total, sent, skipped, failed, started),
                    )
            if reason != "done":
                break

        if ckpt:
            await asyncio.to_thread(save_checkpoint, cp_key, ckpt, unsaved)

        title = {
            "done": "✅ **Forward complete!**",
            "stopped": "🛑 **Forward stopped.** Run the same command again to continue.",
            "errors": "⚠️ **Forward aborted** after 5 failures in a row.",
        }[reason]
        text = (
            f"{title}\n\n"
            f"✅ Sent: `{sent}`\n"
            f"⏭ Duplicates skipped: `{skipped}`\n"
            f"❌ Failed: `{failed}`\n"
            f"⏱ Time: `{human_duration(time.time() - started)}`"
        )
        if reason == "errors":
            text += f"\n\nLast error: `{esc(type(last_error).__name__)}: {esc(last_error)}`\n{FATAL_HINT}"
        await safe_edit(status_msg, text)
        await status_msg.reply_text(text)
    except Exception as e:
        print(f"[FORWARD JOB ERROR] {type(e).__name__}: {e}", flush=True)
        await status_msg.reply_text(f"❌ Forward job crashed: `{esc(e)}`")
    finally:
        RUNNING["forward"] = False
        CANCEL["forward"] = False


@bot.on_message(filters.private & admin_filter & filters.command("forward"))
async def forward_cmd(client, message):
    if RUNNING["forward"]:
        await message.reply_text("⚠️ A forward is already running. Send /stop to cancel it.")
        return

    args = message.command[1:]
    fresh = any(a.lower() == "fresh" for a in args)
    args = [a for a in args if a.lower() != "fresh"]
    if not args:
        await message.reply_text(
            "Usage:\n"
            "`/forward -1009876543210` — all saved files\n"
            "`/forward -1009876543210 -1001234567890` — only from one source channel\n"
            "Add `fresh` at the end to start from the beginning."
        )
        return

    target_ref = parse_chat_ref(args[0])
    ok, is_admin, chat, err = await bot_status_in(client, target_ref)
    if not ok:
        await message.reply_text(f"❌ Cannot access the target channel: `{esc(err)}`\n{FATAL_HINT}")
        return
    target_id = int(chat.id)

    source = None
    if len(args) > 1:
        src_ref = parse_chat_ref(args[1])
        if not isinstance(src_ref, int):
            await message.reply_text("⚠️ The source must be a numeric channel ID like `-1001234567890`.")
            return
        source = src_ref

    cp_key = f"{target_id}:{source or 'all'}"
    if fresh:
        await asyncio.to_thread(lambda: checkpoints_col.delete_one({"_id": cp_key}))

    cp = await asyncio.to_thread(lambda: checkpoints_col.find_one({"_id": cp_key}))
    last = (cp["last_date"], cp["last_id"]) if cp and cp.get("last_date") is not None else None

    base = {"chat_id": source} if source else {}
    total = await asyncio.to_thread(lambda: files_col.count_documents(position_query(base, last)))
    if total == 0:
        await message.reply_text(
            "Nothing new to forward.\n"
            "(Add `fresh` to the command if you want to send everything again.)"
        )
        return

    note = "Continuing from the last checkpoint." if last else "Starting from the first saved file."
    eta = human_duration(total * FORWARD_DELAY)
    status_msg = await message.reply_text(
        f"🚀 Forwarding **{total:,}** files to **{clean_md(chat.title)}** (`{target_id}`)\n"
        f"{note}\nEstimated time: about `{eta}`\n\nSend /stop to cancel."
    )
    spawn(run_forward(client, status_msg, target_id, source, last, total, cp_key))


# ---------------- IMPORT JOB (old posts) ----------------
async def run_import(client, status_msg, cid, start_id, end_id):
    RUNNING["import"] = True
    CANCEL["import"] = False
    saved = 0
    posts = 0
    empty_streak = 0
    cur = start_id
    reason = "done"
    last_edit = 0.0
    started = time.time()

    try:
        while True:
            if CANCEL["import"]:
                reason = "stopped"
                break
            if end_id and cur > end_id:
                break

            upper = min(cur + 99, end_id) if end_id else cur + 99
            ids = list(range(cur, upper + 1))
            try:
                msgs = await client.get_messages(cid, ids)
            except FloodWait as e:
                await asyncio.sleep(int(e.value) + 1)
                continue
            except Exception as e:
                reason = f"error: {esc(type(e).__name__)}: {esc(e)}"
                break

            if not isinstance(msgs, list):
                msgs = [msgs]

            found = False
            for m in msgs:
                if m is None or getattr(m, "empty", False):
                    continue
                found = True
                posts += 1
                try:
                    if await asyncio.to_thread(save_message, m):
                        saved += 1
                except Exception as e:
                    print(f"[IMPORT SAVE ERROR] {type(e).__name__}: {e}", flush=True)

            empty_streak = 0 if found else empty_streak + 1
            cur = upper + 1
            if not end_id and empty_streak >= 5:
                break

            now = time.time()
            if now - last_edit > 10:
                last_edit = now
                await safe_edit(
                    status_msg,
                    f"⏳ **Importing...** scanned up to message ID `{cur - 1}`\n"
                    f"📁 Files saved: `{saved}`\n\nSend /stop to cancel.",
                )
            await asyncio.sleep(1)

        title = {
            "done": "✅ **Import complete!**",
            "stopped": "🛑 **Import stopped.**",
        }.get(reason, f"⚠️ **Import failed** ({reason})")
        text = (
            f"{title}\n\n"
            f"📨 Posts scanned: `{posts}`\n"
            f"📁 Files saved: `{saved}`\n"
            f"🔢 Last ID checked: `{cur - 1}`\n"
            f"⏱ Time: `{human_duration(time.time() - started)}`"
        )
        if reason == "done" and not end_id:
            text += "\n\nIf your channel has long gaps of deleted posts, run it again with START_ID and END_ID."
        await safe_edit(status_msg, text)
        await status_msg.reply_text(text)
    except Exception as e:
        print(f"[IMPORT JOB ERROR] {type(e).__name__}: {e}", flush=True)
        await status_msg.reply_text(f"❌ Import job crashed: `{esc(e)}`")
    finally:
        RUNNING["import"] = False
        CANCEL["import"] = False


@bot.on_message(filters.private & admin_filter & filters.command("import"))
async def import_cmd(client, message):
    if RUNNING["import"]:
        await message.reply_text("⚠️ An import is already running. Send /stop to cancel it.")
        return

    args = message.command[1:]
    if not args:
        await message.reply_text(
            "Usage:\n"
            "`/import -1001234567890` — scan the whole channel\n"
            "`/import -1001234567890 1 5000` — only message IDs 1 to 5000"
        )
        return

    ok, is_admin, chat, err = await bot_status_in(client, parse_chat_ref(args[0]))
    if not ok:
        await message.reply_text(f"❌ Cannot access that channel: `{esc(err)}`\nMake this bot an admin there first.")
        return

    start_id = int(args[1]) if len(args) > 1 and args[1].isdigit() else 1
    end_id = int(args[2]) if len(args) > 2 and args[2].isdigit() else None

    status_msg = await message.reply_text(
        f"🚀 Importing old posts from **{clean_md(chat.title)}** (`{chat.id}`)...\n"
        "Send /stop to cancel."
    )
    spawn(run_import(client, status_msg, int(chat.id), max(1, start_id), end_id))


# ---------------- STARTUP ----------------
async def warmup_channels(client):
    for cid in list(CONNECTED):
        try:
            chat = await client.get_chat(cid)
            print(f"[CHANNEL OK] {cid} -> {chat.title}", flush=True)
        except Exception as e:
            print(f"[CHANNEL ERROR] {cid}: {type(e).__name__}: {e} (make the bot an admin there)", flush=True)


async def main():
    start_health_server()
    await bot.start()
    me = await get_me_cached(bot)
    print(f"Forward bot started as @{me.username}", flush=True)
    reload_connected()
    await warmup_channels(bot)
    await idle()
    await bot.stop()


if __name__ == "__main__":
    loop.run_until_complete(main())
