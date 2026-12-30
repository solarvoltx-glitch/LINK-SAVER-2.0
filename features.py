"""
Link-collector bot – all logic: database, link detection, admin panel, upload handler.
"""
import asyncio
import csv
import io
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone
from html import escape
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import aiohttp
import aiosqlite
from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart, Filter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

log = logging.getLogger("features")

ADMIN_IDS = {
    int(x) for x in os.getenv("ADMIN_ID", "").replace(" ", "").split(",") if x.strip().isdigit()
}
TZ_NAME = os.getenv("TIMEZONE", "UTC")
try:
    TZ = ZoneInfo(TZ_NAME)
except Exception:
    TZ, TZ_NAME = timezone.utc, "UTC"

DEFAULTS = {
    "uploads_on": "1",
    "reply_users": "1",
    "show_rejected": "1",
    "notify_admin": "0",
}
SETTING_LABELS = {
    "uploads_on": "📥 Accept uploads",
    "reply_users": "💬 Reply to users",
    "show_rejected": "🚫 Tell users about rejected links",
    "notify_admin": "🔔 Notify admins on new link",
}
TG_HOSTS = {"t.me", "telegram.me", "telegram.dog"}
MAX_URLS_PER_MESSAGE = 20
PAGE = 8

router = Router()

# ───────────────────────── Database ─────────────────────────

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
IS_PG = DATABASE_URL.startswith(("postgres://", "postgresql://", "postgresql+asyncpg://"))
SQLITE_PATH = "links.db"

if IS_PG:
    DATABASE_URL = DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    _u = urlsplit(DATABASE_URL)
    _q = [(k, v) for k, v in parse_qsl(_u.query) if k != "channel_binding"]
    DATABASE_URL = urlunsplit(_u._replace(query=urlencode(_q)))
else:
    _p = DATABASE_URL
    for _prefix in ("sqlite+aiosqlite:///", "sqlite:///"):
        if _p.startswith(_prefix):
            _p = _p[len(_prefix):]
            break
    SQLITE_PATH = _p or "links.db"

_pool = None

def _pg_sql(sql: str) -> str:
    out, n = [], 0
    for ch in sql:
        if ch == "?":
            n += 1
            out.append(f"${n}")
        else:
            out.append(ch)
    return "".join(out)

def _rowcount(status) -> int:
    try:
        return int(str(status).split()[-1])
    except (ValueError, IndexError):
        return 0

async def db_execute(sql: str, *args) -> int:
    if IS_PG:
        return _rowcount(await _pool.execute(_pg_sql(sql), *args))
    async with aiosqlite.connect(SQLITE_PATH) as db:
        cur = await db.execute(sql, args)
        await db.commit()
        return cur.rowcount

async def db_insert_id(sql: str, *args) -> int:
    if IS_PG:
        return int(await _pool.fetchval(_pg_sql(sql) + " RETURNING id", *args))
    async with aiosqlite.connect(SQLITE_PATH) as db:
        cur = await db.execute(sql, args)
        await db.commit()
        return cur.lastrowid

async def db_fetchall(sql: str, *args) -> list[dict]:
    if IS_PG:
        return [dict(r) for r in await _pool.fetch(_pg_sql(sql), *args)]
    async with aiosqlite.connect(SQLITE_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(sql, args)
        return [dict(r) for r in await cur.fetchall()]

async def db_fetchone(sql: str, *args) -> dict | None:
    rows = await db_fetchall(sql, *args)
    return rows[0] if rows else None

async def init_db():
    global _pool
    if IS_PG:
        import asyncpg
        _pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5,
            statement_cache_size=0,
            max_inactive_connection_lifetime=60,
        )
        pk, big, real = "BIGSERIAL PRIMARY KEY", "BIGINT", "DOUBLE PRECISION"
        log.info("Using PostgreSQL database")
    else:
        pk, big, real = "INTEGER PRIMARY KEY AUTOINCREMENT", "INTEGER", "REAL"
        await db_execute("PRAGMA journal_mode=WAL")
        log.info("Using SQLite database at %s", SQLITE_PATH)

    await db_execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS link_rules (
            id {pk}, kind TEXT NOT NULL, pattern TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1, created_at {real} NOT NULL
        )"""
    )
    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS links (
            id {pk}, url TEXT NOT NULL, norm TEXT NOT NULL UNIQUE,
            rule_id {big}, rule_label TEXT NOT NULL DEFAULT '',
            user_id {big} NOT NULL, username TEXT, full_name TEXT,
            created_at {real} NOT NULL
        )"""
    )
    await db_execute("CREATE INDEX IF NOT EXISTS idx_links_rule ON links(rule_id)")
    await db_execute("CREATE INDEX IF NOT EXISTS idx_links_time ON links(created_at)")
    await db_execute("CREATE INDEX IF NOT EXISTS idx_links_user ON links(user_id)")
    
    for col, typ in (("status", "TEXT"), ("media_name", "TEXT"), ("views", "TEXT"),
                     ("uploaded", "TEXT"), ("processed_at", real), ("checks", "INTEGER"),
                     ("checked_round", "INTEGER")):
        try:
            await db_execute(f"ALTER TABLE links ADD COLUMN {'IF NOT EXISTS ' if IS_PG else ''}{col} {typ}")
        except Exception:
            pass

    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS link_checks (
            id {pk}, link_id {big} NOT NULL, checked_at {real} NOT NULL,
            status TEXT NOT NULL, media_name TEXT, views TEXT, uploaded TEXT,
            attempts INTEGER, seconds {real}, note TEXT
        )"""
    )
    await db_execute("CREATE INDEX IF NOT EXISTS idx_checks_link ON link_checks(link_id, checked_at)")
    await db_execute("CREATE INDEX IF NOT EXISTS idx_checks_time ON link_checks(checked_at)")
    
    for table, column in (
        ("links", "uploader TEXT"),
        ("link_checks", "uploader TEXT"),
        ("link_checks", "checking_date DATE"),
        ("link_checks", "checking_time TIME"),
        ("link_checks", "device_serial TEXT"),
        ("link_checks", "checked_round INTEGER"),
    ):
        try:
            await db_execute(f"ALTER TABLE {table} ADD COLUMN {'IF NOT EXISTS ' if IS_PG else ''}{column}")
        except Exception:
            pass

    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS link_health (
            id {pk}, link_id {big} NOT NULL, checked_at {real} NOT NULL,
            ok INTEGER NOT NULL, note TEXT
        )"""
    )
    await db_execute("CREATE INDEX IF NOT EXISTS idx_health_time ON link_health(checked_at)")
    
    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS run_state (
            key TEXT PRIMARY KEY, value {big} NOT NULL
        )"""
    )

async def close_db():
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None

# ───────────────────────── Settings ─────────────────────────

async def get_setting(key: str) -> str:
    row = await db_fetchone("SELECT value FROM settings WHERE key=?", key)
    return row["value"] if row else DEFAULTS.get(key, "")

async def set_setting(key: str, value: str):
    await db_execute(
        "INSERT INTO settings (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, value,
    )

async def flag(key: str) -> bool:
    return (await get_setting(key)) == "1"

# ───────────────────────── Link detection ─────────────────────────

URL_RE = re.compile(
    r"(?i)(?:\b(?:https?|tg)://|\b(?:t.me|telegram.me|telegram.dog)/)[^\s<>\"']+"
)
_SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.-]*://", re.I)

def _clean(u: str) -> str:
    u = u.strip().rstrip('.,;:!?)]}>\'"»')
    if u and not _SCHEME_RE.match(u):
        u = "https://" + u
    return u

def extract_urls(message: Message) -> list[str]:
    found: list[str] = []
    for text, ents in ((message.text, message.entities), (message.caption, message.caption_entities)):
        if not text:
            continue
        for e in ents or []:
            if e.type == "text_link" and e.url:
                found.append(e.url)
            elif e.type == "url":
                found.append(e.extract_from(text))
        found += URL_RE.findall(text)
    fo = message.forward_origin
    if fo is not None and getattr(fo, "type", None) == "channel":
        uname_ = getattr(fo.chat, "username", None)
        if uname_:
            found.append(f"https://t.me/{uname_}/{fo.message_id}")
    out, seen = [], set()
    for raw in found:
        u = _clean(raw)
        try:
            n = normalize(u)
        except ValueError:
            continue
        if u and n not in seen:
            seen.add(n)
            out.append(u)
    return out[:MAX_URLS_PER_MESSAGE]

def normalize(url: str) -> str:
    sp = urlsplit(url)
    scheme = sp.scheme.lower()
    if scheme in ("http", "https"):
        host = (sp.hostname or "").lower()
        if host.startswith("www."):
            host = host[4:]
        netloc = host + (f":{sp.port}" if sp.port else "")
        return f"https://{netloc}{sp.path.rstrip('/')}" + (f"?{sp.query}" if sp.query else "")
    return urlunsplit((scheme, sp.netloc, sp.path, sp.query, "")).rstrip("/")

def _bare(u: str) -> str:
    u = re.sub(r"^[a-z][a-z0-9+.-]*://", "", u.strip().lower())
    return u[4:] if u.startswith("www.") else u

def rule_matches(rule: dict, url: str) -> bool:
    try:
        sp = urlsplit(url)
    except ValueError:
        return False
    host = (sp.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    kind = rule["kind"]
    if kind == "telegram":
        return sp.scheme.lower() == "tg" or host in TG_HOSTS
    if kind == "domain":
        d = rule["pattern"]
        return host == d or host.endswith("." + d)
    if kind == "prefix":
        p, u = _bare(rule["pattern"]), _bare(url)
        if not p or not u.startswith(p):
            return False
        if len(u) == len(p) or "/" in p:
            return True
        return u[len(p)] in "/?#"
    return False

def match_rule(rules: list[dict], url: str) -> dict | None:
    for r in rules:
        if r["enabled"] and rule_matches(r, url):
            return r
    return None

def parse_pattern(kind: str, raw: str) -> str | None:
    raw = (raw or "").strip()
    if not raw or re.search(r"\s", raw) or len(raw) > 200:
        return None
    try:
        if kind == "domain":
            host = urlsplit(raw if "://" in raw else "//" + raw).hostname
            if not host or "." not in host:
                return None
            host = host.lower()
            return host[4:] if host.startswith("www.") else host
        if kind == "prefix":
            if "://" not in raw:
                raw = "https://" + raw
            sp = urlsplit(raw)
            if sp.scheme.lower() == "tg":
                return raw
            if sp.scheme.lower() not in ("http", "https") or "." not in (sp.hostname or ""):
                return None
            return raw
    except ValueError:
        return None
    return None

# ───────────────────────── Rules (DB) ─────────────────────────

async def rule_all() -> list[dict]:
    return await db_fetchall("SELECT * FROM link_rules ORDER BY id")

async def rule_get(rid: int) -> dict | None:
    return await db_fetchone("SELECT * FROM link_rules WHERE id=?", rid)

async def rule_add(kind: str, pattern: str) -> int | None:
    if await db_fetchone("SELECT id FROM link_rules WHERE kind=? AND pattern=?", kind, pattern):
        return None
    return await db_insert_id(
        "INSERT INTO link_rules (kind, pattern, enabled, created_at) VALUES (?, ?, 1, ?)",
        kind, pattern, time.time(),
    )

def rule_label(r: dict) -> str:
    if r["kind"] == "telegram":
        return "Telegram links"
    return r["pattern"]

def rule_desc(r: dict) -> str:
    if r["kind"] == "telegram":
        return "Any Telegram link (t.me, telegram.me, telegram.dog, tg://)"
    if r["kind"] == "domain":
        return f"Domain {r['pattern']} (and its subdomains)"
    return f"Starts with {r['pattern']}"

async def accepted_text() -> str:
    rules = [r for r in await rule_all() if r["enabled"]]
    if not rules:
        return ""
    return "\n".join(f"• {escape(rule_desc(r))}" for r in rules)

# ───────────────────────── Helpers ─────────────────────────

def short(s: str, n: int) -> str:
    return s if len(s) <= n else s[: n - 1] + "…"

def fmt_ts(ts) -> str:
    return datetime.fromtimestamp(float(ts), TZ).strftime("%d %b %Y %H:%M")

def person(username, full_name, uid) -> str:
    name = escape(full_name or "—")
    at = f" (@{escape(username)})" if username else ""
    return f"{name}{at} · <code>{uid}</code>"

STATUS_ICON = {"done": "✅", "failed": "❌"}

def views_num(s) -> int | None:
    m = re.match(r"\s*(\d[\d.,]*)\s*([KMB]?)", str(s or ""), re.I)
    if not m:
        return None
    num, suffix = m.group(1), m.group(2).upper()
    try:
        if suffix:
            return int(float(num.replace(",", "")) * {"K": 1e3, "M": 1e6, "B": 1e9}[suffix])
        return int(re.sub(r"[.,]", "", num))
    except ValueError:
        return None

def ago(ts) -> str:
    sec = max(0, int(time.time() - float(ts)))
    if sec < 90:
        return "just now"
    if sec < 5400:
        return f"{sec // 60} min ago"
    if sec < 172800:
        return f"{sec // 3600} h ago"
    return f"{sec // 86400} days ago"

def pct(ok, total) -> str:
    return f"{round(100 * ok / total)}%" if total else "—"

def result_text(r: dict) -> str:
    st, n = r.get("status"), r.get("checks") or 0
    when = f"\n🕒 Last check: {fmt_ts(r['processed_at'])} ({ago(r['processed_at'])})" if r.get("processed_at") else ""
    count = f"\n🔁 Checks so far:  <b>{n}</b>" if n else ""
    if st == "done":
        return (f"\n✅  <b>Working</b> – the last check succeeded\n📄 Name: {escape(r.get('media_name') or '—')}\n"
                f"👁 Views: {escape(r.get('views') or '—')}\n📅 Uploaded: {escape(r.get('uploaded') or '—')}{when}{count}")
    if st == "failed":
        known = ""
        if r.get("media_name") or r.get("views"):
            known = f"\nLast known: {escape(r.get('media_name') or '—')} · {escape(r.get('views') or '—')} views"
        return f"\n❌  <b>Failing</b> – the last check failed{when}{count}{known}"
    return "\n⏳  <b>Never checked yet</b>"

def time_windows():
    now = datetime.now(TZ)
    t0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    end = now.timestamp() + 1
    return [
        ("Today", t0.timestamp(), end),
        ("Yesterday", (t0 - timedelta(days=1)).timestamp(), t0.timestamp()),
        ("Last 7 days", (t0 - timedelta(days=6)).timestamp(), end),
        ("All time", 0.0, 4e9),
    ]

# ───────────────────────── User upload handler ─────────────────────────

async def save_link(url: str, rule: dict, user) -> bool:
    n = await db_execute(
        "INSERT INTO links (url, norm, rule_id, rule_label, user_id, username, full_name, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(norm) DO NOTHING",
        url, normalize(url), rule["id"], rule_label(rule),
        user.id, user.username, user.full_name, time.time(),
    )
    return n == 1

async def process_upload(message: Message, bot: Bot):
    user = message.from_user
    is_admin = user.id in ADMIN_IDS
    reply = await flag("reply_users")
    urls = extract_urls(message)
    if not urls:
        if reply:
            acc = await accepted_text()
            await message.answer(
                "🔎 I couldn't find a link in your message.\n\n"
                + (f"Send me a link from:\n{acc}" if acc else "No link types are accepted yet.")
            )
        return
    if not is_admin and not await flag("uploads_on"):
        if reply:
            await message.answer("⏸ Uploads are paused right now. Please try again later.")
        return
    rules = await rule_all()
    if not any(r["enabled"] for r in rules):
        if reply:
            await message.answer("⚙️ The admin hasn't chosen which links to accept yet.")
        return
    saved, dupes, rejected = [], [], []
    for u in urls:
        rule = match_rule(rules, u)
        if rule is None:
            rejected.append(u)
        elif await save_link(u, rule, user):
            saved.append((u, rule))
        else:
            dupes.append(u)
    log.info("Upload user=%s saved=%d dup=%d rejected=%d", user.id, len(saved), len(dupes), len(rejected))
    if saved and await flag("notify_admin"):
        for aid in ADMIN_IDS:
            if aid == user.id:
                continue
            try:
                lines = "\n".join(f"<code>{escape(short(u, 150))}</code> · {escape(rule_label(r))}" for u, r in saved[:5])
                await bot.send_message(aid, f"🆕 <b>{len(saved)} new link(s)</b> from {person(user.username, user.full_name, user.id)}\n{lines}")
            except Exception:
                log.debug("Could not notify admin %s", aid)
    if not reply:
        return
    parts = []
    if saved:
        parts.append(f"✅ <b>Saved {len(saved)}</b>")
    if dupes:
        parts.append(f"♻️ Already saved: {len(dupes)}")
    if rejected and await flag("show_rejected"):
        acc = await accepted_text()
        parts.append(f"🚫 <b>Not accepted: {len(rejected)}</b>\n"
                     + "\n".join(f"<code>{escape(short(u, 80))}</code>" for u in rejected[:3])
                     + (f"\n\nAccepted links:\n{acc}" if acc else ""))
    elif rejected:
        parts.append(f"🚫 Not accepted: {len(rejected)}")
    await message.answer("\n".join(parts))

# ───────────────────────── Admin UI helpers ─────────────────────────

class IsAdmin(Filter):
    async def __call__(self, event: Message | CallbackQuery) -> bool:
        return bool(event.from_user and event.from_user.id in ADMIN_IDS)

class Form(StatesGroup):
    rule_value = State()
    test_link = State()

def btn(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data)

def kb_of(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])

HOME_BTN = btn("⬅️ Back", "home")
STATS_BACK = btn("⬅️ Back", "m:stats")
MORE_BACK = btn("⬅️ Back", "m:more")

async def edit(cb: CallbackQuery, text: str, kb: InlineKeyboardMarkup):
    try:
        await cb.message.edit_text(text, reply_markup=kb)
    except TelegramBadRequest as e:
        if "not modified" not in str(e).lower():
            raise

# ───────────────────────── Home panel ─────────────────────────

async def panel() -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    today = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE created_at >=?", time_windows()[0][1]))["c"]
    rules = await rule_all()
    on = sum(1 for r in rules if r["enabled"])
    uploads = "🟢 open" if await flag("uploads_on") else "⏸ paused"
    done = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status=?", "done"))["c"]
    failed = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status=?", "failed"))["c"]
    last = (await db_fetchone("SELECT MAX(checked_at) t FROM link_checks"))["t"]
    last_line = f" <b>{fmt_ts(last)}</b> ({ago(last)})" if last else "never"
    text = (
        "<b>🔗 Link Collector – admin panel</b>\n\n"
        f"📚 Saved links:  <b>{total}</b> (today  <b>{today}</b>)\n"
        f"🔍 Links now: ✅  <b>{done}</b> working · ❌  <b>{failed}</b> failing · ⏳  <b>{total - done - failed}</b> never checked\n"
        f"🕒 Last check: {last_line}\n"
        f"🧩 Rules:  <b>{on}</b> active / {len(rules)} total\n"
        f"📥 Uploads: {uploads}\n\n"
        + ("<b>Accepted links</b>\n" + (await accepted_text()) if on else "⚠️ No active rule yet – add one in  <b>Link rules</b>.")
    )
    kb = kb_of(
        [btn("👁 Views", f"a:devices:{datetime.now(TZ).date()}:h"),
         btn("⛏ Miners", f"w:day:{datetime.now(TZ).date()}:0")],
        [btn("📊 Stats & analysis", "m:stats")],
        [btn("🗂 More", "m:more")],
        [btn("🔄 Refresh", "home")],
    )
    return text, kb

async def show_panel(target: Message | CallbackQuery):
    text, kb = await panel()
    if isinstance(target, CallbackQuery):
        await edit(target, text, kb)
    else:
        await target.answer(text, reply_markup=kb)

@router.message(CommandStart(), IsAdmin(), F.chat.type == "private")
@router.message(Command("panel"), IsAdmin(), F.chat.type == "private")
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await show_panel(message)

@router.message(Command("cancel"), IsAdmin())
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("❎ Cancelled.")
    await show_panel(message)

@router.message(CommandStart(), F.chat.type == "private")
async def cmd_start_user(message: Message):
    acc = await accepted_text()
    await message.answer(
        "👋 Hi! Send me a link and I'll save it for you.\n\n"
        + (f"<b>Accepted links:</b>\n{acc}" if acc else "Nothing is accepted yet – please check back later.")
    )

@router.callback_query(F.data == "home", IsAdmin())
async def cb_home(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show_panel(cb)
    await cb.answer()

@router.callback_query(F.data == "noop")
async def cb_noop(cb: CallbackQuery):
    await cb.answer()

# ───────────────────────── Sub menus ─────────────────────────

@router.callback_query(F.data == "m:stats", IsAdmin())
async def cb_m_stats(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await edit(cb, "<b>📊 Stats & analysis</b>", kb_of(
        [btn("📊 Stats", "s:menu"), btn("📈 Detailed analysis", "a:menu")],
        [HOME_BTN],
    ))
    await cb.answer()

@router.callback_query(F.data == "m:more", IsAdmin())
async def cb_m_more(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await edit(cb, "<b>🗂 More</b>", kb_of(
        [btn("🧩 Link rules", "r:menu"), btn("📚 Saved links", "l:menu")],
        [btn("🔍 Check status", "c:menu"), btn("🩺 Link health", "h:day:today")],
        [btn("⚙️ Settings", "cfg:menu")],
        [HOME_BTN],
    ))
    await cb.answer()

# ───────────────────────── Link rules ─────────────────────────

async def rules_view() -> tuple[str, InlineKeyboardMarkup]:
    rules = await rule_all()
    counts = {r["rule_id"]: r["c"] for r in await db_fetchall("SELECT rule_id, COUNT(*) c FROM links GROUP BY rule_id")}
    text = (
        "<b>🧩 Link rules</b>\n\n"
        "Users can only upload links that match an  <b>enabled</b> rule.\n"
        "🟢 enabled · ⚪ disabled"
        + (" " if rules else "\n\n<i>No rules yet.</i>")
    )
    rows = [[btn(f"{'🟢' if r['enabled'] else '⚪'} {short(rule_label(r), 30)} · {counts.get(r['id'], 0)}", f"r:open:{r['id']}")]
            for r in rules]
    rows.append([btn("➕ Add rule", "r:add"), btn("🧪 Test a link", "r:test")])
    rows.append([MORE_BACK])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data == "r:menu", IsAdmin())
async def cb_r_menu(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    text, kb = await rules_view()
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data == "r:add", IsAdmin())
async def cb_r_add(cb: CallbackQuery):
    await edit(
        cb,
        "<b>➕ New rule – what kind of link?</b>\n\n"
        "🌐  <b>Starts with</b> – the link must begin with text you choose, e.g.  <code>https://flezen.com/</code>\n"
        "🏷  <b>Domain</b> – any link on a site, e.g.  <code>flezen.com</code> (subdomains too)\n"
        "✈️  <b>Any Telegram link</b> – t.me, telegram.me, tg://",
        kb_of(
            [btn("🌐 Starts with…", "r:k:prefix")],
            [btn("🏷 Domain…", "r:k:domain")],
            [btn("✈️ Any Telegram link", "r:k:telegram")],
            [btn("⬅️ Back", "r:menu")],
        ),
    )
    await cb.answer()

@router.callback_query(F.data.startswith("r:k:"), IsAdmin())
async def cb_r_kind(cb: CallbackQuery, state: FSMContext):
    kind = cb.data.split(":")[2]
    if kind == "telegram":
        rid = await rule_add("telegram", "telegram")
        text, kb = await rules_view()
        await edit(cb, ("✅ Rule added.\n\n" if rid else "ℹ️ That rule already exists.\n\n") + text, kb)
        return await cb.answer()
    if kind not in ("prefix", "domain"):
        return await cb.answer()
    await state.set_state(Form.rule_value)
    await state.update_data(kind=kind)
    ask = ("Send the text links must  <b>start with</b>.\nExample:  <code>https://flezen.com/</code>"
           if kind == "prefix" else
           "Send the  <b>domain</b>.\nExample:  <code>flezen.com</code>")
    await edit(cb, f"{ask}\n\n/cancel to abort.", kb_of([btn("⬅️ Back", "r:menu")]))
    await cb.answer()

@router.message(Form.rule_value, IsAdmin())
async def msg_rule_value(message: Message, state: FSMContext):
    data = await state.get_data()
    kind = data.get("kind", "prefix")
    pattern = parse_pattern(kind, message.text or "")
    if not pattern:
        await message.answer("⚠️ That doesn't look valid (no spaces, must be a real site). Try again or /cancel.")
        return
    rid = await rule_add(kind, pattern)
    await state.clear()
    text, kb = await rules_view()
    await message.answer(("✅ Rule added.\n\n" if rid else "ℹ️ That rule already exists.\n\n") + text, reply_markup=kb)

@router.callback_query(F.data == "r:test", IsAdmin())
async def cb_r_test(cb: CallbackQuery, state: FSMContext):
    await state.set_state(Form.test_link)
    await edit(cb, "🧪 Send a link and I'll tell you whether the current rules would accept it.\n\n/cancel to abort.",
               kb_of([btn("⬅️ Back", "r:menu")]))
    await cb.answer()

@router.message(Form.test_link, IsAdmin())
async def msg_test_link(message: Message, state: FSMContext):
    urls = extract_urls(message)
    if not urls:
        await message.answer("🔎 No link found. Send a link or /cancel.")
        return
    await state.clear()
    rule = match_rule(await rule_all(), urls[0])
    res = (f"✅  <b>Accepted</b> – matches: {escape(rule_desc(rule))}" if rule else "🚫  <b>Rejected</b> – no enabled rule matches.")
    text, kb = await rules_view()
    await message.answer(f"<code>{escape(short(urls[0], 200))}</code>\n{res}\n\n{text}", reply_markup=kb)

@router.callback_query(F.data.startswith("r:open:"), IsAdmin())
async def cb_r_open(cb: CallbackQuery):
    await show_rule(cb, int(cb.data.split(":")[2]))

async def show_rule(cb: CallbackQuery, rid: int):
    r = await rule_get(rid)
    if not r:
        return await cb.answer("Rule not found.", show_alert=True)
    n = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE rule_id=?", rid))["c"]
    await edit(
        cb,
        f"<b>🧩 Rule #{rid}</b>\n\n{escape(rule_desc(r))}\n\n"
        f"Status: {'🟢 enabled' if r['enabled'] else '⚪ disabled'}\n"
        f"Links saved with this rule:  <b>{n}</b>",
        kb_of(
            [btn("⏸ Disable" if r["enabled"] else "▶️ Enable", f"r:tog:{rid}")],
            [btn("🗑 Delete rule", f"r:del:{rid}")],
            [btn("⬅️ Back", "r:menu")],
        ),
    )
    await cb.answer()

@router.callback_query(F.data.startswith("r:tog:"), IsAdmin())
async def cb_r_tog(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    r = await rule_get(rid)
    if r:
        await db_execute("UPDATE link_rules SET enabled=? WHERE id=?", 0 if r["enabled"] else 1, rid)
        await show_rule(cb, rid)
    else:
        await cb.answer("Rule not found.", show_alert=True)

@router.callback_query(F.data.startswith("r:del:"), IsAdmin())
async def cb_r_del(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    await edit(
        cb,
        "🗑  <b>Delete this rule?</b>\nLinks already saved are  <b>kept</b>; users just can't upload new links of this type.",
        kb_of([btn("✅ Yes, delete", f"r:delyes:{rid}"), btn("❌ No", f"r:open:{rid}")]),
    )
    await cb.answer()

@router.callback_query(F.data.startswith("r:delyes:"), IsAdmin())
async def cb_r_delyes(cb: CallbackQuery):
    await db_execute("DELETE FROM link_rules WHERE id=?", int(cb.data.split(":")[2]))
    text, kb = await rules_view()
    await edit(cb, "🗑 Rule deleted.\n\n" + text, kb)
    await cb.answer()

# ───────────────────────── Saved links ─────────────────────────

async def links_menu_view() -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    by = await db_fetchall(
        "SELECT rule_id, MAX(rule_label) label, COUNT(*) c FROM links GROUP BY rule_id ORDER BY c DESC"
    )
    rows = [[btn(f"📚 All links · {total}", "l:list:0:0")]]
    for b in by[:20]:
        if b["rule_id"] is not None:
            rows.append([btn(f"{short(b['label'], 32)} · {b['c']}", f"l:list:{b['rule_id']}:0")])
    rows.append([btn("📤 Export all (CSV)", "l:export:0")])
    rows.append([MORE_BACK])
    return "<b>📚 Saved links</b>\nPick a group to browse.", InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data == "l:menu", IsAdmin())
async def cb_l_menu(cb: CallbackQuery):
    text, kb = await links_menu_view()
    await edit(cb, text, kb)
    await cb.answer()

async def list_view(rid: int, page: int) -> tuple[str, InlineKeyboardMarkup]:
    where, args = ("WHERE rule_id=?", [rid]) if rid else ("", [])
    total = (await db_fetchone(f"SELECT COUNT(*) c FROM links {where}", *args))["c"]
    pages = max(1, (total + PAGE - 1) // PAGE)
    page = min(max(page, 0), pages - 1)
    rows_ = await db_fetchall(
        f"SELECT id, url, status FROM links {where} ORDER BY id DESC LIMIT ? OFFSET ?", *args, PAGE, page * PAGE
    )
    rows = [[btn(f"{STATUS_ICON.get(r['status'], '⏳')} #{r['id']} {short(_bare(r['url']), 34)}",
                 f"l:open:{r['id']}:{rid}:{page}")] for r in rows_]
    nav = []
    if page > 0:
        nav.append(btn("◀️", f"l:list:{rid}:{page - 1}"))
    nav.append(btn(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(btn("▶️", f"l:list:{rid}:{page + 1}"))
    rows.append(nav)
    rows.append([btn("📤 Export CSV", f"l:export:{rid}"), btn("⬅️ Back", "l:menu")])
    title = "All links" if not rid else "Links of this rule"
    return f"<b>📚 {title}</b> · {total} total" + (" " if total else "\n\n<i>Nothing saved yet.</i>"), InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data.startswith("l:list:"), IsAdmin())
async def cb_l_list(cb: CallbackQuery):
    _, _, rid, page = cb.data.split(":")
    text, kb = await list_view(int(rid), int(page))
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data.startswith("l:open:"), IsAdmin())
async def cb_l_open(cb: CallbackQuery):
    _, _, lid, rid, page = cb.data.split(":")
    r = await db_fetchone("SELECT * FROM links WHERE id=?", int(lid))
    if not r:
        return await cb.answer("Link not found.", show_alert=True)
    await edit(
        cb,
        f"<b>🔗 Link #{r['id']}</b>\n<code>{escape(r['url'])}</code>\n\n"
        f"🧩 Rule: {escape(r['rule_label'] or '—')}\n"
        f"👤 From: {person(r['username'], r['full_name'], r['user_id'])}\n"
        f"🕒 Saved: {fmt_ts(r['created_at'])}\n" + result_text(r) + await history_text(int(lid)),
        kb_of([btn("🗑 Delete", f"l:del:{lid}:{rid}:{page}")], [btn("⬅️ Back to list", f"l:list:{rid}:{page}")]),
    )
    await cb.answer()

@router.callback_query(F.data.startswith("l:del:"), IsAdmin())
async def cb_l_del(cb: CallbackQuery):
    _, _, lid, rid, page = cb.data.split(":")
    await db_execute("DELETE FROM link_checks WHERE link_id=?", int(lid))
    await db_execute("DELETE FROM link_health WHERE link_id=?", int(lid))
    await db_execute("DELETE FROM links WHERE id=?", int(lid))
    text, kb = await list_view(int(rid), int(page))
    await edit(cb, "🗑 Link deleted.\n\n" + text, kb)
    await cb.answer()

@router.callback_query(F.data.startswith("l:export:"), IsAdmin())
async def cb_l_export(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    where, args = ("WHERE rule_id=?", [rid]) if rid else ("", [])
    rows = await db_fetchall(f"SELECT * FROM links {where} ORDER BY id", *args)
    if not rows:
        return await cb.answer("Nothing to export.", show_alert=True)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["id", "url", "rule", "user_id", "username", "full_name", "saved_at",
                "status", "name", "views", "uploaded"])
    for r in rows:
        w.writerow([r["id"], r["url"], r["rule_label"], r["user_id"], r["username"] or "", r["full_name"] or "",
                    fmt_ts(r["created_at"]), r.get("status") or "", r.get("media_name") or "",
                    r.get("views") or "", r.get("uploaded") or ""])
    data = buf.getvalue().encode("utf-8-sig")
    await cb.message.answer_document(BufferedInputFile(data, filename="links.csv"), caption=f"📤 {len(rows)} links")
    await cb.answer()

# ───────────────────────── Stats ─────────────────────────

@router.callback_query(F.data == "s:menu", IsAdmin())
async def cb_stats(cb: CallbackQuery):
    lines = ["<b>📊 Stats</b>", f"<i>Timezone: {escape(TZ_NAME)}</i>", ""]
    for name, t0, t1 in time_windows():
        c = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE created_at >=? AND created_at <?", t0, t1))["c"]
        lines.append(f"• {name}:  <b>{c}</b>")
    uniq = (await db_fetchone("SELECT COUNT(DISTINCT user_id) c FROM links"))["c"]
    lines += ["", f"👥 Unique uploaders:  <b>{uniq}</b>"]
    top = await db_fetchall(
        "SELECT user_id, MAX(full_name) n, MAX(username) u, COUNT(*) c FROM links GROUP BY user_id ORDER BY c DESC LIMIT 5"
    )
    if top:
        lines += ["", "<b>🏆 Top uploaders</b>"]
        lines += [f"{i}. {person(t['u'], t['n'], t['user_id'])} —  <b>{t['c']}</b>" for i, t in enumerate(top, 1)]
    await edit(cb, "\n".join(lines), kb_of([btn("🔄 Refresh", "s:menu")], [STATS_BACK]))
    await cb.answer()

# ───────────────────────── Check status (history of the click.py automation) ─────────────────────────

RECENT = 10

async def history_text(lid: int) -> str:
    rows = await db_fetchall("SELECT * FROM link_checks WHERE link_id=? ORDER BY checked_at DESC, id DESC LIMIT 6", lid)
    if not rows:
        return ""
    s = await db_fetchone(
        "SELECT COUNT(*) c, SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) ok FROM link_checks WHERE link_id=?", lid)
    total, ok = s["c"] or 0, s["ok"] or 0
    out = [f"\n\n<b>🔍 Check history</b> · {total} checks (✅ {ok} · ❌ {total - ok})"]
    for i, r in enumerate(rows[:5]):
        if r["status"] == "done":
            older = next((x for x in rows[i + 1:] if x["status"] == "done"), None)
            a, b = views_num(r["views"]), (views_num(older["views"]) if older else None)
            delta = f" ({a - b:+,})" if a is not None and b is not None and a != b else ""
            out.append(f"✅ {fmt_ts(r['checked_at'])} · 👁 {escape(r['views'] or '—')}{delta}")
        else:
            out.append(f"❌ {fmt_ts(r['checked_at'])} · {escape(short(r['note'] or 'failed', 60))}")
    return "\n".join(out)

async def checks_view() -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    ok = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status='done'"))["c"]
    bad = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status='failed'"))["c"]
    last = (await db_fetchone("SELECT MAX(checked_at) t FROM link_checks"))["t"]
    lines = ["<b>🔍 Check status</b>", f"<i>Timezone: {escape(TZ_NAME)}</i>", ""]
    lines.append(f"🕒 Last check:  <b>{fmt_ts(last)}</b> ({ago(last)})" if last else "🕒 No check has run yet.")
    lines += ["", "<b>Links right now</b> (result of their latest check)",
              f"✅ Working:  <b>{ok}</b>", f"❌ Failing:  <b>{bad}</b>", f"⏳ Never checked:  <b>{total - ok - bad}</b>",
              "", "<b>Checks done</b>"]
    for name, t0, t1 in time_windows():
        r = await db_fetchone(
            "SELECT COUNT(*) c, SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) ok, "
            "COUNT(DISTINCT link_id) n, AVG(seconds) s FROM link_checks WHERE checked_at >=? AND checked_at <?", t0, t1)
        c, okc = r["c"] or 0, r["ok"] or 0
        took = f" · ⏱ {int(r['s'])}s each" if r["s"] else ""
        lines.append(f"• {name}:  <b>{c}</b> on {r['n']} links · ✅ {okc} · ❌ {c - okc} · {pct(okc, c)}{took}")
    kb = kb_of(
        [btn("📅 Daily history", "c:days"), btn("🕒 Recent checks", "c:recent:0")],
        [btn("❌ Failing links", "c:fail:0")],
        [btn("🔄 Refresh", "c:menu")],
        [MORE_BACK],
    )
    return "\n".join(lines), kb

async def days_view() -> tuple[str, InlineKeyboardMarkup]:
    midnight = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    since = (midnight - timedelta(days=13)).timestamp()
    rows = await db_fetchall(
        "SELECT checked_at, status, link_id FROM link_checks WHERE checked_at >=? ORDER BY checked_at DESC LIMIT 50000", since)
    days: dict = {}
    for r in rows:
        t = datetime.fromtimestamp(float(r["checked_at"]), TZ)
        d = days.setdefault(t.date(), {"n": 0, "ok": 0, "links": set(), "first": t, "last": t})
        d["n"] += 1
        d["ok"] += r["status"] == "done"
        d["links"].add(r["link_id"])
        d["first"], d["last"] = min(d["first"], t), max(d["last"], t)
    lines = ["<b>📅 Daily history</b> · last 14 days", ""]
    if not days:
        lines.append("<i>No checks yet.</i>")
    for day in sorted(days, reverse=True):
        d = days[day]
        lines.append(f"<b>{day.strftime('%d %b')}</b> — {d['n']} check{'' if d['n'] == 1 else 's'} on "
                     f"{len(d['links'])} link{'' if len(d['links']) == 1 else 's'} · "
                     f"✅ {d['ok']} · ❌ {d['n'] - d['ok']} · {pct(d['ok'], d['n'])}")
        lines.append(f"   🕒 {d['first'].strftime('%H:%M')} → {d['last'].strftime('%H:%M')}")
    return "\n".join(lines), kb_of([btn("⬅️ Back", "c:menu")])

async def recent_view(page: int) -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM link_checks"))["c"]
    pages = max(1, (total + RECENT - 1) // RECENT)
    page = min(max(page, 0), pages - 1)
    rows = await db_fetchall(
        "SELECT c.link_id, c.checked_at, c.status, c.views, c.uploaded, c.attempts, c.seconds, c.note, l.url "
        "FROM link_checks c LEFT JOIN links l ON l.id = c.link_id "
        "ORDER BY c.checked_at DESC, c.id DESC LIMIT ? OFFSET ?", RECENT, page * RECENT)
    lines = [f"<b>🕒 Recent checks</b> · {total} total", ""]
    if not rows:
        lines.append("<i>No checks yet.</i>")
    for r in rows:
        head = (f"{'✅' if r['status'] == 'done' else '❌'} {fmt_ts(r['checked_at'])} · #{r['link_id']} "
                f"<code>{escape(short(_bare(r['url'] or ''), 32))}</code>")
        tries = f" · {r['attempts']} {'try' if r['attempts'] == 1 else 'tries'}" if r["attempts"] else ""
        took = f" · {int(r['seconds'])}s" if r["seconds"] else ""
        if r["status"] == "done":
            lines.append(f"{head}\n    👁 {escape(r['views'] or '—')} · 📅 {escape(r['uploaded'] or '—')}{tries}{took}")
        else:
            lines.append(f"{head}\n    ⚠️ {escape(short(r['note'] or 'failed', 60))}{tries}{took}")
    nav = []
    if page > 0:
        nav.append(btn("◀️", f"c:recent:{page - 1}"))
    nav.append(btn(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(btn("▶️", f"c:recent:{page + 1}"))
    return "\n".join(lines), kb_of(nav, [btn("⬅️ Back", "c:menu")])

async def fail_view(page: int) -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status='failed'"))["c"]
    pages = max(1, (total + PAGE - 1) // PAGE)
    page = min(max(page, 0), pages - 1)
    rows_ = await db_fetchall(
        "SELECT id, url FROM links WHERE status='failed' ORDER BY processed_at DESC, id DESC LIMIT ? OFFSET ?",
        PAGE, page * PAGE)
    rows = [[btn(f"❌ #{r['id']} {short(_bare(r['url']), 36)}", f"l:open:{r['id']}:0:0")] for r in rows_]
    nav = []
    if page > 0:
        nav.append(btn("◀️", f"c:fail:{page - 1}"))
    nav.append(btn(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(btn("▶️", f"c:fail:{page + 1}"))
    rows += [nav, [btn("⬅️ Back", "c:menu")]]
    text = (f"<b>❌ Failing links</b> · {total}\nThe latest check of these links failed. Tap one to see its history."
            + (" " if total else "\n\n<i>None – every checked link works. 🎉</i>"))
    return text, InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data == "c:menu", IsAdmin())
async def cb_c_menu(cb: CallbackQuery):
    text, kb = await checks_view()
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data == "c:days", IsAdmin())
async def cb_c_days(cb: CallbackQuery):
    text, kb = await days_view()
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data.startswith("c:recent:"), IsAdmin())
async def cb_c_recent(cb: CallbackQuery):
    text, kb = await recent_view(int(cb.data.split(":")[2]))
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data.startswith("c:fail:"), IsAdmin())
async def cb_c_fail(cb: CallbackQuery):
    text, kb = await fail_view(int(cb.data.split(":")[2]))
    await edit(cb, text, kb)
    await cb.answer()

# ───────────────────────── Link health (plain page requests, nothing is clicked) ─────────────────────────

DEAD_MARKERS = ("file not found", "file has been deleted", "file was deleted", "link expired")
HEALTH_PARALLEL = 3
_health_lock = asyncio.Lock()

async def probe(session: aiohttp.ClientSession, url: str) -> tuple[bool, str]:
    try:
        async with session.get(url) as resp:
            if resp.status >= 400:
                return False, f"HTTP {resp.status}"
            body = bytearray()
            async for chunk in resp.content.iter_chunked(65536):
                body += chunk
                if len(body) >= 500_000:
                    break
            text = body.decode("utf-8", "ignore").lower()
            marker = next((m for m in DEAD_MARKERS if m in text), None)
            return (False, f"page says '{marker}'") if marker else (True, "")
    except asyncio.TimeoutError:
        return False, "timed out"
    except (aiohttp.ClientError, ValueError) as e:
        return False, type(e).__name__

async def run_health_check() -> tuple[int, int]:
    links = [r for r in await db_fetchall("SELECT id, url FROM links ORDER BY id")
             if r["url"].lower().startswith(("http://", "https://"))]
    gate = asyncio.Semaphore(HEALTH_PARALLEL)
    results = []
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
        async def one(link):
            async with gate:
                ok, note = await probe(session, link["url"])
                await db_execute(
                    "INSERT INTO link_health (link_id, checked_at, ok, note) VALUES (?, ?, ?, ?)",
                    link["id"], time.time(), int(ok), note)
                results.append(ok)
        await asyncio.gather(*(one(x) for x in links))
    return sum(results), len(results) - sum(results)

async def health_view(day_text: str) -> tuple[str, InlineKeyboardMarkup]:
    today = datetime.now(TZ).date()
    try:
        day = datetime.strptime(day_text, "%Y-%m-%d").date()
    except ValueError:
        day = today
    start = datetime(day.year, day.month, day.day, tzinfo=TZ)
    rows = await db_fetchall(
        "SELECT h.link_id, h.ok, l.user_id, l.username, l.full_name "
        "FROM link_health h JOIN links l ON l.id = h.link_id "
        "WHERE h.checked_at >=? AND h.checked_at <? ORDER BY h.checked_at, h.id",
        start.timestamp(), (start + timedelta(days=1)).timestamp())
    latest = {r["link_id"]: r for r in rows}
    people: dict = {}
    for r in latest.values():
        p = people.setdefault(r["user_id"], {"r": r, "n": 0, "ok": 0})
        p["n"] += 1
        p["ok"] += r["ok"]
    ok = sum(p["ok"] for p in people.values())
    lines = [f"<b>🩺 Link health · {day.strftime('%d %b %Y')}</b>", " ",
             f"Links checked:  <b>{len(latest)}</b>   ✅ {ok} working · ❌ {len(latest) - ok} broken"]
    if people:
        lines += ["", "<b>By uploader</b>"]
        ranked = sorted(people.values(), key=lambda p: -p["n"])
        for p in ranked[:20]:
            r = p["r"]
            lines.append(f"• {person(r['username'], r['full_name'], r['user_id'])}\n"
                         f"    {p['n']} checked · ✅ {p['ok']} · ❌ {p['n'] - p['ok']}")
        if len(ranked) > 20:
            lines.append(f"…and {len(ranked) - 20} more uploaders")
    else:
        lines += ["", "<i>No checks on this date.</i>"]
    nav = [btn("◀️", f"h:day:{day - timedelta(days=1)}"), btn("Today", "h:day:today")]
    if day < today:
        nav.append(btn("▶️", f"h:day:{day + timedelta(days=1)}"))
    return "\n".join(lines), kb_of(nav, [btn("▶️ Check all links now", "h:run")], [MORE_BACK])

@router.callback_query(F.data.startswith("h:day:"), IsAdmin())
async def cb_h_day(cb: CallbackQuery):
    text, kb = await health_view(cb.data.split(":", 2)[2])
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data == "h:run", IsAdmin())
async def cb_h_run(cb: CallbackQuery):
    if _health_lock.locked():
        return await cb.answer("A check is already running.", show_alert=True)
    async with _health_lock:
        await cb.answer("Checking… I'll send a message when it is done.")
        ok, bad = await run_health_check()
        text, kb = await health_view("today")
        await cb.message.answer(f"✅ Check finished: {ok} working, {bad} broken.\n\n{text}", reply_markup=kb)

# ───────────────────────── Detailed analysis (views + success rates per uploader/device) ─────────────────────────

A_PAGE = 15

async def views_before(iso: str) -> dict:
    """Each link's view count at its last successful check before the date `iso`."""
    rows = await db_fetchall(
        "SELECT link_id, views FROM link_checks "
        "WHERE status='done' AND CAST(checking_date AS TEXT) < ? "
        "ORDER BY checked_at, id",
        iso
    )
    base: dict = {}
    for r in rows:
        v = views_num(r["views"])
        if v is not None:
            base[r["link_id"]] = v
    return base


async def uploader_views(day) -> list[dict]:
    """Views and success/failure stats of each uploader for `day`.
    Deduplicates multi-device checks by taking the latest successful check per link per day."""
    iso = day.isoformat()
    
    # Every check of the day, oldest first, so later rows overwrite earlier ones
    rows = await db_fetchall(
        "SELECT c.link_id, c.status, c.views, "
        "CAST(c.checking_time AS TEXT) AS t, "
        "COALESCE(NULLIF(c.uploader, ''), NULLIF(l.uploader, '')) AS uploader "
        "FROM link_checks c JOIN links l ON l.id = c.link_id "
        "WHERE c.status IN ('done', 'failed') AND CAST(c.checking_date AS TEXT) = ? "
        "ORDER BY c.checked_at, c.id",
        iso
    )
    
    base = await views_before(iso)
    
    outcome: dict = {}   # link -> its latest check of the day (success or failed)
    latest: dict = {}    # link -> its latest successful check that has a view count
    for r in rows:
        lid = r["link_id"]
        name = r["uploader"] or "Unknown"
        outcome[lid] = (name, r["status"])
        v = views_num(r["views"]) if r["status"] == "done" else None
        if v is not None:
            latest[lid] = (v, (r["t"] or "")[:5])
    
    people: dict = {}
    for lid, (name, status) in outcome.items():
        p = people.setdefault(name, {"name": name, "links": 0, "views": 0, "gain": 0, "time": "",
                                     "success": 0, "failed": 0})
        p["success" if status == "done" else "failed"] += 1
        if lid in latest:
            v, at = latest[lid]
            p["time"] = max(p["time"], at)
            p["links"] += 1
            p["views"] += v
            p["gain"] += v - base.get(lid, v)
    
    return sorted(people.values(), key=lambda p: (p["name"] == "Unknown", p["name"].casefold()))


async def device_stats(day) -> list[dict]:
    """Per-device breakdown for `day`."""
    iso = day.isoformat()
    
    rows = await db_fetchall(
        "SELECT c.device_serial, c.status, "
        "COUNT(*) as count "
        "FROM link_checks c "
        "WHERE CAST(c.checking_date AS TEXT) = ? AND c.device_serial IS NOT NULL "
        "GROUP BY c.device_serial, c.status "
        "ORDER BY c.device_serial",
        iso
    )
    
    unique_rows = await db_fetchall(
        "SELECT device_serial, COUNT(DISTINCT link_id) AS n FROM link_checks "
        "WHERE CAST(checking_date AS TEXT) = ? AND device_serial IS NOT NULL "
        "GROUP BY device_serial",
        iso
    )
    unique = {r["device_serial"] or "Unknown": r["n"] for r in unique_rows}
    
    devices: dict = {}
    for r in rows:
        serial = r["device_serial"] or "Unknown"
        d = devices.setdefault(serial, {"serial": serial, "success": 0, "failed": 0, "unique_links": unique.get(serial, 0)})
        if r["status"] == "done":
            d["success"] = r["count"]
        else:
            d["failed"] = r["count"]
    
    # A link's gain goes to the device that made its latest successful check of the day,
    # so a link checked by several devices is never counted twice
    done_rows = await db_fetchall(
        "SELECT link_id, views, device_serial FROM link_checks "
        "WHERE status='done' AND CAST(checking_date AS TEXT) = ? "
        "ORDER BY checked_at, id",
        iso
    )
    latest: dict = {}
    for r in done_rows:
        v = views_num(r["views"])
        if v is not None:
            latest[r["link_id"]] = (r["device_serial"], v)
    
    base = await views_before(iso)
    for d in devices.values():
        d["gain"] = 0
    for lid, (serial, v) in latest.items():
        if serial in devices:
            devices[serial]["gain"] += v - base.get(lid, v)
    
    return sorted(devices.values(), key=lambda d: d["serial"])


async def working_stats(day) -> list[dict]:
    """Successful checks on `day` per member (uploader), split by device."""
    rows = await db_fetchall(
        "SELECT COALESCE(NULLIF(c.uploader, ''), NULLIF(l.uploader, '')) AS uploader, "
        "c.device_serial "
        "FROM link_checks c JOIN links l ON l.id = c.link_id "
        "WHERE c.status='done' AND CAST(c.checking_date AS TEXT) = ?",
        day.isoformat()
    )
    people: dict = {}
    for r in rows:
        name = r["uploader"] or "Unknown"
        serial = r["device_serial"] or "Unknown"
        p = people.setdefault(name, {"name": name, "total": 0, "devices": {}})
        p["total"] += 1
        p["devices"][serial] = p["devices"].get(serial, 0) + 1
    return sorted(people.values(), key=lambda p: (p["name"] == "Unknown", p["name"].casefold()))


async def round_stats() -> dict:
    """Current round progress across all devices."""
    try:
        round_row = await db_fetchone("SELECT value FROM run_state WHERE key='round'")
        current_round = int(round_row["value"]) if round_row else 1
    except Exception:
        current_round = 1
    
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    
    completed = (await db_fetchone(
        "SELECT COUNT(DISTINCT link_id) c FROM link_checks "
        "WHERE checked_round = ?", current_round
    ))["c"] if await db_fetchone("SELECT 1 FROM link_checks LIMIT 1") else 0
    
    devices = await db_fetchall(
        "SELECT device_serial, COUNT(DISTINCT link_id) as checked, "
        "SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) as success "
        "FROM link_checks WHERE checked_round = ? AND device_serial IS NOT NULL "
        "GROUP BY device_serial",
        current_round
    )
    
    return {
        "round": current_round,
        "total": total,
        "completed": completed,
        "devices": devices
    }


def analysis_menu() -> InlineKeyboardMarkup:
    today = datetime.now(TZ).date()
    return kb_of(
        [btn("📅 Today", f"a:day:{today}:0"), btn("🗓 Yesterday", f"a:day:{today - timedelta(days=1)}:0")],
        [btn("👁 Views", f"a:devices:{today}:a"), btn("🔄 Round progress", "a:round")],
        [btn("🔎 Pick a date", f"a:cal:{today:%Y-%m}")],
        [STATS_BACK],
    )


def calendar_kb(month_text: str) -> InlineKeyboardMarkup:
    today = datetime.now(TZ).date()
    first = datetime.strptime(month_text, "%Y-%m").date()
    next_first = (first + timedelta(days=32)).replace(day=1)
    prev_first = (first - timedelta(days=1)).replace(day=1)
    nav = [btn("◀️", f"a:cal:{prev_first:%Y-%m}"), btn(f"{first:%B %Y}", "noop")]
    if next_first <= today:
        nav.append(btn("▶️", f"a:cal:{next_first:%Y-%m}"))
    cells = [btn("  ", "noop") for _ in range(first.weekday())]
    for n in range((next_first - first).days):
        d = first + timedelta(days=n)
        cells.append(btn(str(d.day), f"a:day:{d}:0") if d <= today else btn("·", "noop"))
    cells += [btn("  ", "noop") for _ in range(-len(cells) % 7)]
    rows = [nav, [btn(x, "noop") for x in ("Mo", "Tu", "We", "Th", "Fr", "Sa", "Su")]]
    rows += [cells[i:i + 7] for i in range(0, len(cells), 7)]
    rows.append([btn("⬅️ Back", "a:menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def analysis_day_view(day_text: str, page: int) -> tuple[str, InlineKeyboardMarkup]:
    day = datetime.strptime(day_text, "%Y-%m-%d").date()
    today = datetime.now(TZ).date()
    people = await uploader_views(day)
    pages = max(1, (len(people) + A_PAGE - 1) // A_PAGE)
    page = min(max(page, 0), pages - 1)
    
    lines = [f"<b>📈 Analysis · {day:%d %b %Y}</b>", ""]
    
    if not people:
        lines.append("<i>No checks on this date.</i>")
    else:
        total_links = sum(p['links'] for p in people)
        total_views = sum(p['views'] for p in people)
        total_gain = sum(p['gain'] for p in people)
        total_success = sum(p['success'] for p in people)
        total_failed = sum(p['failed'] for p in people)
        total_checks = total_success + total_failed
        success_rate = round(100 * total_success / total_checks) if total_checks > 0 else 0
        
        lines += [
            f"👥 Uploaders: <b>{len(people)}</b> · 🔗 Links: <b>{total_links}</b>",
            f"👁 Total views: <b>{total_views:,}</b> (<b>{total_gain:+,}</b> gained)",
            f"✅ Success: <b>{total_success}</b> · ❌ Failed: <b>{total_failed}</b> · 📊 Rate: <b>{success_rate}%</b>",
            ""
        ]
        
        for i, p in enumerate(people[page * A_PAGE:(page + 1) * A_PAGE], page * A_PAGE + 1):
            up_success = p['success']
            up_failed = p['failed']
            up_total = up_success + up_failed
            up_rate = round(100 * up_success / up_total) if up_total > 0 else 0
            
            lines.append(
                f"{i}. <b>{escape(short(p['name'], 40))}</b>\n"
                f"    👁 {p['views']:,} ({p['gain']:+,}) · 🔗 {p['links']} · 🕒 {p['time'] or '—'}\n"
                f"    ✅ {up_success} · ❌ {up_failed} · 📊 {up_rate}%"
            )
    
    rows = []
    if pages > 1:
        nav = []
        if page > 0:
            nav.append(btn("◀️", f"a:day:{day}:{page - 1}"))
        nav.append(btn(f"{page + 1}/{pages}", "noop"))
        if page < pages - 1:
            nav.append(btn("▶️", f"a:day:{day}:{page + 1}"))
        rows.append(nav)
    
    days = [btn("⬅️ Previous day", f"a:day:{day - timedelta(days=1)}:0")]
    if day < today:
        days.append(btn("Next day ➡️", f"a:day:{day + timedelta(days=1)}:0"))
    rows += [days, [btn("👁 Views", f"a:devices:{day}:a"), btn("🔎 Pick a date", f"a:cal:{day:%Y-%m}"), btn("⬅️ Back", "a:menu")]]
    
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


async def device_stats_view(day_text: str, origin: str = "a") -> tuple[str, InlineKeyboardMarkup]:
    day = datetime.strptime(day_text, "%Y-%m-%d").date()
    devices = await device_stats(day)
    
    lines = [f"<b>👁 Views · {day:%d %b %Y}</b>", ""]
    
    if not devices:
        lines.append("<i>No device activity on this date.</i>")
    else:
        total_success = sum(d['success'] for d in devices)
        total_failed = sum(d['failed'] for d in devices)
        total_checks = total_success + total_failed
        success_rate = round(100 * total_success / total_checks) if total_checks > 0 else 0
        
        lines += [
            f"📱 Active devices: <b>{len(devices)}</b>",
            f"✅ Total success: <b>{total_success}</b> · ❌ Failed: <b>{total_failed}</b> · 📊 Rate: <b>{success_rate}%</b>",
            "<i>links checked (+views gained)</i>",
            ""
        ]
        
        for i, d in enumerate(devices, 1):
            dev_success = d['success']
            dev_failed = d['failed']
            dev_total = dev_success + dev_failed
            dev_rate = round(100 * dev_success / dev_total) if dev_total > 0 else 0
            
            lines.append(
                f"{i}. <b>{escape(d['serial'])}</b> — <b>{d['unique_links']}</b> ({d['gain']:+,})\n"
                f"    ✅ {dev_success} · ❌ {dev_failed} · 📊 {dev_rate}%"
            )
    
    days = [btn("⬅️ Previous day", f"a:devices:{day - timedelta(days=1)}:{origin}"), 
            btn("Today", f"a:devices:{datetime.now(TZ).date()}:{origin}")]
    if day < datetime.now(TZ).date():
        days.append(btn("Next day ➡️", f"a:devices:{day + timedelta(days=1)}:{origin}"))
    
    return "\n".join(lines), kb_of(days, [btn("⬅️ Back", "home" if origin == "h" else "a:menu")])


async def round_progress_view() -> tuple[str, InlineKeyboardMarkup]:
    stats = await round_stats()
    
    lines = [
        "<b>🔄 Round Progress</b>",
        "",
        f"📍 Current round: <b>{stats['round']}</b>",
        f"📚 Total links: <b>{stats['total']}</b>",
        f"✅ Completed: <b>{stats['completed']}</b> ({round(100 * stats['completed'] / stats['total']) if stats['total'] > 0 else 0}%)",
        ""
    ]
    
    if stats['devices']:
        lines.append("<b>Per-device progress:</b>")
        for d in stats['devices']:
            serial = d['device_serial'] or "Unknown"
            checked = d['checked']
            success = d['success']
            rate = round(100 * success / checked) if checked > 0 else 0
            lines.append(f"• {escape(serial)}: {checked} checked · ✅ {success} · 📊 {rate}%")
    else:
        lines.append("<i>No device activity in current round.</i>")
    
    return "\n".join(lines), kb_of([btn("🔄 Refresh", "a:round")], [btn("⬅️ Back", "a:menu")])


async def analysis_title() -> str:
    today = datetime.now(TZ).date()
    lines = ["<b>📈 Detailed analysis</b>", ""]
    for icon, name, day in (("📅", "Today", today), ("🗓", "Yesterday", today - timedelta(days=1))):
        people = await uploader_views(day)
        total_views = sum(p['views'] for p in people)
        total_gain = sum(p['gain'] for p in people)
        total_success = sum(p['success'] for p in people)
        total_failed = sum(p['failed'] for p in people)
        total_checks = total_success + total_failed
        success_rate = round(100 * total_success / total_checks) if total_checks > 0 else 0
        
        lines.append(f"{icon} {name}: 👁 <b>{total_views:,}</b> ({total_gain:+,} gained) · 📊 <b>{success_rate}%</b> success rate")
        if people:
            lines.append(f"      🕒 last checked {max(p['time'] for p in people) or '—'}")
    lines += ["", "Views + success rates per uploader. Choose a date."]
    return "\n".join(lines)


@router.callback_query(F.data == "a:menu", IsAdmin())
async def cb_a_menu(cb: CallbackQuery):
    await edit(cb, await analysis_title(), analysis_menu())
    await cb.answer()


@router.callback_query(F.data.startswith("a:cal:"), IsAdmin())
async def cb_a_cal(cb: CallbackQuery):
    await edit(cb, "<b>🔎 Pick a date</b>", calendar_kb(cb.data.split(":")[2]))
    await cb.answer()


@router.callback_query(F.data.startswith("a:day:"), IsAdmin())
async def cb_a_day(cb: CallbackQuery):
    _, _, day, page = cb.data.split(":")
    text, kb = await analysis_day_view(day, int(page))
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data.startswith("a:devices:"), IsAdmin())
async def cb_a_devices(cb: CallbackQuery):
    parts = cb.data.split(":")
    text, kb = await device_stats_view(parts[2], parts[3] if len(parts) > 3 else "a")
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data == "a:round", IsAdmin())
async def cb_a_round(cb: CallbackQuery):
    text, kb = await round_progress_view()
    await edit(cb, text, kb)
    await cb.answer()

# ───────────────────────── Working today ─────────────────────────

async def working_view(day_text: str, page: int = 0, by_member: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    day = datetime.strptime(day_text, "%Y-%m-%d").date()
    today = datetime.now(TZ).date()
    people = await working_stats(day)
    pages = max(1, (len(people) + PAGE - 1) // PAGE)
    page = min(max(page, 0), pages - 1)
    kind = "mem" if by_member else "day"
    title = "Miners · by member" if by_member else "Miners"
    lines = [f"<b>⛏ {title} · {day:%d %b %Y}</b>", "<i>Successful link checks</i>", ""]

    totals: dict = {}
    for p in people:
        for serial, n in p["devices"].items():
            totals[serial] = totals.get(serial, 0) + n

    if not people:
        lines.append("<i>No successful checks on this date.</i>")
    elif by_member:
        for p in people[page * PAGE:(page + 1) * PAGE]:
            lines.append(f"👤 <b>{escape(short(p['name'], 40))}</b> — <b>{p['total']}</b>")
            lines += [f"    📱 {escape(d)}: {n}" for d, n in sorted(p["devices"].items())]
    else:
        lines.append("<b>All members, by device</b>")
        lines += [f"📱 {escape(d)}: {n}" for d, n in sorted(totals.items())]
    if people:
        lines += ["", f"✅ <b>Total: {sum(totals.values())}</b>"]

    rows = []
    if by_member and pages > 1:
        nav = []
        if page > 0:
            nav.append(btn("◀️", f"w:mem:{day}:{page - 1}"))
        nav.append(btn(f"{page + 1}/{pages}", "noop"))
        if page < pages - 1:
            nav.append(btn("▶️", f"w:mem:{day}:{page + 1}"))
        rows.append(nav)
    if people and not by_member:
        rows.append([btn("👥 Member breakdown", f"w:mem:{day}:0")])
    days = [btn("⬅️ Previous day", f"w:{kind}:{day - timedelta(days=1)}:0"),
            btn("Today", f"w:{kind}:{today}:0")]
    if day < today:
        days.append(btn("Next day ➡️", f"w:{kind}:{day + timedelta(days=1)}:0"))
    rows += [days, [btn("⬅️ Back", f"w:day:{day}:0") if by_member else HOME_BTN]]
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data.startswith("w:day:") | F.data.startswith("w:mem:"), IsAdmin())
async def cb_w_day(cb: CallbackQuery):
    _, kind, day, page = cb.data.split(":")
    text, kb = await working_view(day, int(page), kind == "mem")
    await edit(cb, text, kb)
    await cb.answer()

# ───────────────────────── Settings ─────────────────────────

async def cfg_view() -> tuple[str, InlineKeyboardMarkup]:
    rows = []
    for key, label in SETTING_LABELS.items():
        rows.append([btn(f"{'✅' if await flag(key) else '⬜'} {label}", f"cfg:tog:{key}")])
    rows.append([MORE_BACK])
    return "<b>⚙️ Settings</b>\nTap to switch ON / OFF.", InlineKeyboardMarkup(inline_keyboard=rows)

@router.callback_query(F.data == "cfg:menu", IsAdmin())
async def cb_cfg_menu(cb: CallbackQuery):
    text, kb = await cfg_view()
    await edit(cb, text, kb)
    await cb.answer()

@router.callback_query(F.data.startswith("cfg:tog:"), IsAdmin())
async def cb_cfg_tog(cb: CallbackQuery):
    key = cb.data.split(":")[2]
    if key in SETTING_LABELS:
        await set_setting(key, "0" if await flag(key) else "1")
        text, kb = await cfg_view()
        await edit(cb, text, kb)
    await cb.answer()

# ───────────────────────── Uploads (must stay LAST) ─────────────────────────

@router.message(F.chat.type == "private")
async def on_private_message(message: Message, bot: Bot):
    if not message.from_user or message.from_user.is_bot:
        return
    try:
        await process_upload(message, bot)
    except Exception:
        log.exception("Upload failed")
        await message.answer("⚠️ Something went wrong while saving. Please try again.")
