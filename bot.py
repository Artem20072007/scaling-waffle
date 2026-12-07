import asyncio
import hashlib
import html
import ipaddress
import logging
import os
import re
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import feedparser
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, ReplyKeyboardMarkup, KeyboardButton

# NEBO Monitor 6.0.1 — исправление таймаутов и пауз

load_dotenv()
ROOT = Path(__file__).resolve().parent
TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMINS = {int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip().isdigit()}
DB = Path(os.getenv("DB_PATH", str(ROOT / "data" / "nebo.sqlite3")))
POLL = max(120, min(3600, int(os.getenv("POLL_SECONDS", "300"))))
TIMEOUT = max(5, min(60, int(os.getenv("REQUEST_TIMEOUT", "15"))))
NOMINATIM_URL = "https://nominatim.openstreetmap.org/reverse"

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    handlers=[logging.FileHandler(ROOT / "nebo.log", encoding="utf-8"), logging.StreamHandler()],
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("nebo")
dp = Dispatcher()

REGIONS = [
    "Республика Адыгея", "Республика Алтай", "Республика Башкортостан", "Республика Бурятия",
    "Республика Дагестан", "Республика Ингушетия", "Кабардино-Балкарская Республика",
    "Республика Калмыкия", "Карачаево-Черкесская Республика", "Республика Карелия",
    "Республика Коми", "Республика Крым", "Республика Марий Эл", "Республика Мордовия",
    "Республика Саха (Якутия)", "Республика Северная Осетия — Алания", "Республика Татарстан",
    "Республика Тыва", "Удмуртская Республика", "Республика Хакасия", "Чеченская Республика",
    "Чувашская Республика", "Алтайский край", "Забайкальский край", "Камчатский край",
    "Краснодарский край", "Красноярский край", "Пермский край", "Приморский край",
    "Ставропольский край", "Хабаровский край", "Амурская область", "Архангельская область",
    "Астраханская область", "Белгородская область", "Брянская область", "Владимирская область",
    "Волгоградская область", "Вологодская область", "Воронежская область", "Запорожская область",
    "Ивановская область", "Иркутская область", "Калининградская область", "Калужская область",
    "Кемеровская область", "Кировская область", "Костромская область", "Курганская область",
    "Курская область", "Ленинградская область", "Липецкая область", "Московская область",
    "Мурманская область", "Нижегородская область", "Новгородская область", "Новосибирская область",
    "Омская область", "Оренбургская область", "Орловская область", "Пензенская область",
    "Псковская область", "Ростовская область", "Рязанская область", "Самарская область",
    "Саратовская область", "Сахалинская область", "Свердловская область", "Смоленская область",
    "Тамбовская область", "Тверская область", "Томская область", "Тульская область",
    "Тюменская область", "Ульяновская область", "Херсонская область", "Челябинская область",
    "Ярославская область", "Москва", "Санкт-Петербург", "Севастополь",
    "Еврейская автономная область", "Ненецкий автономный округ",
    "Ханты-Мансийский автономный округ — Югра", "Чукотский автономный округ",
    "Ямало-Ненецкий автономный округ",
]

ALERT_TERMS = ("бпла", "беспилот", "дрон", "опасност", "угроз", "тревога", "ракет", "взрыв", "хлопок", "сбит", "пво", "перехват")
END_TERMS = ("отбой", "угроза миновала", "снята", "отмена", "отбой опасности")
ALIASES = {
    "республика татарстан": ("татарстан", "республика татарстан"),
    "республика башкортостан": ("башкортостан", "башкирия"),
    "московская область": ("московская область", "подмосковье"),
    "санкт-петербург": ("санкт-петербург", "петербург", "спб"),
    "республика саха (якутия)": ("якутия", "республика саха", "саха"),
}

def clean(value, limit=1000):
    return re.sub(r"\s+", " ", str(value or "")).strip()[:limit]

def esc(value, limit=1000):
    return html.escape(clean(value, limit), quote=True)

def is_admin(user_id):
    return bool(user_id and user_id in ADMINS)

def admin_only(message: Message):
    return is_admin(message.from_user.id)

def db():
    DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS users(
        chat_id INTEGER PRIMARY KEY,
        region TEXT NOT NULL,
        city TEXT NOT NULL DEFAULT '',
        enabled INTEGER NOT NULL DEFAULT 1,
        created INTEGER NOT NULL,
        updated INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS sources(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        kind TEXT NOT NULL CHECK(kind IN ('rss','html','api')),
        url TEXT NOT NULL UNIQUE,
        enabled INTEGER NOT NULL DEFAULT 1,
        official INTEGER NOT NULL DEFAULT 0,
        created INTEGER NOT NULL,
        last_ok INTEGER,
        last_error TEXT
    );
    CREATE TABLE IF NOT EXISTS events(
        event_key TEXT PRIMARY KEY,
        source_id INTEGER NOT NULL,
        title TEXT NOT NULL,
        category TEXT NOT NULL,
        published TEXT,
        created INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS deliveries(
        chat_id INTEGER,
        event_key TEXT,
        sent INTEGER,
        PRIMARY KEY(chat_id, event_key)
    );
    """)
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(sources)")}
    if "last_ok" not in cols:
        conn.execute("ALTER TABLE sources ADD COLUMN last_ok INTEGER")
    if "last_error" not in cols:
        conn.execute("ALTER TABLE sources ADD COLUMN last_error TEXT")
    conn.commit()
    return conn

def keyboard():
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📍 Определить мой город", request_location=True)],
            [KeyboardButton(text="🔍 Проверить мой город"), KeyboardButton(text="🌍 Проверить мой регион")],
            [KeyboardButton(text="🗺 Выбрать регион"), KeyboardButton(text="🏙 Указать город")],
            [KeyboardButton(text="🔔 Уведомления"), KeyboardButton(text="👤 Моя подписка")],
            [KeyboardButton(text="📰 История"), KeyboardButton(text="🗑 Удалить мои данные")],
            [KeyboardButton(text="ℹ️ Помощь")],
        ],
        resize_keyboard=True,
    )

def validate_url(url):
    p = urlparse(url)
    if p.scheme != "https" or not p.hostname or p.username or p.password:
        return False, "Разрешены только полные HTTPS-ссылки."
    host = p.hostname.lower()
    if host == "localhost" or host.endswith(".local"):
        return False, "Локальные адреса запрещены."
    try:
        if not ipaddress.ip_address(host).is_global:
            return False, "Частные IP запрещены."
    except ValueError:
        pass
    return True, ""

def classify(title, body):
    text = (title + " " + body).casefold()
    if any(term in text for term in END_TERMS):
        return "✅ Отбой опасности"
    if any(term in text for term in ALERT_TERMS):
        return "⚠️ Опасность БПЛА"
    return None

def region_match(region, city, text):
    text = clean(text, 5000).casefold()
    city = clean(city).casefold()
    region = clean(region).casefold()
    if city:
        city_clean = clean(city).casefold()
        city_root = city_clean[:-2] if len(city_clean) > 4 else city_clean
        return re.search(r"(?<!\w)" + re.escape(city_root) + r"(?!\w)", text) is not None
    terms = ALIASES.get(region, (region,))
    return any(re.search(r"(?<!\w)" + re.escape(term) + r"(?!\w)", text) for term in terms)

def event_key(source_id, item):
    raw = f"{source_id}|{item.get('id') or item.get('link') or item.get('title','') + item.get('date','')}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()

def parse_date(value):
    if not value:
        return None
    try:
        from dateutil.parser import parse
        dt = parse(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None

def format_time(value):
    dt = parse_date(value)
    if dt:
        dt_msk = dt.astimezone(timezone(timedelta(hours=3)))
        return dt_msk.strftime('%d.%m %H:%M')
    return "только что"

async def fetch_myradar_events(session, source):
    url = source["url"]
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
    async with session.get(url, headers=headers) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        data = await response.json()
    
    items = []
    for event in data:
        region = event.get("region") or event.get("region_name") or event.get("area") or "Неизвестный регион"
        title = event.get("title") or event.get("type") or event.get("event_type") or "Событие"
        time_str = event.get("time") or event.get("created_at") or event.get("timestamp") or ""
        event_id = str(event.get("id") or "")
        
        items.append({
            "title": clean(f"{region}: {title}", 250),
            "body": clean(event.get("description", ""), 1600),
            "link": url,
            "date": time_str,
            "id": event_id,
        })
    return items

async def fetch_source(session, source):
    ok, reason = validate_url(source["url"])
    if not ok:
        raise ValueError(reason)

    if "myradar.bot.cd" in source["url"]:
        return await fetch_myradar_events(session, source)

    async with session.get(source["url"], allow_redirects=False) as response:
        if response.status in (301, 302, 303, 307, 308):
            raise ValueError("Редирект источника запрещён.")
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
        data = await response.content.read(2_000_001)
        if len(data) > 2_000_000:
            raise RuntimeError("Ответ превышает 2 МБ")

    if source["kind"] == "rss":
        parsed = feedparser.parse(data)
        items = []
        for entry in parsed.entries[:30]:
            items.append({
                "title": clean(entry.get("title"), 250),
                "body": clean(BeautifulSoup(entry.get("summary", ""), "html.parser").get_text(" ", strip=True), 2500),
                "link": entry.get("link", source["url"]),
                "date": entry.get("published", entry.get("updated", "")),
                "id": entry.get("id", ""),
            })
        return items

    return []

async def deliver_event(bot, c, source, item):
    title = clean(item.get("title"), 250)
    body = clean(item.get("body"), 1600)
    category = classify(title, body)
    if not category:
        return False

    published = item.get("date", "")
    dt = parse_date(published)
    if dt and (datetime.now(timezone.utc) - dt).total_seconds() > 6 * 3600:
        return False

    key = event_key(source["id"], item)
    exists = c.execute("SELECT 1 FROM events WHERE event_key=?", (key,)).fetchone()
    if exists:
        return False

    c.execute(
        "INSERT INTO events(event_key,source_id,title,category,published,created) VALUES(?,?,?,?,?,?)",
        (key, source["id"], title, category, published, int(time.time())),
    )
    users = c.execute("SELECT * FROM users WHERE enabled=1").fetchall()
    
    for user in users:
        if not region_match(user["region"], user["city"], title + " " + body):
            continue
        if c.execute("SELECT 1 FROM deliveries WHERE chat_id=? AND event_key=?", (user["chat_id"], key)).fetchone():
            continue
        
        body_clean = re.sub(r'[\u200b-\u200f\u202a-\u202e\u2060\ufeff]', '', body)
        body_final = " ".join([line.strip() for line in body_clean.split('\n') if line.strip() and "@" not in line and "t.me/" not in line])
        
        message = f"🛰 НЕБО | Мониторинг\n{category}\n\n"
        if title and title not in body_final:
            message += f"{esc(title, 250)}\n\n"
        if body_final:
            message += f"{esc(body_final, 1600)}\n"

        try:
            await bot.send_message(user["chat_id"], message, disable_web_page_preview=True)
            c.execute("INSERT OR IGNORE INTO deliveries(chat_id,event_key,sent) VALUES(?,?,?)", (user["chat_id"], key, int(time.time())))
        except Exception:
            log.exception("Delivery failed for chat %s", user["chat_id"])
    c.commit()
    return True

async def poll_sources(bot):
    timeout = aiohttp.ClientTimeout(total=TIMEOUT)
    headers = {"User-Agent": "NEBO-Monitor/6.0.1 (public information aggregator)"}
    while True:
        c = db()
        try:
            sources = c.execute("SELECT * FROM sources WHERE enabled=1 ORDER BY id").fetchall()
            async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
                for source in sources:
                    try:
                        items = await fetch_source(session, source)
                        for item in items:
                            await deliver_event(bot, c, source, item)
                        c.execute("UPDATE sources SET last_ok=?,last_error=NULL WHERE id=?", (int(time.time()), source["id"]))
                        c.commit()
                    except Exception as exc:
                        err_msg = str(exc) or f"Неизвестная ошибка ({type(exc).__name__})"
                        log.warning("Source %s failed: %s", source["name"], err_msg)
                        c.execute("UPDATE sources SET last_error=? WHERE id=?", (clean(err_msg, 500), source["id"]))
                        c.commit()
                    # Увеличили паузу до 3 секунд, чтобы не попадать под блокировку мостов
                    await asyncio.sleep(3)
        except Exception:
            log.exception("Polling loop failed")
        finally:
            c.close()
        await asyncio.sleep(POLL)

async def reverse_geocode(lat, lon):
    headers = {"User-Agent": "NEBO-Monitor/6.0.1"}
    params = {"format": "jsonv2", "lat": lat, "lon": lon, "zoom": 10, "addressdetails": 1}
    timeout = aiohttp.ClientTimeout(total=12)
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        async with session.get(NOMINATIM_URL, params=params) as response:
            if response.status != 200:
                raise RuntimeError(f"Геокодер вернул HTTP {response.status}")
            data = await response.json(content_type=None)
    address = data.get("address", {})
    city = address.get("city") or address.get("town") or address.get("village") or address.get("municipality") or address.get("county")
    state = address.get("state") or address.get("region")
    if not city or not state:
        raise ValueError("Не удалось однозначно определить город и регион.")
    return clean(city, 100), clean(state, 150)

def find_region(value):
    value = clean(value).casefold()
    exact = next((region for region in REGIONS if region.casefold() == value), None)
    if exact:
        return exact
    aliases = {
        "татарстан": "Республика Татарстан",
        "башкортостан": "Республика Башкортостан",
        "подмосковье": "Московская область",
        "спб": "Санкт-Петербург",
        "петербург": "Санкт-Петербург",
        "якутия": "Республика Саха (Якутия)",
    }
    if value in aliases:
        return aliases[value]
    return next((r for r in REGIONS if r.casefold() in value or value in r.casefold()), None)

@dp.message(CommandStart())
async def start(message: Message):
    await message.answer(
        "🛰 <b>НЕБО | Мониторинг 6.0.1</b>\n\n"
        "Персональные уведомления по публичным региональным публикациям.\n"
        "Отправьте геопозицию или выберите регион вручную.",
        reply_markup=keyboard(),
    )

@dp.message(Command("help"))
@dp.message(F.text == "ℹ️ Помощь")
async def help_command(message: Message):
    await message.answer(
        "/start — запуск\n/region — выбрать регион\n/city — указать город\n"
        "/settings — подписка\n/history — история\n/delete — удалить данные"
    )

@dp.message(Command("check_area"))
@dp.message(F.text == "🔍 Проверить мой город")
async def check_area(message: Message):
    c = db()
    user = c.execute("SELECT * FROM users WHERE chat_id=?", (message.chat.id,)).fetchone()
    c.close()
    if not user:
        return await message.answer("Сначала выберите регион или город.")

    target = user['city'] if user['city'] else user['region']
    status_msg = await message.answer(f"🔄 Сканирую свежие ленты по городу (<b>{esc(target)}</b>)...")
    
    found_item = None
    found_source_name = ""
    timeout = aiohttp.ClientTimeout(total=15)
    headers = {"User-Agent": "NEBO-Monitor/6.0.1"}
    
    c = db()
    sources = c.execute("SELECT * FROM sources WHERE enabled=1").fetchall()
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            for source in sources:
                try:
                    items = await fetch_source(session, source)
                    for item in items:
                        title = clean(item.get("title"), 250)
                        body = clean(item.get("body"), 1600)
                        category = classify(title, body)
                        
                        dt = parse_date(item.get("date", ""))
                        if dt and (datetime.now(timezone.utc) - dt).total_seconds() > 3 * 3600:
                            continue 

                        if category and region_match(user['region'], user['city'], title + " " + body):
                            found_item = item
                            found_item['category'] = category
                            found_source_name = source['name']
                            break
                except Exception:
                    continue
                if found_item: break
    finally:
        c.close()
        await status_msg.delete()

    if found_item:
        time_str = format_time(found_item.get("date", ""))
        body_clean = re.sub(r'[\u200b-\u200f\u202a-\u202e\u2060\ufeff]', '', found_item['body'])
        body_final = " ".join([line.strip() for line in body_clean.split('\n') if line.strip() and "@" not in line and "t.me/" not in line])
        
        msg = f"📍 <b>Свежая сводка для: {esc(target)}</b>\n\n{esc(found_item['category'])}\n{esc(found_item['title'], 250)}\n\n"
        if body_final: msg += f"{esc(body_final, 800)}\n\n"
        msg += f"<i>Время: {time_str} (Источник: {esc(found_source_name)})</i>"
        await message.answer(msg)
    else:
        await message.answer(f"🟢 По городу (<b>{esc(target)}</b>) в свежих лентах (за 3 часа) нет сообщений.")

@dp.message(Command("check_region"))
@dp.message(F.text == "🌍 Проверить мой регион")
async def check_region(message: Message):
    c = db()
    user = c.execute("SELECT * FROM users WHERE chat_id=?", (message.chat.id,)).fetchone()
    c.close()
    if not user:
        return await message.answer("Сначала выберите регион.")

    status_msg = await message.answer(f"🔄 Сканирую свежие ленты по региону (<b>{esc(user['region'])}</b>)...")
    
    found_item = None
    found_source_name = ""
    timeout = aiohttp.ClientTimeout(total=15)
    headers = {"User-Agent": "NEBO-Monitor/6.0.1"}
    
    c = db()
    sources = c.execute("SELECT * FROM sources WHERE enabled=1").fetchall()
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            for source in sources:
                try:
                    items = await fetch_source(session, source)
                    for item in items:
                        title = clean(item.get("title"), 250)
                        body = clean(item.get("body"), 1600)
                        category = classify(title, body)
                        
                        dt = parse_date(item.get("date", ""))
                        if dt and (datetime.now(timezone.utc) - dt).total_seconds() > 3 * 3600:
                            continue

                        if category and region_match(user['region'], "", title + " " + body):
                            found_item = item
                            found_item['category'] = category
                            found_source_name = source['name']
                            break
                except Exception:
                    continue
                if found_item: break
    finally:
        c.close()
        await status_msg.delete()

    if found_item:
        time_str = format_time(found_item.get("date", ""))
        body_clean = re.sub(r'[\u200b-\u200f\u202a-\u202e\u2060\ufeff]', '', found_item['body'])
        body_final = " ".join([line.strip() for line in body_clean.split('\n') if line.strip() and "@" not in line and "t.me/" not in line])
        
        msg = f"🌍 <b>Свежая сводка по региону: {esc(user['region'])}</b>\n\n{esc(found_item['category'])}\n{esc(found_item['title'], 250)}\n\n"
        if body_final: msg += f"{esc(body_final, 800)}\n\n"
        msg += f"<i>Время: {time_str} (Источник: {esc(found_source_name)})</i>"
        await message.answer(msg)
    else:
        await message.answer(f"🟢 По региону (<b>{esc(user['region'])}</b>) в свежих лентах (за 3 часа) нет сообщений.")

@dp.message(F.location)
async def location_handler(message: Message):
    if not message.location: return
    try:
        city, state = await reverse_geocode(message.location.latitude, message.location.longitude)
        region = find_region(state)
        if not region:
            await message.answer(f"Определён пункт: <b>{esc(city)}</b>, регион: <b>{esc(state)}</b>.\nРегион не найден. Выберите вручную через /region.")
            return
        c = db()
        now = int(time.time())
        c.execute("""INSERT INTO users(chat_id,region,city,enabled,created,updated) VALUES(?,?,?,?,?,?) ON CONFLICT(chat_id) DO UPDATE SET region=excluded.region, city=excluded.city, enabled=1, updated=excluded.updated""", (message.chat.id, region, city, 1, now, now))
        c.commit(); c.close()
        await message.answer(f"✅ Регион: <b>{esc(region)}</b>\nГород: <b>{esc(city)}</b>", reply_markup=keyboard())
    except Exception as exc:
        log.warning("Geocoding failed: %s", exc)
        await message.answer("Не удалось определить город. Попробуйте ещё раз.")

@dp.message(Command("region"))
@dp.message(F.text == "🗺 Выбрать регион")
async def region_prompt(message: Message):
    await message.answer("Напишите полное название региона, например: Республика Татарстан.")

@dp.message(Command("city"))
@dp.message(F.text == "🏙 Указать город")
async def city_prompt(message: Message):
    await message.answer("Напишите название города. Для очистки отправьте дефис (-).")

@dp.message(Command("settings"))
@dp.message(F.text == "👤 Моя подписка")
async def settings(message: Message):
    c = db(); user = c.execute("SELECT * FROM users WHERE chat_id=?", (message.chat.id,)).fetchone(); c.close()
    if not user: return await message.answer("Подписка не настроена. Выберите регион: /region")
    await message.answer(f"<b>Регион:</b> {esc(user['region'])}\n<b>Город:</b> {esc(user['city'] or 'не указан')}\n<b>Уведомления:</b> {'включены' if user['enabled'] else 'выключены'}")

@dp.message(F.text == "🔔 Уведомления")
async def toggle_notifications(message: Message):
    c = db(); user = c.execute("SELECT enabled FROM users WHERE chat_id=?", (message.chat.id,)).fetchone()
    if not user: c.close(); return await message.answer("Сначала выберите регион.")
    new_status = 0 if user["enabled"] else 1
    c.execute("UPDATE users SET enabled=?, updated=? WHERE chat_id=?", (new_status, int(time.time()), message.chat.id))
    c.commit(); c.close()
    await message.answer("Уведомления включены." if new_status else "Уведомления выключены.")

@dp.message(Command("history"))
@dp.message(F.text == "📰 История")
async def history(message: Message):
    c = db()
    rows = c.execute("""SELECT e.title, e.category, e.published, s.name FROM deliveries d JOIN events e ON e.event_key=d.event_key JOIN sources s ON s.id=e.source_id WHERE d.chat_id=? ORDER BY d.sent DESC LIMIT 10""", (message.chat.id,)).fetchall()
    c.close()
    if not rows: return await message.answer("Отправленных уведомлений пока нет.")
    response = "<b>Последние уведомления</b>\n\n"
    for r in rows: response += f"• {esc(r['category'])}: {esc(r['title'], 180)}\n{esc(r['name'], 100)}\n\n"
    await message.answer(response)

@dp.message(Command("delete"))
@dp.message(F.text == "🗑 Удалить мои данные")
async def delete_data(message: Message):
    c = db(); c.execute("DELETE FROM users WHERE chat_id=?", (message.chat.id,)); c.execute("DELETE FROM deliveries WHERE chat_id=?", (message.chat.id,)); c.commit(); c.close()
    await message.answer("Профиль подписки и история уведомлений удалены.")

@dp.message(F.text & ~F.text.startswith('/'))
async def text_handler(message: Message):
    val = clean(message.text)
    if val == "-":
        c = db(); c.execute("UPDATE users SET city='', updated=? WHERE chat_id=?", (int(time.time()), message.chat.id)); c.commit(); c.close()
        return await message.answer("Город очищен.")
    if len(val) >= 4:
        region = find_region(val)
        c = db()
        if region:
            old = c.execute("SELECT city FROM users WHERE chat_id=?", (message.chat.id,)).fetchone()
            now = int(time.time())
            c.execute("""INSERT INTO users(chat_id, region, city, enabled, created, updated) VALUES(?,?,?,?,?,?) ON CONFLICT(chat_id) DO UPDATE SET region=excluded.region, enabled=1, updated=excluded.updated""", (message.chat.id, region, old["city"] if old else "", 1, now, now))
            c.commit(); c.close()
            return await message.answer(f"✅ Регион выбран: <b>{esc(region)}</b>. Уведомления включены.", reply_markup=keyboard())
    else: c = db()

    user = c.execute("SELECT region FROM users WHERE chat_id=?", (message.chat.id,)).fetchone()
    if user:
        if len(val) < 30 and " " not in val.strip() and len(val) >= 3:
            c.execute("UPDATE users SET city=?, updated=? WHERE chat_id=?", (val[:100], int(time.time()), message.chat.id)); c.commit(); c.close()
            return await message.answer(f"Город сохранён: <b>{esc(val[:100])}</b>.")
        else:
            c.close(); return await message.answer("Это не похоже на название города. Пожалуйста, отправьте название города.")
    c.close()
    await message.answer("Не распознал регион. Отправьте полное название региона РФ.")

@dp.message(Command("admin"))
async def admin_panel(message: Message):
    if not admin_only(message): return
    await message.answer("<b>НЕБО · Админ-панель 6.0.1</b>\n/stats — статистика\n/sources — источники\n/addsource Название | rss | https://адрес — добавить\n/delsource ID — удалить\n/official ID on|off — отметить официальный источник\n/testsource ID — проверить источник")

@dp.message(Command("stats"))
async def stats(message: Message):
    if not admin_only(message): return
    conn = db(); users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]; active = conn.execute("SELECT COUNT(*) FROM users WHERE enabled=1").fetchone()[0]; sources = conn.execute("SELECT COUNT(*) FROM sources WHERE enabled=1").fetchone()[0]; events = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]; conn.close()
    await message.answer(f"<b>Статистика</b>\nПользователей: {users}\nАктивных подписок: {active}\nИсточников: {sources}\nСобытий: {events}")

@dp.message(Command("sources"))
async def list_sources(message: Message):
    if not admin_only(message): return
    conn = db(); rows = conn.execute("SELECT * FROM sources ORDER BY id").fetchall(); conn.close()
    if not rows: return await message.answer("Источников пока нет.")
    output = "<b>Источники</b>\n\n"
    for row in rows:
        status = "вкл" if row["enabled"] else "выкл"; official = " · 🏛 официальный" if row["official"] else ""; error = f"\nОшибка: {esc(row['last_error'],180)}" if row["last_error"] else ""
        output += f"<b>#{row['id']} {esc(row['name'],100)}</b> · {row['kind']} · {status}{official}\n{esc(row['url'],250)}{error}\n\n"
    for i in range(0, len(output), 3800): await message.answer(output[i:i+3800], disable_web_page_preview=True)

@dp.message(Command("addsource"))
async def add_source(message: Message):
    if not admin_only(message): return
    parts = [part.strip() for part in message.text.split(" ", 1)[1].split("|")] if " " in message.text else []
    if len(parts) != 3: return await message.answer("Формат: /addsource Название | rss | https://адрес")
    name, kind, url = parts
    if kind not in ("rss", "html", "api"): return await message.answer("Тип должен быть rss, html или api.")
    ok, reason = validate_url(url)
    if not ok: return await message.answer(reason)
    conn = db()
    try:
        cursor = conn.execute("INSERT INTO sources(name,kind,url,enabled,created) VALUES(?,?,?,?,?)", (name[:100],kind,url,1,int(time.time())))
        conn.commit(); await message.answer(f"Источник добавлен: #{cursor.lastrowid} · {esc(name)}")
    except sqlite3.IntegrityError: await message.answer("Такой URL уже добавлен.")
    finally: conn.close()

@dp.message(Command("delsource"))
async def del_source(message: Message):
    if not admin_only(message): return
    args = message.text.split()
    if len(args) != 2 or not args[1].isdigit(): return await message.answer("Формат: /delsource ID")
    conn = db(); cursor = conn.execute("DELETE FROM sources WHERE id=?", (int(args[1]),)); conn.commit(); conn.close()
    await message.answer("Источник удалён." if cursor.rowcount else "Источник с таким ID не найден.")

@dp.message(Command("official"))
async def set_official(message: Message):
    if not admin_only(message): return
    args = message.text.split()
    if len(args) != 3 or not args[1].isdigit() or args[2] not in ("on", "off"): return await message.answer("Формат: /official ID on|off")
    conn = db(); cursor = conn.execute("UPDATE sources SET official=? WHERE id=?", (1 if args[2] == "on" else 0, int(args[1]))); conn.commit(); conn.close()
    await message.answer("Статус обновлён." if cursor.rowcount else "Источник не найден.")

@dp.message(Command("testsource"))
async def test_source(message: Message):
    if not admin_only(message): return
    args = message.text.split()
    if len(args) != 2 or not args[1].isdigit(): return await message.answer("Формат: /testsource ID")
    conn = db(); source = conn.execute("SELECT * FROM sources WHERE id=?", (int(args[1]),)).fetchone(); conn.close()
    if not source: return await message.answer("Источник не найден.")
    try:
        timeout = aiohttp.ClientTimeout(total=TIMEOUT)
        async with aiohttp.ClientSession(timeout=timeout, headers={"User-Agent":"NEBO-Monitor/6.0.1"}) as session:
            items = await fetch_source(session, source)
        conn = db(); conn.execute("UPDATE sources SET last_ok=?,last_error=NULL WHERE id=?", (int(time.time()), source["id"])); conn.commit(); conn.close()
        await message.answer(f"Источник доступен. Получено публикаций: {len(items)}.")
    except Exception as exc:
        conn = db(); conn.execute("UPDATE sources SET last_error=? WHERE id=?", (clean(exc,500), source["id"])); conn.commit(); conn.close()
        log.exception("Проверка источника завершилась ошибкой")
        await message.answer(f"Источник недоступен: {esc(exc,300)}")

async def main():
    if not TOKEN:
        raise SystemExit("Заполните BOT_TOKEN в файле .env")
    if not ADMINS:
        log.warning("ADMIN_IDS не задан: административные команды будут недоступны")
    conn = db(); conn.close()
    bot = Bot(TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    log.info("NEBO Monitor 6.0.1 started; poll=%s sec", POLL)
    poll_task = asyncio.create_task(poll_sources(bot))
    try:
        await dp.start_polling(bot)
    finally:
        poll_task.cancel()
        await asyncio.gather(poll_task, return_exceptions=True)
        await bot.session.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass