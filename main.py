import concurrent.futures
import io
import json
import logging
import os
import re
import sqlite3
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import requests
import telebot
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFont
from telebot import types

import alerts_source
import database
import delivery
import official
import sources
import toe_refresh
from schedules import (
    KYIV_TZ,
    REFRESH_SECONDS,
    ScheduleCache,
    current_status,
    normalize_code,
    parse_regional_json,
    NO_GPV,
    upcoming_alert,
)

# Fixed unicode for Debian (stdout/stderr encoding)
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    import codecs
    sys.stdout = codecs.getwriter('utf-8')(sys.stdout.buffer, 'strict')
    sys.stderr = codecs.getwriter('utf-8')(sys.stderr.buffer, 'strict')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.StreamHandler(sys.stdout),
    ]
)
logger = logging.getLogger(__name__)

load_dotenv(Path(__file__).with_name(".env"), interpolate=False)
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("Вкажіть BOT_TOKEN у .env або в змінних середовища")
DB_FILE = "bot_users.db"
ADMIN_ID = int(os.getenv("ADMIN_ID") or 0)

API_BASE = toe_refresh.API_BASE
BASE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:147.0) Gecko/20100101 Firefox/147.0",
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://poweron.toe.com.ua/",
    "Origin": "https://poweron.toe.com.ua"
}

GROUP_CREDS = json.loads(os.getenv("TOE_GROUP_CREDS") or "{}")
GROUP_CREDS.update(toe_refresh.load_saved())
AUTO_REFRESH = os.getenv("TOE_AUTO_REFRESH", "1") == "1"
refresh_policy = toe_refresh.RefreshPolicy()

KYIV_CITY_MAX_GROUP = 60

REGIONS_CONFIG = {
    "vinnytsia":       {"name": "🍇 Вінницька",        "region_id": 2},
    "volyn":           {"name": "🌲 Волинська",        "region_id": 3},
    "dnipro":          {"name": "⚙️ Дніпропетровська", "region_id": 4},
    "zhytomyr":        {"name": "🌳 Житомирська",      "region_id": 6},
    "zakarpattia":     {"name": "🏔️ Закарпатська",      "region_id": 7},
    "zaporizhzhia":    {"name": "🏭 Запорізька",        "region_id": 8},
    "ivano-frankivsk": {"name": "⛰️ Івано-Франківська", "region_id": 9},
    "kyiv":            {"name": "🏛️ Київська",         "region_id": 10},
    "kirovohrad":      {"name": "🌾 Кіровоградська",    "region_id": 11},
    "lviv":            {"name": "🦁 Львівська",         "region_id": 13},
    "mykolaiv":        {"name": "⚓ Миколаївська",      "region_id": 14},
    "odesa":           {"name": "🌊 Одеська",           "region_id": 15},
    "poltava":         {"name": "🌻 Полтавська",        "region_id": 16},
    "rivne":           {"name": "🌲 Рівненська",        "region_id": 17},
    "sumy":            {"name": "🌾 Сумська",           "region_id": 18},
    "ternopil":        {"name": "🏔 Тернопільська",      "region_id": 19},
    "kharkiv":         {"name": "🎓 Харківська",       "region_id": 20},
    "kherson":         {"name": "🍉 Херсонська",       "region_id": 21},
    "khmelnytskyi":    {"name": "🏰 Хмельницька",      "region_id": 22},
    "cherkasy":        {"name": "🌊 Черкаська",        "region_id": 23},
    "chernivtsi":      {"name": "🏔️ Чернівецька",     "region_id": 24},
    "chernihiv":       {"name": "🌲 Чернігівська",     "region_id": 25},
    "kyiv-city":       {"name": "🏙️ м. Київ",          "region_id": 26},
}

bot = telebot.TeleBot(BOT_TOKEN, num_threads=6)
schedules_cache = ScheduleCache()

# Database worker

def init_db():
    try:
        with database.write(DB_FILE) as conn:
            conn.execute("PRAGMA journal_mode=WAL").fetchone()
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    region TEXT DEFAULT 'ternopil',
                    group_id TEXT,
                    notifications INTEGER DEFAULT 1,
                    username TEXT,
                    is_active INTEGER DEFAULT 1,
                    last_activity TEXT
                )
            ''')
            
            columns = {row[1] for row in cursor.execute("PRAGMA table_info(users)")}
            for column, definition in (
                ("region", "TEXT DEFAULT 'ternopil'"),
                ("username", "TEXT"),
                ("is_active", "INTEGER DEFAULT 1"),
                ("last_activity", "TEXT"),
            ):
                if column not in columns:
                    cursor.execute(f"ALTER TABLE users ADD COLUMN {column} {definition}")
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS sent_alerts (
                    user_id INTEGER, region TEXT, group_id TEXT, event_time INTEGER,
                    PRIMARY KEY (user_id, region, group_id, event_time)
                )
            """)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS schedule_versions (
                    region TEXT, group_id TEXT, day TEXT, user_id INTEGER, version TEXT NOT NULL,
                    PRIMARY KEY (region, group_id, day, user_id)
                )
            """)
            delivery.init(conn)
    except sqlite3.Error as e:
        logger.critical(f"Database error: {e}")
        raise

def db_update_user_activity(user_id, username=None):
    try:
        with database.write(DB_FILE) as conn:
            cursor = conn.cursor()
            now = datetime.now(KYIV_TZ).isoformat()
            cursor.execute("SELECT user_id, username FROM users WHERE user_id = ?", (user_id,))
            existing = cursor.fetchone()
            
            if existing:
                if username and (not existing[1] or existing[1] != username):
                    cursor.execute(
                        "UPDATE users SET username=?, is_active=1, last_activity=? WHERE user_id=?", 
                        (username, now, user_id)
                    )
                else:
                    cursor.execute(
                        "UPDATE users SET is_active=1, last_activity=? WHERE user_id=?", 
                        (now, user_id)
                    )
            else:
                cursor.execute(
                    "INSERT INTO users (user_id, username, is_active, last_activity, notifications) VALUES (?,?,1,?,1)", 
                    (user_id, username, now)
                )
    except sqlite3.Error as e:
        logger.error(f"Error updating user activity: {e}")

def db_set_region(user_id, region, username=None):
    try:
        with database.write(DB_FILE) as conn:
            cursor = conn.cursor()
            now = datetime.now(KYIV_TZ).isoformat()
            
            cursor.execute(
                "INSERT OR IGNORE INTO users (user_id, region, notifications, username, is_active, last_activity) VALUES (?,?,1,?,1,?)", 
                (user_id, region, username, now)
            )
            
            if username:
                cursor.execute(
                    "UPDATE users SET region=?, group_id=NULL, username=?, is_active=1, last_activity=? WHERE user_id=?", 
                    (region, username, now, user_id)
                )
            else:
                cursor.execute(
                    "UPDATE users SET region=?, group_id=NULL, is_active=1, last_activity=? WHERE user_id=?", 
                    (region, now, user_id)
                )
    except sqlite3.Error as e:
        logger.error(f"Error setting region: {e}")

def db_set_group(user_id, group_id, username=None):
    try:
        with database.write(DB_FILE) as conn:
            cursor = conn.cursor()
            now = datetime.now(KYIV_TZ).isoformat()
            
            if username:
                cursor.execute(
                    "INSERT OR REPLACE INTO users (user_id, region, group_id, notifications, username, is_active, last_activity) "
                    "VALUES (?, COALESCE((SELECT region FROM users WHERE user_id=?),'ternopil'), ?, COALESCE((SELECT notifications FROM users WHERE user_id=?),1), ?, 1, ?)", 
                    (user_id, user_id, group_id, user_id, username, now)
                )
            else:
                cursor.execute(
                    "INSERT OR REPLACE INTO users (user_id, region, group_id, notifications, is_active, last_activity) "
                    "VALUES (?, COALESCE((SELECT region FROM users WHERE user_id=?),'ternopil'), ?, COALESCE((SELECT notifications FROM users WHERE user_id=?),1), 1, ?)", 
                    (user_id, user_id, group_id, user_id, now)
                )
    except sqlite3.Error as e:
        logger.error(f"Error setting group: {e}")

def db_get_user(user_id):
    try:
        with database.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            return cursor.execute("SELECT region, group_id, notifications FROM users WHERE user_id=?", (user_id,)).fetchone()
    except sqlite3.Error:
        logger.exception("Помилка читання користувача")
        return None

def db_toggle_notification(user_id):
    try:
        with database.write(DB_FILE) as conn:
            cursor = conn.cursor()
            res = cursor.execute("SELECT notifications FROM users WHERE user_id=?", (user_id,)).fetchone()
            
            new_status = 0 if res and res[0] == 1 else 1
            cursor.execute("UPDATE users SET notifications=? WHERE user_id=?", (new_status, user_id))
            return new_status
    except sqlite3.Error:
        logger.exception("Помилка зміни налаштувань")
        return None

def db_get_all_users_with_groups():
    try:
        with database.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            return cursor.execute("SELECT user_id, region, group_id FROM users WHERE notifications=1 AND is_active=1 AND group_id IS NOT NULL").fetchall()
    except sqlite3.Error:
        logger.exception("Помилка читання підписок")
        return []


def get_groups_for_region(region):
    if region == "kyiv-city":
        return [f"{i}.1" for i in range(1, KYIV_CITY_MAX_GROUP + 1)]
    if region == "chernivtsi":
        return [str(i) for i in range(1, 13)]
    if region == "dnipro":
        return [f"{i}.1" for i in range(1, 19)]
    groups = [f"{i}.{j}" for i in range(1, 7) for j in (1, 2)]
    if region == "kherson":
        groups.insert(6, "3.3")
    if region == "ternopil":
        groups.extend(toe_refresh.SOUTH_GROUPS)
    return groups


def display_group(group):
    if not group:
        return group
    base, sep, suffix = group.partition("#")
    return f"{base} ({suffix})" if sep else group


def south_twin(region, group_id):
    if region != "ternopil":
        return None
    candidate = f"{group_id}#Пд"
    return candidate if candidate in toe_refresh.SOUTH_GROUPS else None


TERNOPIL_SOUTH_HINT = (
    "\n\nДля півдня області (Чортків, Борщів, Заліщики, Гусятин, Хоростків, Копичинці, Теребовля тощо) "
    "обирайте групу з позначкою (Пд)."
)


def supported_groups(region):
    # Keep old group numbers for existing subscriptions.
    groups = set(get_groups_for_region(region))
    if region in ("chernivtsi", "dnipro"):
        groups.update(f"{i}.{j}" for i in range(1, 7) for j in (1, 2))
    return groups


def fetch_ternopil_schedule(group_id, today, creds=None):
    if creds is None:
        creds = GROUP_CREDS.get(group_id)
    if not creds or not creds.get("key") or not creds.get("time"):
        logger.log(logging.DEBUG if AUTO_REFRESH else logging.WARNING, "ТОЕ: бракує параметрів групи %s", group_id)
        return {}
    params = {
        "before": f"{today + timedelta(days=1)}T00:00:00+00:00",
        "after": f"{today - timedelta(days=1)}T12:00:00+00:00",
        "group[]": group_id,
        "time": creds["time"],
    }
    try:
        response = requests.get(API_BASE, params=params,
                                headers={**BASE_HEADERS, "X-debug-key": creds["key"]},
                                timeout=(3, 5), allow_redirects=False)
        if response.status_code in (401, 403):
            logger.warning("ТОЕ: запит групи %s відхилено (%s)", group_id, response.status_code)
            return {}
        response.raise_for_status()
        result = toe_refresh.parse_response(response.json(), group_id, today)
        if not result:
            logger.warning("ТОЕ: немає даних з точним номером групи %s за %s або завтра", group_id, today)
        return result
    except (requests.RequestException, ValueError, TypeError, KeyError, AttributeError) as exc:
        logger.warning("ТОЕ: група %s, помилка %s", group_id, type(exc).__name__)
        return None


def load_ternopil(groups, today):
    started = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        results = pool.map(lambda g: fetch_ternopil_schedule(g, today), groups)
        data = dict(zip(groups, results, strict=True))

    retry = []
    for group, days in data.items():
        creds = GROUP_CREDS.get(group) or {}
        missing = not creds.get("key") or not creds.get("time")
        if AUTO_REFRESH and refresh_policy.due(group, days, missing):
            retry.append(group)
        if days is None:
            data[group] = {}
    if not retry:
        logger.info("ТОЕ: перевірено %d груп за %.1f с", len(groups), time.monotonic() - started)
        return data

    logger.info("ТОЕ: починаю пошук параметрів для %d груп", len(retry))
    try:
        updates = toe_refresh.refresh(retry, today, fetch_ternopil_schedule)
        if updates:
            params = {g: creds for g, (creds, _) in updates.items()}
            GROUP_CREDS.update(params)
            for group, (_, days) in updates.items():
                data[group] = days
            toe_refresh.save_updates(params)
            logger.info("ТОЕ: оновлено параметри груп %s", ", ".join(updates))
    except Exception as exc:
        logger.warning("ТОЕ: помилка оновлення параметрів (%s)", type(exc).__name__)
    logger.info("ТОЕ: отримано дані для %d з %d груп за %.1f с",
                sum(bool(days) for days in data.values()), len(groups), time.monotonic() - started)
    return data


REGIONAL_FILES = {
    "cherkasy": ("Cherkasyoblenergo", "Cherkasy"),
    "chernihiv": ("Chernihivoblenergo", "Chernihivoblenergo"),
    "kharkiv": ("Kharkivoblenerho", "Kharkiv"),
    "khmelnytskyi": ("Khmelnytskoblenerho", "Khmelnytskoblenerho"),
    "lviv": ("Lvivoblenerho", "Lviv"),
    "poltava": ("Poltavaoblenergo", "Poltava"),
    "ivano-frankivsk": ("Prykarpattiaoblenerho", "Ivano-Frankivsk"),
    "rivne": ("Rivneoblenergo", "Rivne"),
    "zakarpattia": ("Zakarpattiaoblenerho", "Uzhhorod"),
    "zaporizhzhia": ("Zaporizhzhiaoblenergo", "Zaporizhzhia"),
    "zhytomyr": ("Zhytomyroblenergo", "Zhytomyr"),
}


def fetch_json(repo, filename, slug, groups, today):
    url = f"https://raw.githubusercontent.com/{repo}/main/data/{filename}.json"
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        return parse_regional_json(response.json(), slug, groups, today,
                                   standard=repo == "uapowerguardkit/outage-data-ua")
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError, OSError, IndexError) as exc:
        logger.warning("Не вдалося отримати графік %s з %s (%s)", slug, repo, type(exc).__name__)
        return {}


def fetch_outage_data(region, groups, today):
    slug = {"kyiv-city": "kyiv", "kyiv": "kyiv-region"}.get(region, region)
    return fetch_json("uapowerguardkit/outage-data-ua", slug, slug, groups, today)


def schedule_version(slots):
    return json.dumps(slots, sort_keys=True, separators=(",", ":"))


def check_sources(region, data, priorities, today):
    with database.write(DB_FILE) as conn:
        conn.execute("DELETE FROM schedule_sources WHERE day < ?", (today.isoformat(),))
        saved = {(group, day): (priority, version) for group, day, priority, version in conn.execute(
            "SELECT group_id, day, priority, version FROM schedule_sources WHERE region=?", (region,)
        )}
        for group, days in data.items():
            for day, slots in list(days.items()):
                key = group, day.isoformat()
                priority = priorities.get((group, day), 2)
                if slots is None and priority == 2:
                    if key in saved:
                        del days[day]
                    continue
                version = schedule_version(slots)
                previous = saved.get(key)
                if previous and previous[0] < priority and slots:
                    if previous[1] in ("{}", "null"):
                        days[day] = json.loads(previous[1])
                        continue
                    if previous[1] != version:
                        del days[day]
                        logger.warning("Резервний графік не збігається: %s %s %s", region, group, day)
                    continue
                if previous != (priority, version):
                    conn.execute("INSERT OR REPLACE INTO schedule_sources VALUES (?,?,?,?,?)",
                                 (region, *key, priority, version))


def load_schedules(region, groups, today):
    if region not in REGIONS_CONFIG:
        return {}

    if region == "ternopil":
        data = load_ternopil(groups, today)
        inactive = [(region, g) for g, days in data.items() if days.get(today) == NO_GPV]
        if inactive:
            with database.write(DB_FILE) as conn:
                conn.executemany("DELETE FROM outbox WHERE region=? AND group_id=?", inactive)
        return data

    expected = set(get_groups_for_region(region))
    groups = expected.union(groups)
    direct = official.fetch(region, expected, today)
    # Both operator channels must agree, even when some groups are omitted.
    if region != "kirovohrad":
        direct = official.complete_days(direct, expected, today)
    data = {g: dict(direct.get(g, {})) for g in groups}
    priorities = {(g, day): -1 for g, days in data.items() for day in days}
    dates = {today, today + timedelta(days=1)}

    def add_missing(source, priority):
        for group, days in source.items():
            for day, slots in days.items():
                if day not in data[group]:
                    data[group][day] = slots
                    priorities[group, day] = priority

    missing = [g for g in groups if not dates.issubset(data[g])]
    if missing and region != "kherson":
        if region == "vinnytsia":
            primary = fetch_json("vn-progr/gpv-voe-vinnytsia", "Vinnytsiaoblenerho", region, missing, today)
        else:
            primary = fetch_outage_data(region, missing, today)
        add_missing(primary, 0)

    missing = [g for g in missing if not dates.issubset(data[g])]
    if missing and region in REGIONAL_FILES:
        filename, slug = REGIONAL_FILES[region]
        add_missing(fetch_json("yaroslav2901/OE_OUTAGE_DATA", filename, slug, missing, today), 1)
    if region != "dnipro":
        alerts_source.fill_missing(region, data, today)
    if region != "kherson":
        check_sources(region, data, priorities, today)
    return data


# Slow sources must not occupy Telegram workers.
region_workers = {r: concurrent.futures.ThreadPoolExecutor(max_workers=1) for r in REGIONS_CONFIG}
reply_workers = concurrent.futures.ThreadPoolExecutor(max_workers=6)
pending_requests = set()
request_lock = threading.Lock()


def request_schedule(region, groups, user_id=None, reply=None, action=None):
    today = datetime.now(KYIV_TZ).date()
    key = region, tuple(groups), user_id, action, today
    with request_lock:
        if key in pending_requests:
            return True
        if region not in region_workers or not any(schedules_cache.due(region, g, today) for g in groups):
            return False
        pending_requests.add(key)

    def finish():
        try:
            if reply and source_selection(user_id) == selection:
                reply()
        except Exception:
            logger.exception("Помилка відповіді для %s", region)
        finally:
            with request_lock:
                pending_requests.discard(key)

    def load():
        try:
            schedules_cache.refresh(region, groups, datetime.now(KYIV_TZ).date(), load_schedules)
        except Exception:
            logger.exception("Помилка завантаження для %s", region)
        finally:
            reply_workers.submit(finish)

    try:
        selection = source_selection(user_id) if reply else None
        region_workers[region].submit(load)
    except Exception:
        with request_lock:
            pending_requests.discard(key)
        raise
    return True


def missing_schedule(region, group, day):
    if schedules_cache.waiting(region, group, day):
        return "⏳ Графік на сьогодні ще не опубліковано. Перевірте пізніше."
    return "⏳ Поки не вдалося отримати графік на сьогодні. Перевірте пізніше."


def get_cached_schedule(region, group_id, refresh=True):
    today = datetime.now(KYIV_TZ).date()
    if region not in REGIONS_CONFIG or group_id not in supported_groups(region):
        return None
    if refresh:
        schedules_cache.refresh(region, [group_id], today, load_schedules)
    # The request may finish after midnight.
    today = datetime.now(KYIV_TZ).date()
    tomorrow = today + timedelta(days=1)
    return {
        "inactive": schedules_cache.inactive(region, group_id, today),
        "today": schedules_cache.get(region, group_id, today),
        "today_date": today.isoformat(),
        "tomorrow": schedules_cache.get(region, group_id, tomorrow),
        "tomorrow_date": tomorrow.isoformat(),
    }


# Full chart generator using Pillow

def create_bulb_icon(is_on, size=24):
    scale = 4
    full_size = size * scale
    img = Image.new('RGBA', (full_size, full_size), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    color = "#1F2336" if is_on else "#FFFFFF"
    cx, cy = full_size // 2, full_size // 2
    lw = max(1, 1 * scale)
    draw.ellipse([cx - 4*scale, cy - 5*scale, cx + 4*scale, cy + 3*scale], outline=color, width=lw)
    draw.rectangle([cx - 2*scale, cy + 3*scale, cx + 2*scale, cy + 6*scale], fill=color)
    
    if is_on:
        draw.line([cx, cy - 9*scale, cx, cy - 6*scale], fill=color, width=lw)
        draw.line([cx - 7*scale, cy - 3*scale, cx - 4*scale, cy - 2*scale], fill=color, width=lw)
        draw.line([cx + 4*scale, cy - 2*scale, cx + 7*scale, cy - 3*scale], fill=color, width=lw)
    else:
        draw.line([cx - 6*scale, cy - 6*scale, cx + 6*scale, cy + 6*scale], fill=color, width=lw + 2)
        
    return img.resize((size, size), Image.Resampling.BICUBIC)

def create_lightning_icon(size=24):
    scale = 4
    full_size = size * scale
    img = Image.new('RGBA', (full_size, full_size), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    cx, cy = full_size // 2, full_size // 2
    points = [
        (cx + 2*scale, cy - 8*scale),   
        (cx - 6*scale, cy + 1*scale),   
        (cx - 1*scale, cy + 1*scale),   
        (cx - 3*scale, cy + 9*scale),   
        (cx + 6*scale, cy - 2*scale),   
        (cx + 1*scale, cy - 2*scale),   
    ]
    draw.polygon(points, fill="#FFC107")
    return img.resize((size, size), Image.Resampling.BICUBIC)

def get_bot_username():
    return "@ToeElectricity_bot"

def add_diagonal_watermark(image, text, font, top, bottom):
    box = font.getbbox(text)
    label = Image.new("RGBA", (box[2] - box[0] + 4, box[3] - box[1] + 4))
    draw = ImageDraw.Draw(label)
    draw.text((2 - box[0], 2 - box[1]), text, font=font, fill=(38, 45, 66, 53),
              stroke_width=1, stroke_fill=(255, 255, 255, 65))
    label = label.rotate(34, resample=Image.Resampling.BICUBIC, expand=True)
    rows = max(1, round((bottom - top) / 450))
    for row in range(rows):
        center = top + int((row + 0.5) * (bottom - top) / rows)
        for x, offset in ((225, -75), (440, 0), (655, 75)):
            image.alpha_composite(label, (x - label.width // 2, center + offset - label.height // 2))


def generate_general_schedule_chart(region, day, schedules):
    groups = get_groups_for_region(region)

    row_h = 36          
    bar_h = 22          
    bar_pad = (row_h - bar_h) // 2
    
    col_w = 30          
    left_margin = 105 if any("#" in g for g in groups) else 80
    right_margin = 35   
    top_margin = 95
    bottom_margin = 35
    
    width = left_margin + 24 * col_w + right_margin
    height = top_margin + len(groups) * row_h + bottom_margin
    
    img = Image.new('RGBA', (width, height), color=(255, 255, 255, 255))
    draw = ImageDraw.Draw(img)
    
    def get_font(size, bold=False):
        fonts = ["arialbd.ttf" if bold else "arial.ttf", "Segoe UI Bold.ttf", "DejaVuSans-Bold.ttf"]
        for f in fonts:
            try:
                return ImageFont.truetype(f, size)
            except OSError:
                pass
        return ImageFont.load_default()
        
    font_main = get_font(18, bold=True)
    font_sm = get_font(12, bold=False)
    font_hdr_bold = get_font(20, bold=True)
    font_hdr = get_font(16, bold=False)
    
    C_ON = "#FCCC44"       
    C_OFF = "#3B425E"      
    C_MAYBE = "#F39C12"
    C_UNKNOWN = "#DDE1E7"
    C_BG_1 = "#F2F2F2"     
    C_BG_2 = "#FFFFFF"     
    C_GRID = "#D3D3D3"
    C_TEXT = "#000000"
    C_SUBTEXT = "#666666"
    
    months = ["січня", "лютого", "березня", "квітня", "травня", "червня", "липня", "серпня", "вересня", "жовтня", "листопада", "грудня"]
    date_ua = f"{day.day} {months[day.month - 1]} {day.year} р."

    rname = REGIONS_CONFIG.get(region, {}).get('name', region)
    clean_rname = re.sub(r'[^\w\sа-яА-ЯіІїЇєЄґҐ.-]', '', rname).strip()

    draw.text((15, 15), f"{clean_rname}   {date_ua}", font=font_hdr_bold, fill=C_TEXT)
    draw.text((15, 45), "Розклад відключень на день", font=font_hdr_bold, fill=C_TEXT)

    bot_title = "СвітлоГрафіки" 
    bot_user = get_bot_username()
    
    w1 = int(draw.textlength(bot_title, font=font_hdr_bold))
    w2 = int(draw.textlength(bot_user, font=font_hdr))
    
    title_x = width - w1 - 35 
    draw.text((title_x, 15), bot_title, font=font_hdr_bold, fill=C_TEXT)
    draw.text((width - w2 - 15, 45), bot_user, font=font_hdr, fill=C_SUBTEXT)

    header_icon = create_lightning_icon(size=22).convert("RGBA")
    img.alpha_composite(header_icon, (title_x + w1 + 5, 14))

    icon_size = 18
    icon_on = create_bulb_icon(True, size=icon_size).convert("RGBA")
    icon_off = create_bulb_icon(False, size=icon_size).convert("RGBA")
    
    for i, grp in enumerate(groups):
        y0 = top_margin + i * row_h
        bg_color = C_BG_1 if i % 2 == 0 else C_BG_2
        
        draw.rectangle([0, y0, left_margin, y0 + row_h], fill=bg_color)
        draw.text((15, y0 + (row_h - 20)//2), grp.replace("#", " "), font=font_main, fill=C_TEXT)
        draw.line([(left_margin, y0), (width, y0)], fill=C_GRID, width=1)

    draw.line([(left_margin, top_margin + len(groups) * row_h), (width, top_margin + len(groups) * row_h)], fill=C_GRID, width=1)

    for i, grp in enumerate(groups):
        y0 = top_margin + i * row_h
        y0_bar = y0 + bar_pad
        y1_bar = y0 + row_h - bar_pad
        
        sched_data = schedules.get(grp) or {}

        blocks = []
        cur_code = None
        start_m_idx = 0
        
        for m_idx in range(49): 
            if m_idx < 48:
                h = m_idx // 2
                m = (m_idx % 2) * 30
                code = normalize_code(sched_data.get(f"{h:02}:{m:02}")) or "?"
            else: 
                code = None
            
            if code != cur_code:
                if cur_code is not None:
                    blocks.append({'code': cur_code, 's': start_m_idx, 'e': m_idx})
                cur_code = code
                start_m_idx = m_idx

        for b in blocks:
            color = {"0": C_ON, "1": C_OFF, "10": C_MAYBE, "?": C_UNKNOWN}[b["code"]]

            x0 = left_margin + b['s'] * (col_w / 2)
            x1 = left_margin + b['e'] * (col_w / 2)
            
            draw.rectangle([x0, y0_bar, x1, y1_bar], fill=color)
            
            if (x1 - x0) >= col_w and b["code"] in ("0", "1"):
                cx = int((x0 + x1) / 2)
                cy = int((y0_bar + y1_bar) / 2)
                icon = icon_on if b['code'] != "1" else icon_off
                img.alpha_composite(icon, (cx - icon_size // 2, cy - icon_size // 2))

    for h in range(25):
        x = left_margin + h * col_w
        draw.line([(x, top_margin), (x, height - bottom_margin)], fill=C_GRID, width=1)
        
        tw = 8 if h < 10 else 14
        draw.text((x - tw//2, top_margin - 20), str(h), font=font_sm, fill=C_SUBTEXT)
        draw.text((x - tw//2, height - bottom_margin + 8), str(h), font=font_sm, fill=C_SUBTEXT)

    draw.text((15, top_margin - 20), "Група ↓", font=font_sm, fill=C_SUBTEXT)
    draw.text((15, height - bottom_margin + 8), "Група ↑", font=font_sm, fill=C_SUBTEXT)

    add_diagonal_watermark(img, bot_user, get_font(32, bold=True), top_margin, height - bottom_margin)

    img = img.convert('RGB')
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    buf.seek(0)
    return buf


def format_schedule_list(schedule, region):
    show_maybe = region == "ternopil" or "10" in schedule.values()
    
    icons = {"0": "🟢", "1": "🔴", "10": "🟡"}
    
    lines = []
    for h in range(12):
        for m in (0, 30):
            t1 = f"{h:02}:{m:02}"
            t2 = f"{h+12:02}:{m:02}"
            
            c1 = schedule.get(t1, "?")
            c2 = schedule.get(t2, "?")
            
            icon1 = icons.get(c1, "❓")
            icon2 = icons.get(c2, "❓")
            
            lines.append(f"{t1} {icon1}    {t2} {icon2}")
            
    if show_maybe:
        legend = "\n\n🟢 Є світло\n🟡 Можливе вимкнення\n🔴 Немає світла"
    else:
        legend = "\n\n🟢 Є світло\n🔴 Немає світла"
        
    if any("❓" in line for line in lines):
        legend += "\n❓ Немає даних"
    return "\n".join(lines) + legend


def main_menu_kb():
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True)
    markup.row("📅 Отримати графік", "💡 Стан")
    markup.row("📊 Загальний графік")
    markup.row("⚙️ Налаштування")
    return markup

def region_kb():
    markup = types.InlineKeyboardMarkup(row_width=2)
    buttons = []
    for rk, cfg in sorted(REGIONS_CONFIG.items(), key=lambda x: x[1]['name']):
        buttons.append(types.InlineKeyboardButton(cfg['name'], callback_data=f"set_region_{rk}"))
        
    for i in range(0, len(buttons), 2): 
        markup.row(*buttons[i:i+2])
        
    return markup

def groups_kb(region="ternopil"):
    markup = types.InlineKeyboardMarkup()
    groups = get_groups_for_region(region)
    
    columns = 5 if region == "kyiv-city" else 2
    for index in range(0, len(groups), columns):
        row = []
        for group in groups[index:index + columns]:
            label = group if region == "kyiv-city" else f"Група {display_group(group)}"
            row.append(types.InlineKeyboardButton(label, callback_data=f"set_group_{group}"))
        markup.row(*row)
    return markup

# Bot handlers

def source_selection(chat_id):
    user = db_get_user(chat_id)
    if user and user[0] in REGIONS_CONFIG and user[1] in supported_groups(user[0]):
        return user[0], user[1]
    return None


@bot.message_handler(commands=["sources"])
def send_sources(message):
    chat_id = message.chat.id
    selection = source_selection(chat_id)
    text = sources.catalogue(REGIONS_CONFIG)
    markup = None
    if selection:
        region, group = selection
        chain = sources.providers(region, REGIONAL_FILES)
        order = " → ".join(sources.link(source) for source in chain.values())
        text = f"<b>{REGIONS_CONFIG[region]['name']} · група {display_group(group)}</b>\nПорядок перевірки\n{order}\n\n{text}"
        markup = types.InlineKeyboardMarkup()
        markup.add(types.InlineKeyboardButton("🔎 Перевірити мою групу", callback_data="check_sources"))
    else:
        text += "\n\nОберіть область і групу через /start, щоб перевірити свій графік."
    bot.send_message(chat_id, text, parse_mode="HTML", disable_web_page_preview=True, reply_markup=markup)


@bot.callback_query_handler(func=lambda call: call.data == "check_sources")
def check_my_sources(call):
    chat_id = call.message.chat.id
    selection = source_selection(chat_id)
    if not selection:
        return bot.answer_callback_query(call.id, "Оберіть область і групу через /start")
    bot.answer_callback_query(call.id, "Перевіряю графік групи")
    region, group = selection
    if not request_schedule(region, [group], chat_id, lambda: report_sources(chat_id, region, group), "sources"):
        report_sources(chat_id, region, group)


def report_sources(chat_id, region, group):
    chain = sources.providers(region, REGIONAL_FILES)
    try:
        today = datetime.now(KYIV_TZ).date()
        snapshot = {}
        priorities = {}
        for day in (today, today + timedelta(days=1)):
            slots = schedules_cache.get(region, group, day)
            confirmed = schedules_cache.get(region, group, day, confirmed=True)
            if schedules_cache.inactive(region, group, day):
                slots = confirmed = NO_GPV
            snapshot[day] = slots, confirmed is not None and confirmed == slots
            if len(chain) == 1:
                priorities[day] = next(iter(chain))
        if len(chain) > 1:
            with database.connect(DB_FILE) as conn:
                for day, (slots, _) in snapshot.items():
                    if slots is None:
                        continue
                    row = conn.execute("""
                        SELECT priority FROM schedule_sources
                        WHERE region=? AND group_id=? AND day=? AND version=?
                    """, (region, group, day.isoformat(), schedule_version(slots))).fetchone()
                    if row:
                        priorities[day] = row[0]
        text = sources.group_report(REGIONS_CONFIG[region]["name"], display_group(group), chain, snapshot, priorities, today)
        text += "\n\nПеревірка охоплює повноту графіка. Фактична наявність світла може відрізнятися."
    except Exception:
        logger.exception("Помилка перевірки джерел")
        text = "Не вдалося перевірити графік. Спробуйте пізніше."
    bot.send_message(chat_id, text, parse_mode="HTML", disable_web_page_preview=True)


@bot.message_handler(commands=['start'])
def send_welcome(message):
    try:
        user_id = message.chat.id
        db_update_user_activity(user_id, message.from_user.username)
        user_data = db_get_user(user_id)
        
        if user_data and user_data[1]:
            region, group_id = user_data[0], user_data[1]
            rname = REGIONS_CONFIG.get(region, {}).get('name', region)
            bot.send_message(
                user_id, 
                f"Вітаю! 👋\nВаша область: <b>{rname}</b>\nВаша група: <b>{display_group(group_id)}</b>\n\nЩоб змінити дані, натисніть <b>⚙️ Налаштування</b>.\n/sources - джерела й перевірка графіка.",
                reply_markup=main_menu_kb(), 
                parse_mode="HTML"
            )
        else: 
            bot.send_message(
                user_id, 
                "👋 Вітаю!\n/sources - джерела графіків\n\nОберіть <b>область</b>",
                reply_markup=region_kb(), 
                parse_mode="HTML"
            )
    except Exception as e: 
        logger.error(f"Start error: {e}")

@bot.callback_query_handler(func=lambda call: call.data.startswith('set_region_'))
def callback_set_region(call):
    try:
        region = call.data.replace('set_region_', '')
        if region not in REGIONS_CONFIG:
            return bot.answer_callback_query(call.id, "Оберіть область ще раз")
        db_set_region(call.message.chat.id, region, call.from_user.username)
        rname = REGIONS_CONFIG.get(region, {}).get('name', region)
        
        bot.answer_callback_query(call.id, f"Обрано: {rname}")
        hint = TERNOPIL_SOUTH_HINT if region == "ternopil" else ""
        bot.send_message(
            call.message.chat.id, 
            f"✅ Область: <b>{rname}</b>\n\nОберіть <b>групу</b>{hint}",
            reply_markup=groups_kb(region), 
            parse_mode="HTML"
        )
    except Exception:
        logger.exception("Помилка вибору області")

@bot.callback_query_handler(func=lambda call: call.data.startswith('set_group_'))
def callback_set_group(call):
    try:
        group_id = call.data.replace('set_group_', '')
        user_id = call.message.chat.id
        user_data = db_get_user(user_id)
        if not user_data or group_id not in get_groups_for_region(user_data[0]):
            return bot.answer_callback_query(call.id, "Оберіть актуальну групу в налаштуваннях")
        region = user_data[0]
        db_set_group(user_id, group_id, call.from_user.username)
        rname = REGIONS_CONFIG.get(region, {}).get('name', "ternopil")
        
        bot.answer_callback_query(call.id, "Групу збережено!")
        bot.send_message(
            user_id, 
            f"✅ Область: <b>{rname}</b>\nГрупа: <b>{display_group(group_id)}</b>", 
            reply_markup=main_menu_kb(), 
            parse_mode="HTML"
        )
        if user_data[2]:
            request_schedule(region, [group_id])
    except Exception:
        logger.exception("Помилка вибору групи")

@bot.callback_query_handler(func=lambda call: call.data.startswith('show_tomorrow_'))
def callback_show_tomorrow(call):
    try:
        user_id = call.message.chat.id
        udata = db_get_user(user_id)
        if not udata or not udata[1]:
            return bot.answer_callback_query(call.id, "Спочатку оберіть групу")
        region = udata[0]
        requested = call.data.removeprefix("show_tomorrow_")
        group_id = requested if requested in supported_groups(region) else udata[1]
        bot.answer_callback_query(call.id)
        if not request_schedule(region, [group_id], user_id, lambda: show_tomorrow(user_id, region, group_id), f"tomorrow_{group_id}"):
            show_tomorrow(user_id, region, group_id)
    except Exception:
        logger.exception("Помилка запиту графіка на завтра")


def show_tomorrow(user_id, region, group_id):
    try:
        cached = get_cached_schedule(region, group_id, refresh=False)
        if group_id not in get_groups_for_region(region) and not (cached and (cached["today"] or cached["tomorrow"])):
            return bot.send_message(user_id, "Для збереженої групи немає даних. Оберіть свою групу:",
                                    reply_markup=groups_kb(region))

        if cached and cached.get("tomorrow") == {}:
            return bot.send_message(user_id, "Екстрені відключення. Графік на завтра недоступний.")
        if cached and cached.get('tomorrow'):
            text = format_schedule_list(cached['tomorrow'], region)
            rname = REGIONS_CONFIG.get(region, {}).get('name', region)
            bot.send_message(
                user_id,
                f"📅 <b>Графік на завтра ({cached['tomorrow_date']}):</b>\n<i>{rname}, Група {display_group(group_id)}</i>\n\n{text}",
                parse_mode="HTML"
            )
        else: 
            bot.send_message(user_id, "Графіка на завтра ще немає")
    except Exception:
        logger.exception("Помилка показу графіка на завтра")


@bot.callback_query_handler(func=lambda call: call.data.startswith('show_group_'))
def callback_show_group(call):
    try:
        user_id = call.message.chat.id
        udata = db_get_user(user_id)
        region = udata[0] if udata and udata[0] in REGIONS_CONFIG else "ternopil"
        group_id = call.data.removeprefix("show_group_")
        if group_id not in supported_groups(region):
            return bot.answer_callback_query(call.id, "Оберіть актуальну групу в налаштуваннях")
        bot.answer_callback_query(call.id)
        if not request_schedule(region, [group_id], user_id, lambda: show_group_schedule(user_id, region, group_id), f"show_group_{group_id}"):
            show_group_schedule(user_id, region, group_id)
    except Exception:
        logger.exception("Помилка запиту графіка групи")


def show_group_schedule(user_id, region, group_id):
    try:
        cached = get_cached_schedule(region, group_id, refresh=False)
        rname = REGIONS_CONFIG.get(region, {}).get('name', region)

        if cached and cached.get("inactive"):
            return bot.send_message(user_id, NO_GPV)
        if cached and cached.get("today") == {}:
            markup = None
            if cached.get("tomorrow"):
                markup = types.InlineKeyboardMarkup()
                markup.add(types.InlineKeyboardButton(f"➡️ Графік на завтра ({cached['tomorrow_date']})", callback_data=f"show_tomorrow_{group_id}"))
            return bot.send_message(user_id, "🚨 Діють екстрені відключення. Плановий графік не діє.",
                                    reply_markup=markup)
        if cached and cached.get('today'):
            markup = types.InlineKeyboardMarkup()
            if cached.get('tomorrow'):
                markup.add(types.InlineKeyboardButton(f"➡️ Графік на завтра ({cached['tomorrow_date']})", callback_data=f"show_tomorrow_{group_id}"))
            text = format_schedule_list(cached['today'], region)
            bot.send_message(
                user_id,
                f"📅 <b>Графік на сьогодні ({cached['today_date']}):</b>\n<i>{rname}, Група {display_group(group_id)}</i>\n\n{text}",
                parse_mode="HTML",
                reply_markup=markup if cached.get('tomorrow') else None
            )
        elif cached and cached.get('tomorrow'):
            markup = types.InlineKeyboardMarkup()
            markup.add(types.InlineKeyboardButton(f"➡️ Графік на завтра ({cached['tomorrow_date']})", callback_data=f"show_tomorrow_{group_id}"))
            bot.send_message(
                user_id,
                f"<i>{rname}, Група {display_group(group_id)}</i>\n\n⏳ Графіка на сьогодні поки немає. На завтра вже є.",
                parse_mode="HTML",
                reply_markup=markup
            )
        else:
            bot.send_message(user_id, missing_schedule(region, group_id, datetime.now(KYIV_TZ).date()))
    except Exception:
        logger.exception("Помилка показу графіка групи")


@bot.message_handler(func=lambda message: message.text == "📅 Отримати графік")
def send_schedule(message, ready=False):
    try:
        user_id = message.chat.id
        if not ready:
            db_update_user_activity(user_id, message.from_user.username)
        
        udata = db_get_user(user_id)
        if not udata or not udata[1]: 
            return bot.send_message(user_id, "Спочатку натисніть /start")
            
        region, group_id = udata[0], udata[1]
        south = south_twin(region, group_id)
        needed = [group_id, south] if south else [group_id]
        if not ready and request_schedule(region, needed, user_id, lambda: send_schedule(message, ready=True), "send_schedule"):
            return bot.send_chat_action(user_id, "typing")
        cached = get_cached_schedule(region, group_id, refresh=False)
        if group_id not in get_groups_for_region(region) and not (cached and (cached["today"] or cached["tomorrow"])):
            return bot.send_message(user_id, "Для збереженої групи немає даних. Оберіть свою групу:",
                                    reply_markup=groups_kb(region))
        rname = REGIONS_CONFIG.get(region, {}).get('name', region)

        if cached and cached.get("inactive"):
            return bot.send_message(user_id, NO_GPV)
        if cached and cached.get("today") == {}:
            markup = None
            if cached.get("tomorrow"):
                markup = types.InlineKeyboardMarkup()
                markup.add(types.InlineKeyboardButton("Графік на завтра", callback_data=f"show_tomorrow_{group_id}"))
            return bot.send_message(user_id, "🚨 Діють екстрені відключення. Плановий графік не діє.",
                                    reply_markup=markup)
        if cached and cached.get('today'):
            markup = types.InlineKeyboardMarkup()
            if cached.get('tomorrow'): 
                markup.add(types.InlineKeyboardButton(f"➡️ Графік на завтра ({cached['tomorrow_date']})", callback_data=f"show_tomorrow_{group_id}"))
            if south:
                today_date = datetime.fromisoformat(cached["today_date"]).date()
                south_today = schedules_cache.get(region, south, today_date)
                if south_today and south_today != cached["today"]:
                    markup.add(types.InlineKeyboardButton(f"Показати для {display_group(south)}?", callback_data=f"show_group_{south}"))
                
            text = format_schedule_list(cached['today'], region)
            bot.send_message(
                user_id, 
                f"📅 <b>Графік на сьогодні ({cached['today_date']}):</b>\n<i>{rname}, Група {display_group(group_id)}</i>\n\n{text}",
                parse_mode="HTML", 
                reply_markup=markup if markup.keyboard else None
            )
        elif cached and cached.get('tomorrow'):
            markup = types.InlineKeyboardMarkup()
            markup.add(types.InlineKeyboardButton(f"➡️ Графік на завтра ({cached['tomorrow_date']})", callback_data=f"show_tomorrow_{group_id}"))
            if south:
                today_date = datetime.fromisoformat(cached["today_date"]).date()
                tomorrow_date = datetime.fromisoformat(cached["tomorrow_date"]).date()
                south_today = schedules_cache.get(region, south, today_date)
                south_tomorrow = schedules_cache.get(region, south, tomorrow_date)
                if south_today or (south_tomorrow and south_tomorrow != cached["tomorrow"]):
                    markup.add(types.InlineKeyboardButton(f"Показати для {display_group(south)}?", callback_data=f"show_group_{south}"))
            bot.send_message(
                user_id, 
                f"<i>{rname}, Група {display_group(group_id)}</i>\n\n⏳ Графіка на сьогодні поки немає. На завтра вже є.",
                parse_mode="HTML", 
                reply_markup=markup
            )
        else: 
            bot.send_message(user_id, missing_schedule(region, group_id, datetime.now(KYIV_TZ).date()))
    except Exception as e: 
        logger.error(f"Send schedule error: {e}")

@bot.message_handler(func=lambda message: message.text == "💡 Стан")
def send_status(message, ready=False):
    try:
        user_id = message.chat.id
        if not ready:
            db_update_user_activity(user_id, message.from_user.username)
        
        udata = db_get_user(user_id)
        if not udata or not udata[1]: 
            return bot.send_message(user_id, "Спочатку оберіть групу через /start")
            
        region, group_id = udata[0], udata[1]
        if not ready and request_schedule(region, [group_id], user_id, lambda: send_status(message, ready=True), "send_status"):
            return bot.send_chat_action(user_id, "typing")
        cached = get_cached_schedule(region, group_id, refresh=False)
        if group_id not in get_groups_for_region(region) and not (cached and (cached["today"] or cached["tomorrow"])):
            return bot.send_message(user_id, "Для збереженої групи немає даних. Оберіть свою групу:",
                                    reply_markup=groups_kb(region))
        
        if cached and cached.get("inactive"):
            return bot.send_message(user_id, NO_GPV)
        if cached and cached.get("today") == {}:
            return bot.send_message(user_id, "🚨 Діють екстрені відключення. Плановий графік не діє.")
        if cached and cached.get('today'): 
            days = {datetime.fromisoformat(cached[k + "_date"]).date(): cached[k]
                    for k in ("today", "tomorrow")}
            text = current_status(days, datetime.now(KYIV_TZ))
            rname = REGIONS_CONFIG.get(region, {}).get('name', region)
            bot.send_message(
                user_id, 
                f"<i>{rname}, Група {display_group(group_id)}</i>\n\n{text}", 
                parse_mode="HTML"
            )
        else: 
            bot.send_message(user_id, missing_schedule(region, group_id, datetime.now(KYIV_TZ).date()))
    except Exception:
        logger.exception("Помилка відображення стану")

@bot.message_handler(func=lambda message: message.text == "📊 Загальний графік")
def send_chart(message, ready=False):
    try:
        user_id = message.chat.id
        if not ready:
            db_update_user_activity(user_id, message.from_user.username)
        
        udata = db_get_user(user_id)
        if not udata or not udata[0]: 
            return bot.send_message(user_id, "Спочатку натисніть /start")
        
        region = udata[0]
        groups = get_groups_for_region(region)
        if not groups: 
            return bot.send_message(user_id, "❌ Немає груп для цієї області.")
        
        if not ready and request_schedule(region, groups, user_id, lambda: send_chart(message, ready=True), "send_chart"):
            return bot.send_chat_action(user_id, "typing")
        today = datetime.now(KYIV_TZ).date()
        for day in (today, today + timedelta(days=1)):
            schedules = {g: schedules_cache.get(region, g, day) for g in groups}
            if any(schedules.values()):
                break
        else:
            if all(schedules_cache.inactive(region, g, today) for g in groups):
                return bot.send_message(user_id, NO_GPV)
            if schedules_cache.get(region, udata[1], today) == {}:
                return bot.send_message(user_id, "🚨 Діють екстрені відключення. Плановий графік не діє.")
            return bot.send_message(user_id, missing_schedule(region, udata[1], today))

        label = "сьогодні" if day == today else "завтра"
        buf = generate_general_schedule_chart(region, day, schedules)
        rname = REGIONS_CONFIG.get(region, {}).get('name', region)
        photo_kwargs = {
            "caption": f"📊 <b>Загальний графік на {label}</b>\n{rname} | {day}",
            "parse_mode": "HTML",
        }
        if day == today:
            tomorrow = today + timedelta(days=1)
            if any(schedules_cache.get(region, g, tomorrow) for g in groups):
                markup = types.InlineKeyboardMarkup()
                markup.add(types.InlineKeyboardButton(
                    f"➡️ Загальний графік на завтра ({tomorrow.isoformat()})",
                    callback_data="show_chart_tomorrow",
                ))
                photo_kwargs["reply_markup"] = markup
        bot.send_photo(user_id, buf, **photo_kwargs)
    except Exception as e:
        logger.error(f"Chart error: {e}")
        bot.send_message(message.chat.id, "❌ Не вдалося створити графік.")


@bot.callback_query_handler(func=lambda call: call.data == "show_chart_tomorrow")
def callback_show_chart_tomorrow(call):
    try:
        user_id = call.message.chat.id
        udata = db_get_user(user_id)
        if not udata or not udata[0]:
            return bot.answer_callback_query(call.id, "Спочатку натисніть /start")
        region = udata[0]
        groups = get_groups_for_region(region)
        if not groups:
            return bot.answer_callback_query(call.id, "Немає груп для цієї області.")
        bot.answer_callback_query(call.id)
        if not request_schedule(region, groups, user_id, lambda: show_chart_tomorrow(user_id, region), "chart_tomorrow"):
            show_chart_tomorrow(user_id, region)
    except Exception:
        logger.exception("Помилка запиту загального графіка на завтра")


def show_chart_tomorrow(user_id, region):
    try:
        groups = get_groups_for_region(region)
        tomorrow = datetime.now(KYIV_TZ).date() + timedelta(days=1)
        schedules = {g: schedules_cache.get(region, g, tomorrow) for g in groups}
        if not any(schedules.values()):
            if all(schedules_cache.inactive(region, g, tomorrow) for g in groups):
                return bot.send_message(user_id, NO_GPV)
            if any(v == {} for v in schedules.values()):
                return bot.send_message(user_id, "Екстрені відключення. Загальний графік на завтра недоступний.")
            return bot.send_message(user_id, "Графіка на завтра ще немає")
        buf = generate_general_schedule_chart(region, tomorrow, schedules)
        rname = REGIONS_CONFIG.get(region, {}).get('name', region)
        bot.send_photo(
            user_id,
            buf,
            caption=f"📊 <b>Загальний графік на завтра</b>\n{rname} | {tomorrow}",
            parse_mode="HTML",
        )
    except Exception:
        logger.exception("Помилка створення загального графіка на завтра")

@bot.message_handler(func=lambda message: message.text == "⚙️ Налаштування")
def settings(message):
    try:
        user_id = message.chat.id
        udata = db_get_user(user_id)
        if not udata: 
            return bot.send_message(user_id, "Натисніть /start")
            
        region, group_id, notifications = udata
        rname = REGIONS_CONFIG.get(region, {}).get('name', region)
        notif_status = "Увімкнено ✅" if notifications else "Вимкнено 🔕"
        group_str = display_group(group_id) if group_id else "не обрано"
        
        markup = types.InlineKeyboardMarkup()
        markup.add(types.InlineKeyboardButton(f"Сповіщення: {notif_status}", callback_data="toggle_notif"))
        markup.add(types.InlineKeyboardButton("🔄 Змінити групу", callback_data="change_group"))
        markup.add(types.InlineKeyboardButton("🗺 Змінити область", callback_data="change_region"))
        
        bot.send_message(
            user_id, 
            f"⚙️ <b>Налаштування</b>\n\nОбласть: <b>{rname}</b>\nГрупа: <b>{group_str}</b>\n\nСповіщення про зміни у графіку:", 
            reply_markup=markup, 
            parse_mode="HTML"
        )
    except Exception:
        logger.exception("Помилка показу налаштувань")

@bot.callback_query_handler(func=lambda call: call.data == "change_region")
def change_region_btn(call): 
    bot.send_message(call.message.chat.id, "🗺 Оберіть нову область:", reply_markup=region_kb())
    bot.answer_callback_query(call.id)

@bot.callback_query_handler(func=lambda call: call.data == "change_group")
def change_group_btn(call): 
    user_data = db_get_user(call.message.chat.id)
    region = user_data[0] if user_data else "ternopil"
    hint = TERNOPIL_SOUTH_HINT if region == "ternopil" else ""
    bot.send_message(call.message.chat.id, f"Виберіть нову групу:{hint}", reply_markup=groups_kb(region))
    bot.answer_callback_query(call.id)

@bot.callback_query_handler(func=lambda call: call.data == "toggle_notif")
def toggle_notifications(call):
    ns = db_toggle_notification(call.message.chat.id)
    if ns is None:
        return bot.answer_callback_query(call.id, "Не вдалося зберегти налаштування")
    bot.answer_callback_query(call.id)
    notif_status = "Увімкнено ✅" if ns else "Вимкнено 🔕"
    
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton(f"Сповіщення: {notif_status}", callback_data="toggle_notif"))
    markup.add(types.InlineKeyboardButton("🔄 Змінити групу", callback_data="change_group"))
    markup.add(types.InlineKeyboardButton("🗺 Змінити область", callback_data="change_region"))
    
    try: 
        bot.edit_message_reply_markup(
            call.message.chat.id, 
            call.message.message_id, 
            reply_markup=markup
        )
        if ns:
            user = db_get_user(call.message.chat.id)
            if user and user[1]:
                request_schedule(user[0], [user[1]])
    except Exception:
        logger.exception("Помилка оновлення кнопок сповіщень")


@bot.callback_query_handler(func=lambda call: call.data.startswith("act_"))
def handle_broadcast_action(call):
    actions = {
        "act_schedule": send_schedule,
        "act_status": send_status,
        "act_chart": send_chart,
        "act_settings": settings,
        "act_sources": send_sources,
    }
    handler = actions.get(call.data)
    if not handler:
        return bot.answer_callback_query(call.id)
    bot.answer_callback_query(call.id)
    handler(SimpleNamespace(chat=call.message.chat, from_user=call.from_user))


# Admin commands

BROADCAST_ACTIONS = {
    "change_group": "change_group",
    "change_region": "change_region",
    "check_sources": "check_sources",
    "schedule": "act_schedule",
    "status": "act_status",
    "chart": "act_chart",
    "settings": "act_settings",
    "sources": "act_sources",
}
BUTTON_LINE_RE = re.compile(r"^\s*\[([^|\[\]]+?)\s*\|\s*([^\[\]]+?)\]\s*$")


def parse_message_buttons(raw_text):
    lines = raw_text.splitlines()
    buttons = []
    while lines:
        if not lines[-1].strip():
            lines.pop()
            continue
        match = BUTTON_LINE_RE.match(lines[-1])
        if not match:
            break
        buttons.append((match.group(1).strip(), match.group(2).strip()))
        lines.pop()

    if not buttons:
        return raw_text, None

    body = "\n".join(lines).strip()
    if not body:
        raise ValueError("Додайте текст повідомлення перед кнопками.")

    markup = types.InlineKeyboardMarkup()
    for label, target in reversed(buttons):
        if target.startswith(("https://", "http://", "tg://")):
            if any(ch.isspace() for ch in target) or len(target.split("://", 1)[1]) == 0:
                raise ValueError(f"Некоректне посилання кнопки: {target}")
            markup.add(types.InlineKeyboardButton(label, url=target))
        elif target in BROADCAST_ACTIONS:
            markup.add(types.InlineKeyboardButton(label, callback_data=BROADCAST_ACTIONS[target]))
        elif target.startswith("set_region_") and target.removeprefix("set_region_") in REGIONS_CONFIG:
            markup.add(types.InlineKeyboardButton(label, callback_data=target))
        elif target.startswith("set_group_") and target.removeprefix("set_group_") and len(target.encode("utf-8")) <= 64:
            markup.add(types.InlineKeyboardButton(label, callback_data=target))
        else:
            raise ValueError(f"Невідома дія або посилання кнопки: {target}")
    return body, markup


@bot.message_handler(commands=['msg_id'])
def admin_send_private(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        parts = message.text.split(maxsplit=2)
        if len(parts) < 3:
            bot.reply_to(message, "⚠️ Формат: `/msg_id ID_ЮЗЕРА Текст`", parse_mode="Markdown")
            return
        target_id = int(parts[1])
        try:
            msg_text, markup = parse_message_buttons(parts[2])
        except ValueError as e:
            bot.reply_to(message, f"⚠️ {e}")
            return
        kwargs = {"parse_mode": "HTML"}
        if markup is not None:
            kwargs["reply_markup"] = markup
        bot.send_message(target_id, msg_text, **kwargs)
        bot.reply_to(message, f"✅ Відправлено `{target_id}`", parse_mode="Markdown")
    except Exception as e:
        bot.reply_to(message, f"❌ Помилка: {e}")

@bot.message_handler(commands=['help'])
def send_help(message):
    if message.from_user.id != ADMIN_ID:
        return bot.reply_to(message, "/start - обрати область і групу\n"
                                     "/sources - джерела й перевірка графіка\n"
                                     "/help - список команд")

    help_text = """🤖 <b>Команди адміністратора</b>

/start - обрати область і групу
/stats - статистика користувачів за областями
/analytics - активність і популярні групи
/export_no_username - до 50 користувачів без username
/export_blocked - до 50 користувачів, які заблокували бота
/msg_id [ID] [текст] - написати одному користувачу
/msg_all [текст] - написати активним підписникам з увімкненими сповіщеннями
/msg_region [область] [текст] - написати активним підписникам обраної області
/sources - джерела й перевірка графіка
/help - показати команди

Приклад: <code>/msg_id 123456789 Привіт!</code>

Кнопки в кінці тексту (з нового рядка):
<code>[Текст кнопки | https://...]</code> або <code>[Текст кнопки | дія]</code>
Дії: <code>change_group</code>, <code>change_region</code>, <code>schedule</code>, <code>status</code>, <code>chart</code>, <code>settings</code>, <code>sources</code>, <code>check_sources</code>"""

    bot.reply_to(message, help_text, parse_mode="HTML")

def run_broadcast(message, users, msg_text, reply_markup=None):
    total = len(users)
    if not total:
        logger.info("Розсилка: немає отримувачів")
        return bot.reply_to(message, "Немає отримувачів для розсилки.")

    status = bot.reply_to(message, f"⏳ Розсилка 0/{total} (0%)")
    logger.info("Розсилка 0/%d (0%%)", total)
    last_update = time.monotonic()
    success = blocked = failed = 0
    send_kwargs = {"parse_mode": "HTML"}
    if reply_markup is not None:
        send_kwargs["reply_markup"] = reply_markup

    for done, (user_id, _, _) in enumerate(users, 1):
        try:
            bot.send_message(user_id, msg_text, **send_kwargs)
            success += 1
            time.sleep(1.05)
        except Exception as e:
            if getattr(e, "error_code", None) == 403:
                blocked += 1
                with database.write(DB_FILE) as conn:
                    conn.execute("UPDATE users SET is_active=0 WHERE user_id=?", (user_id,))
            else:
                failed += 1
                logger.warning("Помилка розсилки: %s", type(e).__name__)

        if done < total and time.monotonic() - last_update < 5:
            continue
        percent = 100 if done == total else min(99, round(done * 100 / total))
        progress = f"{done}/{total} ({percent}%)"
        logger.info("Розсилка %s | отримали %d, заблокували %d, помилки %d",
                    progress, success, blocked, failed)
        text = f"⏳ Розсилка {progress}"
        if done == total:
            text = (f"🏁 Розсилку завершено! {progress}\n"
                    f"✅ Отримали: {success}\n💀 Заблокували: {blocked}\n⚠️ Помилки: {failed}")
        try:
            bot.edit_message_text(text, chat_id=message.chat.id, message_id=status.message_id)
        except Exception as exc:
            logger.warning("Не вдалося оновити прогрес розсилки: %s", type(exc).__name__)
            if done == total:
                bot.send_message(message.chat.id, text)
        last_update = time.monotonic()


@bot.message_handler(commands=['msg_all'])
def admin_send_broadcast(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        parts = message.text.split(maxsplit=1)
        if len(parts) < 2:
            bot.reply_to(message, "⚠️ Формат: `/msg_all Текст`", parse_mode="Markdown")
            return
        try:
            msg_text, markup = parse_message_buttons(parts[1])
        except ValueError as e:
            bot.reply_to(message, f"⚠️ {e}")
            return
        run_broadcast(message, db_get_all_users_with_groups(), msg_text, reply_markup=markup)
    except Exception as e:
        logger.error("Розсилку перервано: %s", type(e).__name__)
        bot.reply_to(message, f"❌ Помилка: {e}")


@bot.message_handler(commands=['msg_region'])
def admin_send_region_broadcast(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        parts = message.text.split(maxsplit=2)
        if len(parts) < 3:
            bot.reply_to(message, "⚠️ Формат: `/msg_region ОБЛАСТЬ Текст`\nПриклад: `/msg_region ternopil Текст`", parse_mode="Markdown")
            return
        region, raw_text = parts[1], parts[2]
        if region not in REGIONS_CONFIG:
            bot.reply_to(message, f"⚠️ Невідома область `{region}`.", parse_mode="Markdown")
            return
        try:
            msg_text, markup = parse_message_buttons(raw_text)
        except ValueError as e:
            bot.reply_to(message, f"⚠️ {e}")
            return
        users = [u for u in db_get_all_users_with_groups() if u[1] == region]
        run_broadcast(message, users, msg_text, reply_markup=markup)
    except Exception as e:
        logger.error("Розсилку перервано: %s", type(e).__name__)
        bot.reply_to(message, f"❌ Помилка: {e}")


@bot.message_handler(commands=['stats'])
def admin_stats(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        with database.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            total = cursor.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            stats_lines = [f"📊 <b>Статистика</b>\n\nВсього користувачів: {total}\n"]
            
            for region_key, config in sorted(REGIONS_CONFIG.items(), key=lambda x: x[1]['name']):
                count = cursor.execute(
                    "SELECT COUNT(*) FROM users WHERE region=?", (region_key,)
                ).fetchone()[0]
                if count > 0:
                    stats_lines.append(f"{config['name']}: {count}")
            
            no_group = cursor.execute(
                "SELECT COUNT(*) FROM users WHERE group_id IS NULL"
            ).fetchone()[0]
            stats_lines.append(f"\n❓ Без групи: {no_group}")
            
        bot.reply_to(message, "\n".join(stats_lines), parse_mode="HTML")
    except Exception as e:
        bot.reply_to(message, f"❌ {e}")

@bot.message_handler(commands=['analytics'])
def admin_analytics(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        with database.connect(DB_FILE) as conn:
            cursor = conn.cursor()

            total = cursor.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            active = cursor.execute("SELECT COUNT(*) FROM users WHERE is_active = 1").fetchone()[0]
            blocked = cursor.execute("SELECT COUNT(*) FROM users WHERE is_active = 0").fetchone()[0]
            with_username = cursor.execute("SELECT COUNT(*) FROM users WHERE username IS NOT NULL").fetchone()[0]
            without_username = cursor.execute("SELECT COUNT(*) FROM users WHERE username IS NULL").fetchone()[0]

            now = datetime.now(KYIV_TZ)
            
            day_ago = (now - timedelta(days=1)).isoformat()
            active_24h = cursor.execute(
                "SELECT COUNT(*) FROM users WHERE last_activity >= ? AND is_active = 1",
                (day_ago,)
            ).fetchone()[0]
            
            week_ago = (now - timedelta(days=7)).isoformat()
            active_7d = cursor.execute(
                "SELECT COUNT(*) FROM users WHERE last_activity >= ? AND is_active = 1",
                (week_ago,)
            ).fetchone()[0]
            
            month_ago = (now - timedelta(days=30)).isoformat()
            active_30d = cursor.execute(
                "SELECT COUNT(*) FROM users WHERE last_activity >= ? AND is_active = 1",
                (month_ago,)
            ).fetchone()[0]

            top_regions = cursor.execute('''
                SELECT region, COUNT(*) as cnt 
                FROM users 
                WHERE last_activity >= ? AND is_active = 1
                GROUP BY region 
                ORDER BY cnt DESC 
                LIMIT 5
            ''', (week_ago,)).fetchall()

            top_groups = cursor.execute('''
                SELECT group_id, COUNT(*) as cnt 
                FROM users 
                WHERE group_id IS NOT NULL AND is_active = 1
                GROUP BY group_id 
                ORDER BY cnt DESC 
                LIMIT 5
            ''').fetchall()

            recent_users = cursor.execute('''
                SELECT user_id, username, region, group_id, last_activity 
                FROM users 
                ORDER BY last_activity DESC 
                LIMIT 10
            ''').fetchall()

            msg = f"""📈 <b>Детальна аналітика</b>

👥 <b>Загальна статистика:</b>
• Всього користувачів: {total}
• ✅ Активні (не заблокували): {active} ({active*100//total if total > 0 else 0}%)
• 🚫 Заблокували бота: {blocked} ({blocked*100//total if total > 0 else 0}%)
• 📝 З username: {with_username} ({with_username*100//total if total > 0 else 0}%)
• ❓ Без username: {without_username}

⏰ <b>Активність:</b>
• За останні 24 год: {active_24h}
• За останні 7 днів: {active_7d}
• За останні 30 днів: {active_30d}

🏆 <b>Топ-5 областей (7 днів):</b>"""
            
            for region, cnt in top_regions:
                region_name = REGIONS_CONFIG.get(region, {}).get('name', region)
                msg += f"\n• {region_name}: {cnt}"
            
            msg += "\n\n🔢 <b>Топ-5 груп:</b>"
            for group, cnt in top_groups:
                msg += f"\n• Група {display_group(group)}: {cnt}"
            
            msg += "\n\n👤 <b>Останні 10 користувачів:</b>"
            for uid, uname, reg, grp, last_act in recent_users:
                username_str = f"@{uname}" if uname else "без username"
                region_name = REGIONS_CONFIG.get(reg, {}).get('name', reg) if reg else "?"
                group_str = display_group(grp) if grp else "?"

                try:
                    last_time = datetime.fromisoformat(last_act) if last_act else None
                    if last_time:
                        time_ago = now - last_time
                        if time_ago.days > 0:
                            time_str = f"{time_ago.days}д"
                        elif time_ago.seconds // 3600 > 0:
                            time_str = f"{time_ago.seconds // 3600}г"
                        else:
                            time_str = f"{time_ago.seconds // 60}хв"
                    else:
                        time_str = "?"
                except (ValueError, TypeError):
                    time_str = "?"
                
                msg += f"\n• {uid} ({username_str}) - {region_name} гр.{group_str} [{time_str}]"
            
        bot.reply_to(message, msg, parse_mode="HTML")
    except Exception as e:
        logger.error(f"Analytics error: {e}")
        bot.reply_to(message, f"❌ Помилка: {e}")

@bot.message_handler(commands=['export_no_username'])
def export_no_username(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        with database.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            
            users = cursor.execute('''
                SELECT user_id, region, group_id, last_activity, is_active
                FROM users 
                WHERE username IS NULL
                ORDER BY last_activity DESC
            ''').fetchall()
            
            if not users:
                bot.reply_to(message, "✅ Всі користувачі мають username!")
                return
            
            msg = f"📋 <b>Користувачі без username: {len(users)}</b>\n\n"
            
            for uid, reg, grp, last_act, is_active in users[:50]:
                status = "✅" if is_active else "🚫"
                region_name = REGIONS_CONFIG.get(reg, {}).get('name', reg) if reg else "?"
                group_str = display_group(grp) if grp else "?"
                
                try:
                    last_time = datetime.fromisoformat(last_act) if last_act else None
                    if last_time:
                        time_str = last_time.strftime("%d.%m %H:%M")
                    else:
                        time_str = "немає"
                except (ValueError, TypeError):
                    time_str = "?"
                
                msg += f"{status} <code>{uid}</code> | {region_name} {group_str} | {time_str}\n"
            
            if len(users) > 50:
                msg += f"\n... та ще {len(users) - 50} користувачів"
            
        bot.reply_to(message, msg, parse_mode="HTML")
    except Exception as e:
        bot.reply_to(message, f"❌ {e}")

@bot.message_handler(commands=['export_blocked'])
def export_blocked(message):
    if message.from_user.id != ADMIN_ID:
        return
    try:
        with database.connect(DB_FILE) as conn:
            cursor = conn.cursor()
            
            users = cursor.execute('''
                SELECT user_id, username, region, group_id, last_activity
                FROM users 
                WHERE is_active = 0
                ORDER BY last_activity DESC
            ''').fetchall()
            
            if not users:
                bot.reply_to(message, "✅ Немає заблокованих користувачів!")
                return
            
            msg = f"🚫 <b>Заблоковані користувачі: {len(users)}</b>\n\n"
            
            for uid, uname, reg, grp, last_act in users[:50]:
                username_str = f"@{uname}" if uname else "немає"
                region_name = REGIONS_CONFIG.get(reg, {}).get('name', reg) if reg else "?"
                group_str = display_group(grp) if grp else "?"
                
                try:
                    last_time = datetime.fromisoformat(last_act) if last_act else None
                    if last_time:
                        time_str = last_time.strftime("%d.%m")
                    else:
                        time_str = "?"
                except (ValueError, TypeError):
                    time_str = "?"
                
                msg += f"<code>{uid}</code> ({username_str}) | {region_name} {group_str} | {time_str}\n"
            
            if len(users) > 50:
                msg += f"\n... та ще {len(users) - 50} користувачів"
            
        bot.reply_to(message, msg, parse_mode="HTML")
    except Exception as e:
        bot.reply_to(message, f"❌ Помилка: {e}")

# Background scheduler

def notify_schedule(conn, region, group, users, day, today, slots, baseline=None):
    # Compare by date to avoid duplicate alerts at midnight.
    key = region, group, day.isoformat()
    versions = dict(conn.execute(
        "SELECT user_id, version FROM schedule_versions WHERE region=? AND group_id=? AND day=?", key
    ))
    version = schedule_version(slots)
    save = """INSERT OR REPLACE INTO schedule_versions
              (region, group_id, day, user_id, version) VALUES (?, ?, ?, ?, ?)"""
    if day == today:
        initial = json.dumps(baseline, sort_keys=True, separators=(",", ":")) if baseline else version
        new_users = [uid for uid in users if uid not in versions]
        if new_users:
            conn.executemany(save, [(*key, uid, initial) for uid in new_users])
            versions.update(dict.fromkeys(new_users, initial))

    conn.execute("DELETE FROM outbox WHERE region=? AND group_id=? AND day=? AND event_time=0 AND version!=?",
                 (*key, version))
    label = "сьогодні" if day == today else "завтра"
    body = None
    for uid in users:
        if versions.get(uid) == version:
            continue
        if datetime.now(KYIV_TZ).date() != today:
            return
        if body is None:
            body = f"<i>{REGIONS_CONFIG[region]['name']}, група {display_group(group)}</i>\n\n{format_schedule_list(slots, region)}"
        if uid in versions:
            title = f"⚠️ <b>Оновлено графік на {label} ({day})</b>"
        else:
            title = f"📅 <b>З’явився графік на завтра ({day})</b>"
        delivery.enqueue(conn, uid, region, group, day.isoformat(), 0, version, f"{title}\n{body}", today)


def refresh_subscriptions(region, groups, today):
    previous = {g: schedules_cache.get(region, g, today) for g in groups}
    schedules_cache.refresh(region, groups, today, load_schedules, force=True)
    for day in (today, today + timedelta(days=1)):
        for group, users in groups.items():
            if datetime.now(KYIV_TZ).date() != today:
                return
            slots = schedules_cache.get(region, group, day, confirmed=True)
            if slots:
                with database.write(DB_FILE) as conn:
                    notify_schedule(conn, region, group, users, day, today, slots, previous[group])


def update_all_schedules():
    today = datetime.now(KYIV_TZ).date()
    subscriptions = defaultdict(lambda: defaultdict(list))
    for uid, region, group in db_get_all_users_with_groups():
        if region in REGIONS_CONFIG and group in supported_groups(region):
            subscriptions[region][group].append(uid)
    with database.write(DB_FILE) as conn:
        conn.execute("DELETE FROM schedule_versions WHERE day < ?", (today.isoformat(),))
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        tasks = [pool.submit(refresh_subscriptions, r, groups, today)
                 for r, groups in subscriptions.items()]
        for task in tasks:
            try:
                task.result()
            except Exception:
                logger.exception("Не вдалося оновити графіки регіону")


def check_upcoming_changes():
    now = datetime.now(KYIV_TZ)
    # Retry while the cache loads.
    if now.minute % 30 > 2:
        return
    today = now.date()
    messages = {}
    with database.write(DB_FILE) as conn:
        conn.execute("DELETE FROM sent_alerts WHERE event_time <= ?", (int(now.timestamp()),))
        sent = set(conn.execute("SELECT user_id, region, group_id, event_time FROM sent_alerts"))
    pending = []
    for uid, region, group in db_get_all_users_with_groups():
        key = region, group
        if key not in messages:
            messages[key] = current_reminder(region, group, now)
        alert = messages[key]
        if alert and (uid, region, group, alert[0]) not in sent:
            pending.append((uid, region, group, alert[0], alert[1]))
    if pending:
        with database.write(DB_FILE) as conn:
            for uid, region, group, event_time, text in pending:
                delivery.enqueue(conn, uid, region, group, today.isoformat(), event_time, "", text, today)


def current_reminder(region, group, now):
    today = now.date()
    days = {day: schedules_cache.get(region, group, day, confirmed=True)
            for day in (today, today + timedelta(days=1))}
    return upcoming_alert(days, now)


def deliver_messages():
    delivery.deliver(DB_FILE, bot, lambda: datetime.now(KYIV_TZ), current_reminder)


def run_periodically(job, interval):
    while True:
        started = time.monotonic()
        try:
            job()
        except Exception:
            logger.exception("Помилка фонового завдання %s", job.__name__)
        time.sleep(max(1, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    init_db()
    for job, interval in ((update_all_schedules, REFRESH_SECONDS), (check_upcoming_changes, 15), (deliver_messages, 1)):
        threading.Thread(target=run_periodically, args=(job, interval), daemon=True).start()
    
    while True:
        try: 
            bot.infinity_polling(timeout=10, long_polling_timeout=5)
        except Exception as e:
            logger.critical("Збій бота (%s), повторний запуск", type(e).__name__)
            time.sleep(8)
