import json
import logging
import os
import tempfile
import time
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

import requests

from schedules import NO_GPV, SLOTS, parse_ternopil

logger = logging.getLogger(__name__)
API_ROOT = "https://api-poweron.toe.com.ua/api/"
API_BASE = API_ROOT + "a_gpv_g"
CACHE = Path(__file__).with_name(".env.toe.json")
SOUTH_GROUPS = ("1.1#Пд", "3.1#Пд", "4.2#Пд", "6.1#Пд", "6.2#Пд")
ADDRESSES = {
    "1.1": ("Шумськ (Шумська ОТГ)",),
    "1.2": ("Білозірка (Лановецька ОТГ)",),
    "2.1": ("Кременець (Кременецька ОТГ)",),
    "2.2": ("Збараж (Збаразька ОТГ)",),
    "3.1": ("Козова (Козівська ОТГ)",),
    "3.2": ("Бучач (Бучацька ОТГ)",),
    "4.1": ("Тернопіль (Тернопільська ОТГ)", "Овочева"),
    "4.2": ("Тернопіль (Тернопільська ОТГ)", "Бродівська", "44"),
    "5.1": ("Підволочиськ (Підволочиська ОТГ)", "Морозенка"),
    "5.2": ("Підгайці (Підгаєцька ОТГ)",),
    "6.1": ("Скалат (Скалатська ОТГ)",),
    "6.2": ("Залізці (Залозецька ОТГ)",),
    "1.1#Пд": ("Мельниця-Подільська (Мельнице-Подільська ОТГ)",),
    "3.1#Пд": ("Хоростків (Хоростківська ОТГ)",),
    "4.2#Пд": ("Золотники (Золотниківська ОТГ)",),
    "6.1#Пд": ("Чортків (Чортківська ОТГ)",),
    "6.2#Пд": ("Заліщики (Заліщицька ОТГ)",),
}


def load_saved():
    if not CACHE.exists():
        return {}
    try:
        saved = json.loads(CACHE.read_text(encoding="utf-8"))
        return {g: v for g, v in saved.items() if g in ADDRESSES and isinstance(v, dict)
                and all(isinstance(v.get(k), str) and v[k] for k in ("time", "key"))}
    except (OSError, ValueError, AttributeError):
        logger.warning("ТОЕ: не вдалося прочитати збережені параметри")
        return {}


def save_updates(updates):
    saved = load_saved()
    saved.update(updates)
    with tempfile.NamedTemporaryFile(mode="w", dir=CACHE.parent, prefix=".env.toe.", delete=False) as f:
        tmp = Path(f.name)
        try:
            json.dump(saved, f)
            f.flush()
            os.fsync(f.fileno())
        except OSError:
            tmp.unlink(missing_ok=True)
            raise
    try:
        os.replace(tmp, CACHE)
    finally:
        tmp.unlink(missing_ok=True)


def parse_response(payload, group, today):
    items = payload["hydra:member"]
    if (payload.get("@context") == "/api/contexts/ActualGpvGraph"
            and payload.get("hydra:totalItems") == 0 and items in (None, [])):
        return {today: NO_GPV, today + timedelta(days=1): None}
    return parse_ternopil(items, group, today)


def directory(path, params):
    response = requests.get(API_ROOT + path, params=params, timeout=(3, 5), allow_redirects=False)
    response.raise_for_status()
    return response.json()


def lookup(group, cities):
    city, *address = ADDRESSES[group]
    city_id, = [row["id"] for row in cities if row.get("otg")
                and f"{row['name']} ({row['otg']['name']} ОТГ)" == city]
    params = {"cityId": city_id}
    if address:
        streets = directory("pw_streets", {"pagination": "false", "city.id": city_id})["hydra:member"]
        street_id, = [row["id"] for row in streets if row["name"].removeprefix("вул. ") == address[0]]
        params["streetId"] = street_id
        if len(address) > 1:
            params["buildingNames"] = address[1]

    rows = directory("pw-accounts/building-groups", params)["buildingGroups"]
    if {row["chergGpv"] for row in rows} != {group}:
        return None

    # The TOE form encodes the same address in two formats.
    path = "/".join(map(str, params.values()))
    return {"time": path.replace("/", ""), "key": b64encode(path.encode()).decode()}


def refresh(groups, today, verify):
    cities = directory("pw_cities", {"pagination": "false", "otg.id": ""})["hydra:member"]

    def resolve(group):
        try:
            creds = lookup(group, cities)
            if not creds:
                logger.warning("ТОЕ: адреса не підтвердила групу %s", group)
                return None
            days = verify(group, today, creds)
            if days and all(slots is None or slots == NO_GPV or set(slots) == set(SLOTS)
                            for slots in days.values()) and any(days.values()):
                return creds, days
            logger.warning("ТОЕ: не підтверджено графік групи %s", group)
        except (requests.RequestException, KeyError, ValueError, TypeError, AttributeError) as exc:
            logger.warning("ТОЕ: пошук групи %s не вдався (%s)", group, type(exc).__name__)
        return None

    with ThreadPoolExecutor(max_workers=4) as pool:
        return {g: result for g, result in zip(groups, pool.map(resolve, groups), strict=True) if result}


class RefreshPolicy:
    def __init__(self):
        self.failures = {}
        self.next_attempt = {}

    def due(self, group, days, missing_key):
        if days is None:
            return False
        if days:
            self.failures.pop(group, None)
            return False
        count = self.failures.get(group, 0) + 1
        self.failures[group] = count
        now = time.monotonic()
        if (missing_key or count >= 2) and now >= self.next_attempt.get(group, 0):
            self.next_attempt[group] = now + (300 if missing_key else 3600)
            return True
        return False
