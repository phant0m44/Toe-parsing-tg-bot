import logging
import re
from datetime import timedelta
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

from schedules import SLOTS

logger = logging.getLogger(__name__)

PATHS = {
    "kyiv-city": "kyiv",
    "kyiv": "kyivska-oblast",
    "vinnytsia": "vinnytcka-oblast",
    "volyn": "volynska-oblast",
    "dnipro": "dnipropetrovska-oblast",
    "zhytomyr": "zhytomyrska-oblast",
    "zakarpattia": "zakarpatska-oblast",
    "zaporizhzhia": "zaporizka-oblast",
    "ivano-frankivsk": "ivano-frankivska-oblast",
    "kirovohrad": "kirovogradska-oblast",
    "lviv": "lvivska-oblast",
    "mykolaiv": "mykolaivska-oblast",
    "odesa": "odeska-oblast",
    "poltava": "poltavska-oblast",
    "rivne": "rivnenska-oblast",
    "sumy": "sumska-oblast",
    "kharkiv": "harkivska-oblast",
    "kherson": "hersonska-oblast",
    "khmelnytskyi": "hmelnitcka-oblast",
    "cherkasy": "cherkaska-oblast",
    "chernivtsi": "chernivetcka-oblast",
    "chernihiv": "chernigivska-oblast",
}


def slot_index(value):
    match = re.fullmatch(r"(\d{1,2}):(0|00|30)", value)
    if not match:
        return None
    return int(match[1]) * 2 + int(match[2]) // 30


def parse_periods(card):
    slots = {}
    for period in card.select(".period > div"):
        start = slot_index(period.get("data-start", ""))
        end = slot_index(period.get("data-end", ""))
        label = period.find("b")
        code = {"ON": "0", "OFF": "1"}.get(label.get_text(strip=True) if label else "")
        if code is None or start != len(slots) or end is None or not start < end <= 48:
            return {}
        slots.update(dict.fromkeys(SLOTS[start:end], code))
    return slots if len(slots) == 48 else {}


def parse_page(page, region, day):
    if not page.h1 or not page.h1.get_text(strip=True).endswith(day.strftime("%d.%m.%Y")):
        return {}
    result = {}
    for card in page.select(".js-group"):
        name = card.select_one(".group-name")
        if not name:
            continue
        group = name.get_text(strip=True).removeprefix("Група ").strip()
        if region == "kyiv-city" and group.isdigit():
            group += ".1"
        slots = parse_periods(card)
        if slots:
            result[group] = slots
    return result


def get_page(url):
    try:
        response = requests.get(url, timeout=10, allow_redirects=False)
        response.raise_for_status()
        if response.status_code == 200:
            return BeautifulSoup(response.content, "html.parser")
    except requests.RequestException as exc:
        logger.warning("Не вдалося отримати %s (%s)", url, type(exc).__name__)
    return None


def fill_missing(region, data, today):
    tomorrow = today + timedelta(days=1)
    need_today = any(today not in days for days in data.values())
    need_tomorrow = any(tomorrow not in days for days in data.values())
    if not (need_today or need_tomorrow):
        return
    url = f"https://alerts.org.ua/{PATHS[region]}/"
    page = get_page(url)
    if page is None:
        return

    def add_day(page, day):
        for group, slots in parse_page(page, region, day).items():
            if group in data:
                data[group].setdefault(day, slots)

    if need_today:
        add_day(page, today)
        if (page.title and today.strftime("%d.%m.%Y") in page.title.get_text()
                and page.find(string=re.compile(r"На сьогодні поки немає данн?их", re.I))):
            for days in data.values():
                days.setdefault(today, None)
    tomorrow_url = f"{url}{tomorrow}.html"
    if need_tomorrow and any(urljoin(url, a["href"]) == tomorrow_url for a in page.select("a[href]")):
        next_page = get_page(tomorrow_url)
        if next_page is not None:
            add_day(next_page, tomorrow)
