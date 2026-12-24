import json
import logging
import re
from collections import defaultdict
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime

import requests
from bs4 import BeautifulSoup

import zakarpattia
from schedules import KYIV_TZ, SLOTS, emergency_notice, parse_regional_json

logger = logging.getLogger(__name__)
YASNO_DNIPRO = "https://app.yasno.ua/api/blackout-service/public/shutdowns/regions/3/dsos/301/planned-outages"
SLOT_KEYS = set(SLOTS)
KIROVOHRAD_SECOND = "https://t.me/s/SvitloNovoukrainskogoRaionu"
URLS = {
    "lviv": "https://api.loe.lviv.ua/api/menus?page=1&type=photo-grafic&jsonld=1",
    "ivano-frankivsk": "https://be-svitlo.oe.if.ua/schedule-by-queue?queue=",
    "zakarpattia": zakarpattia.OPTIONS,
    "poltava": "https://www.poe.pl.ua/customs/newgpv-info.php",
    "cherkasy": "https://www.cherkasyoblenergo.com/news",
    "kharkiv": "https://t.me/s/kharkivenergy",
    "kirovohrad": "https://t.me/s/SvitloKropyvnytskyiMisto",
    "kyiv-city": "https://app.yasno.ua/api/blackout-service/public/shutdowns/regions/25/dsos/902/planned-outages",
    "dnipro": "https://www.dtek-dnem.com.ua/ua/shutdowns",
    "odesa": "https://www.dtek-oem.com.ua/ua/shutdowns",
    "zhytomyr": "https://www.ztoe.com.ua/unhooking-search.php",
    "chernivtsi": "https://oblenergo.cv.ua/shutdowns/",
    "rivne": "https://www.roe.vsei.ua/disconnections",
    "khmelnytskyi": "https://hoe.com.ua/page/pogodinni-vidkljuchennja",
    "zaporizhzhia": "https://www.zoe.com.ua/outage/",
    "mykolaiv": "https://off.energy.mk.ua/api/",
}
MONTHS = "січня лютого березня квітня травня червня липня серпня вересня жовтня листопада грудня".split()


def complete_days(data, groups, today):
    result = defaultdict(dict)
    for day in (today, today + timedelta(days=1)):
        rows = {g: data[g][day] for g in groups if day in data.get(g, {})}
        complete = len(rows) == len(groups) and all(
            slots and slots.keys() == SLOT_KEYS and all(v in ("0", "1", "10") for v in slots.values())
            for slots in rows.values()
        )
        for group, slots in rows.items():
            # Emergency and waiting statuses must still stop stale alerts.
            if complete or slots is None or slots == {}:
                result[group][day] = slots
    return dict(result)


def poltava(page, day):
    date = f"{day.day} {MONTHS[day.month - 1]} {day.year} року"
    codes = {"gpv-s1": "0", "gpv-s2": "1", "gpv-s3": "10"}
    result = {}
    for block in page.select(".gpvinfodetail"):
        if not block.b or block.b.get_text(strip=True).lstrip("0") != date:
            continue
        for row in block.select("table.gpv-table tr"):
            name = row.select_one("td.gpv-q")
            if not name:
                continue
            group = name.get_text(strip=True)
            cells = row.select("td.gpv-c")
            if len(cells) != 48 or group in result:
                return {}
            slots = {}
            for start, end, cell in zip(SLOTS, (*SLOTS[1:], "24:00"), cells):
                if not cell.get("title", "").startswith(f"{group}: {start}–{end} "):
                    return {}
                states = codes.keys() & set(cell["class"])
                if len(states) != 1:
                    return {}
                slots[start] = codes[states.pop()]
            result[group] = slots
    return result


def matches_day(text, day):
    return re.search(rf"\b0?{day.day}\s+{MONTHS[day.month - 1]}\b", text, re.I)


def bulletin_rows(lines):
    rows = {}
    for line in lines:
        match = re.fullmatch(r"(?:Черга\s+)?([1-6]\.[12])\s*:?\s*(.+)", line.strip())
        if not match:
            continue
        group, intervals = match.groups()
        if group in rows:
            return {}
        intervals = re.sub(r"\s+", "", intervals)
        intervals = re.sub(r"(?<![\d:])(\d{1,2})(?![\d:])", lambda m: f"{int(m[1]):02}:00", intervals)
        slots = parse_intervals(intervals)
        if not slots:
            return {}
        rows[group] = slots
    return rows


def cherkasy(page, day):
    for link in page.select("a.media-news-title[href]"):
        title = link.get_text(" ", strip=True)
        if "ГПВ" not in title or not matches_day(title, day):
            continue
        if not link["href"].startswith("/media/"):
            return {}
        article = get_html("https://www.cherkasyoblenergo.com" + link["href"])
        meta = article.select_one(".post-meta-row")
        heading = article.select_one("main h1")
        if not meta or not heading or not matches_day(heading.get_text(), day):
            return {}
        published = datetime.strptime(meta.get_text(strip=True)[:10], "%d.%m.%Y").date()
        if (day - published).days not in (0, 1):
            return {}
        return bulletin_rows(p.get_text(strip=True) for p in article.select(".post-article-body p"))
    return {}


def telegram_rows(page, day, region):
    for post in reversed(page.select(".tgme_widget_message")):
        body = post.select_one(".tgme_widget_message_text")
        stamp = post.select_one("time[datetime]")
        if not body or not stamp:
            continue
        try:
            published = datetime.fromisoformat(stamp["datetime"]).astimezone(KYIV_TZ).date()
        except ValueError:
            continue
        if (day - published).days not in (0, 1):
            continue
        text = body.get_text("\n", strip=True)
        if "ГПВ" not in text:
            continue
        if region == "kharkiv":
            if not matches_day(text, day):
                continue
        elif day.strftime("%d.%m.%Y") not in text[:30]:
            continue
        return bulletin_rows(text.splitlines())
    return {}


def get_html(url):
    return BeautifulSoup(download(url).content, "html.parser")


def parse_yasno(payload, groups, today):
    result = defaultdict(dict)
    for group in groups:
        for key, day in (("today", today), ("tomorrow", today + timedelta(days=1))):
            record = payload.get(group, {}).get(key, {})
            if not record or datetime.fromisoformat(record["date"]).astimezone(KYIV_TZ).date() != day:
                continue
            if record["status"] == "EmergencyShutdowns":
                result[group][day] = {}
                continue
            if record["status"] == "WaitingForSchedule":
                result[group][day] = None
                continue
            if record["status"] != "ScheduleApplies":
                continue
            slots = {}
            for item in record["slots"]:
                start, end = item["start"], item["end"]
                code = {"NotPlanned": "0", "Definite": "1"}.get(item["type"])
                if not code or start != len(slots) * 30 or end % 30 or not start < end <= 1440:
                    slots.clear()
                    break
                slots.update(dict.fromkeys(SLOTS[start // 30:end // 30], code))
            if len(slots) == 48:
                result[group][day] = slots
    return dict(result)


def parse_dtek(text, region, groups, today):
    def extract(name):
        match = re.search(r"DisconSchedule\." + name + r"\s*=\s*", text)
        if not match:
            raise ValueError(name)
        return json.JSONDecoder().raw_decode(text[match.end():])[0]

    notice = BeautifulSoup(text, "html.parser").select_one("#modal-attention .m-attention__text")
    if notice and emergency_notice(notice.get_text(" ", strip=True)):
        return {g: {today: {}} for g in groups}
    if not re.search(r"DisconSchedule\.showTableFact\s*=\s*true\b", text):
        return {}
    payload = {"regionId": region, "fact": extract("fact"), "preset": extract("preset")}
    if not payload["preset"].get("time_zone"):
        return {}
    return parse_regional_json(payload, region, groups, today, standard=False)


def parse_intervals(text):
    text = text.strip().rstrip(".").lower()
    if text == "вимкнень немає":
        return dict.fromkeys(SLOTS, "0")
    slots = dict.fromkeys(SLOTS, "0")
    for part in re.split(r"[,;\n]+", text):
        match = re.fullmatch(r"\s*(\d\d:\d\d)\s*[-–—]\s*(\d\d:\d\d)\s*", part)
        if not match or match[1] not in SLOTS or match[2] not in (*SLOTS, "24:00"):
            return {}
        start = SLOTS.index(match[1])
        end = 48 if match[2] == "24:00" else SLOTS.index(match[2])
        if start >= end:
            return {}
        slots.update(dict.fromkeys(SLOTS[start:end], "1"))
    return slots


def rivne(page, day):
    for table in page.select("table"):
        groups = []
        for row in table.select("tr"):
            cells = [cell.get_text("\n", strip=True) for cell in row.select("td, th")]
            if cells and cells[0] == "Підчерга":
                groups = cells[1:]
            if len(groups) == 12 and len(cells) == 13 and cells[0] == day.strftime("%d.%m.%Y"):
                return {g: None if value.lower() == "очікується" else parse_intervals(value)
                        for g, value in zip(groups, cells[1:]) if value}
    return {}


def khmelnytskyi(page, day):
    post = page.select_one(".post")
    if not post:
        return {}
    text = post.get_text("\n", strip=True)
    for block in re.split(r"(?=\d{2}\.\d{2}\.\d{4})", text):
        if block.startswith(day.strftime("%d.%m.%Y")) and "Години відсутності" in block:
            return {g: parse_intervals(value) for g, value in re.findall(
                r"Підчерга\s+(\d\.\d)\s*[-–—]\s*([^\n]+)", block)}
    return {}


def zaporizhzhia(page, day):
    pattern = rf"\b0?{day.day}\s+{MONTHS[day.month - 1]}\b"
    for article in page.select("article"):
        if not article.h2 or not re.search(pattern, article.h2.get_text(), re.I):
            continue
        # Only the latest bulletin for this date is current.
        text = article.get_text("\n", strip=True)
        if "Години відсутності" not in text:
            return {}
        return {g: parse_intervals(value) for g, value in re.findall(
            r"^(\d\.\d):[ \t]*(.+)$", text, re.M)}
    return {}


def chernivtsi(page, day):
    date = page.select_one("#gsv > ul > p")
    if not date or date.get_text(strip=True) != day.strftime("%d.%m.%Y"):
        return {}
    codes = {"з": "0", "в": "1", "мз": "10"}
    result = {}
    for row in page.select("#gsv div[id^=inf][data-id]"):
        values = [codes.get(cell.get_text(strip=True).lower()) for cell in row.select("u")]
        if len(values) == 48 and all(values):
            result[row["data-id"]] = dict(zip(SLOTS, values))
    return result


def zhytomyr(page, day):
    expected = [f"{s}-{e}" for s, e in zip(SLOTS, (*SLOTS[1:], "24:00"))]
    result = {}
    for table in page.select("table"):
        rows = table.find_all("tr", recursive=False)
        if len(rows) < 3 or day.strftime("%d.%m.%Y") not in rows[0].stripped_strings:
            continue
        if list(rows[1].stripped_strings) != expected:
            continue
        for row in rows[2:]:
            group = row.select_one("a[href*='pidcherga_id']")
            cells = row.select("td")[-48:]
            if not group or len(cells) != 48:
                continue
            slots = {}
            for slot, cell in zip(SLOTS, cells):
                color = re.search(r"background:\s*(#[a-f0-9]{6})\b", cell.get("style", "").lower())
                if color and color[1] in ("#ff3333", "#ffffff"):
                    slots[slot] = "1" if color[1] == "#ff3333" else "0"
            result[group.get_text(strip=True)] = slots
    return result


def lviv(payload, today):
    result = defaultdict(dict)
    menu = payload["hydra:member"][0]
    if menu["type"] != "photo-grafic":
        return {}
    dates = {"Today": today, "Tomorrow": today + timedelta(days=1)}
    for item in menu["menuItems"]:
        day = dates.get(item["name"])
        if not day or not item.get("rawHtml"):
            continue
        lines = BeautifulSoup(item["rawHtml"], "html.parser").select("p")
        if not lines or not lines[0].get_text(strip=True).endswith(day.strftime("%d.%m.%Y")):
            continue
        for line in lines:
            text = " ".join(line.get_text(" ", strip=True).split())
            match = re.fullmatch(r"Група (\d\.\d)\. (.+?)\.?", text)
            if not match:
                continue
            group, description = match.groups()
            if day in result[group]:
                return {}
            if description == "Електроенергія є":
                result[group][day] = dict.fromkeys(SLOTS, "0")
            elif description.startswith("Електроенергії немає з "):
                hours = description.removeprefix("Електроенергії немає ")
                slots = parse_intervals(hours.replace("з ", "").replace(" до ", "-"))
                if slots:
                    result[group][day] = slots
    return dict(result)


def prykarpattia(url, groups, today):
    result = defaultdict(dict)
    revisions = defaultdict(set)
    dates = {day.strftime("%d.%m.%Y"): day for day in (today, today + timedelta(days=1))}
    for group in sorted(groups):
        entries = download(url + group).json()
        for entry in entries:
            day = dates.get(entry["eventDate"])
            if not day or not entry.get("scheduleApprovedSince"):
                continue
            periods = entry["queues"].get(group)
            if not isinstance(periods, list) or day in result[group]:
                continue
            revisions[day].add(entry["scheduleApprovedSince"])
            if not periods:
                result[group][day] = dict.fromkeys(SLOTS, "0")
                continue
            intervals = ", ".join(f'{item["from"]}-{item["to"]}' for item in periods)
            slots = parse_intervals(intervals)
            if slots:
                result[group][day] = slots
    for day, versions in revisions.items():
        if len(versions) > 1:
            for days in result.values():
                days.pop(day, None)
    return dict(result)


def mykolaiv(schedules, queues, times, day):
    names = {q["id"]: q["name"] for q in queues if q["type_id"] == 3}
    starts = {t["id"]: t["start"][:5] for t in times}
    if len(names) != 12 or len(set(names.values())) != 12 or len(starts) != 48 or set(starts.values()) != set(SLOTS):
        return {}
    codes = {"SURE_OFF": "1", "OFF": "1", "PROBABLY_OFF": "10", "POSSIBLE_OUTAGE": "10"}
    result = {}
    for entry in schedules:
        date = datetime.fromisoformat(entry["from"].replace("Z", "+00:00")).astimezone(KYIV_TZ)
        end = datetime.fromisoformat(entry["to"].replace("Z", "+00:00")).astimezone(KYIV_TZ)
        if date.date() != day or date.hour or date.minute or end.date() != day or end.strftime("%H:%M") != "23:59":
            continue
        for item in entry["series"]:
            group = names[item["outage_queue_id"]]
            slot = starts[item["time_series_id"]]
            slots = result.setdefault(group, dict.fromkeys(SLOTS, "0"))
            code = codes[item["type"]]
            if slots[slot] != "1":
                slots[slot] = code
    return result


PARSERS = {"cherkasy": cherkasy, "poltava": poltava,
           "rivne": rivne, "chernivtsi": chernivtsi, "zhytomyr": zhytomyr,
           "khmelnytskyi": khmelnytskyi, "zaporizhzhia": zaporizhzhia}


def download(url):
    response = requests.get(url, timeout=10, allow_redirects=False)
    if response.status_code != 200:
        raise ValueError(f"HTTP {response.status_code}")
    return response


def fetch(region, groups, today):
    if region == "dnipro":
        try:
            data = parse_yasno(download(YASNO_DNIPRO).json(), groups, today)
            if data:
                return data
        except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError) as exc:
            logger.warning("Помилка YASNO для Дніпропетровщини (%s)", type(exc).__name__)
    if region not in URLS:
        return {}
    url = URLS[region]
    result = defaultdict(dict)
    try:
        if region == "lviv":
            return lviv(download(url).json(), today)
        if region == "ivano-frankivsk":
            return prykarpattia(url, groups, today)
        if region == "zakarpattia":
            return zakarpattia.fetch(download, today)
        if region == "poltava":
            query = json.dumps({"date_in": today.strftime("%d-%m-%Y")}, separators=(",", ":"))
            response = requests.post(url, data={"seldate": query}, timeout=10, allow_redirects=False)
            if response.status_code != 200:
                return {}
            page = BeautifulSoup(response.content, "html.parser")
        elif region == "mykolaiv":
            inputs = [download(url + path).json() for path in
                      ("v2/schedule/active", "outage-queue/by-type/3", "schedule/time-series")]
        else:
            response = download(url)
            if region == "kyiv-city":
                return parse_yasno(response.json(), groups, today)
            if region in ("dnipro", "odesa"):
                data = parse_dtek(response.text, region, groups, today)
                return {g: {d: s for d, s in days.items() if len(s) in (0, 48)} for g, days in data.items()}
            if region == "zaporizhzhia":
                # Bulletin headings have no year.
                if parsedate_to_datetime(response.headers["Date"]).astimezone(KYIV_TZ).date() != today:
                    return {}
            page = BeautifulSoup(response.content, "html.parser")
        if region == "kirovohrad":
            second = get_html(KIROVOHRAD_SECOND)
        for day in (today, today + timedelta(days=1)):
            if region == "mykolaiv":
                rows = mykolaiv(*inputs, day)
            elif region in ("kharkiv", "kirovohrad"):
                rows = telegram_rows(page, day, region)
                if region == "kirovohrad" and rows != telegram_rows(second, day, region):
                    continue
            else:
                rows = PARSERS[region](page, day)
            for group, slots in rows.items():
                if group in groups and (slots is None or len(slots) == 48):
                    result[group][day] = slots
    except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, OverflowError) as exc:
        logger.warning("Не вдалося прочитати графік обленерго %s (%s)", region, type(exc).__name__)
    return dict(result)
