import threading
import time
from collections import defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

KYIV_TZ = ZoneInfo("Europe/Kyiv")
NO_GPV = "🟢 За даними ТОЕ, зараз погодинні вимкнення не застосовуються."
HALF_HOUR = 1800
REFRESH_SECONDS = 15 * 60
MAX_AGE = 60 * 60
SLOTS = tuple(f"{h:02}:{m:02}" for h in range(24) for m in (0, 30))


def normalize_code(value):
    code = str(value)
    return code if code in ("0", "1", "10") else None


def parse_ternopil(items, group, today):
    result = {}
    dates = {d.isoformat(): d for d in (today, today + timedelta(days=1))}
    for item in items:
        if not isinstance(item, dict):
            continue
        day = dates.get(str(item.get("dateGraph"))[:10])
        data = item.get("dataJson")
        if not day or not isinstance(data, dict):
            continue
        entry = data.get(group)
        if not isinstance(entry, dict) or str(entry.get("group", group)) != group:
            continue
        times = entry.get("times")
        if isinstance(times, dict):
            slots = {t: code for t in SLOTS if (code := normalize_code(times.get(t)))}
            if slots:
                result[day] = slots
    return result


# https://github.com/uapowerguardkit/outage-data-ua#як-читати-json
HOUR_CODES = {
    "yes": ("0", "0"), "no": ("1", "1"),
    "first": ("1", "0"), "second": ("0", "1"),
    "maybe": ("10", "10"), "mfirst": ("10", "0"), "msecond": ("0", "10"),
}


def emergency_notice(text):
    text = " ".join(text.lower().split())
    return "екстрені відключення" in text and "графіки" in text and "не діють" in text


def parse_regional_json(payload, slug, groups, today, *, standard=True):
    if payload.get("regionId") != slug:
        return {}
    status = payload.get("lastUpdateStatus")
    if (standard or status is not None) and (not isinstance(status, dict) or status.get("ok") is not True):
        return {}
    if emergency_notice((payload.get("attention") or {}).get("text") or ""):
        midnight = datetime.combine(today, datetime.min.time(), KYIV_TZ)
        if str(int(midnight.timestamp())) in payload["fact"]["data"]:
            return {g: {today: {}} for g in groups}
        return {}
    dates = {today, today + timedelta(days=1)}
    hours = payload.get("preset", {}).get("time_zone", {})
    if not standard and not hours:
        hours = {str(h + 1): [None, f"{h:02}:00"] for h in range(24)}
    result = defaultdict(dict)
    for stamp, rows in payload["fact"]["data"].items():
        day = datetime.fromtimestamp(int(stamp), KYIV_TZ).date()
        if day not in dates:
            continue
        for group in groups:
            slots = {}
            for key, value in rows.get("GPV" + group, {}).items():
                interval = hours.get(key)
                codes = HOUR_CODES.get(value)
                if not codes or not interval or len(interval) < 2:
                    continue
                start = interval[1]
                if start not in SLOTS or not start.endswith(":00"):
                    continue
                slots[start], slots[start[:3] + "30"] = codes
            if slots:
                result[group][day] = slots
    return dict(result)


class ScheduleCache:
    def __init__(self):
        self._locks = defaultdict(threading.Lock)
        self._days = {}
        self._attempts = {}

    def waiting(self, region, group, day):
        record = self._days.get((region, group), {}).get(day)
        return bool(record and record[1] is None and time.monotonic() - record[0] < REFRESH_SECONDS)

    def inactive(self, region, group, day):
        record = self._days.get((region, group), {}).get(day)
        return bool(record and record[1] == NO_GPV and time.monotonic() - record[0] < REFRESH_SECONDS)

    def get(self, region, group, day, *, confirmed=False):
        record = self._days.get((region, group), {}).get(day)
        if not record or record[1] == NO_GPV:
            return None
        fetched_at, slots, latest = record
        age = time.monotonic() - fetched_at
        if confirmed and (not latest or age > REFRESH_SECONDS + 120):
            return None
        return slots if age < MAX_AGE else None

    def due(self, region, group, today):
        last_day, deadline = self._attempts.get((region, group), (None, 0))
        return last_day != today or time.monotonic() >= deadline

    def refresh(self, region, groups, today, loader, force=False):
        if not force and not any(self.due(region, g, today) for g in groups):
            return
        with self._locks[region]:
            needed = [g for g in groups if force or self.due(region, g, today)]
            if not needed:
                return
            loaded = loader(region, needed, today)
            now = time.monotonic()
            for group in set(needed).union(loaded):
                key = region, group
                snapshot = {}
                for day in (today, today + timedelta(days=1)):
                    slots = loaded.get(group, {}).get(day)
                    # An empty schedule explicitly suspends planned outages.
                    if day in loaded.get(group, {}):
                        snapshot[day] = now, slots, True
                    elif self.get(region, group, day):
                        # Keep the original cache timestamp on failure.
                        fetched_at, old_slots, _ = self._days[key][day]
                        snapshot[day] = fetched_at, old_slots, False
                self._days[key] = snapshot
                retry = REFRESH_SECONDS if today in loaded.get(group, {}) else 60
                self._attempts[key] = today, now + retry


def _shift(slot, count):
    # Use timestamps for daylight saving changes.
    return datetime.fromtimestamp(slot.timestamp() + count * HALF_HOUR, KYIV_TZ)


def _slot(now):
    return now.replace(minute=now.minute // 30 * 30, second=0, microsecond=0)


def _code(days, slot):
    return normalize_code((days.get(slot.date()) or {}).get(slot.strftime("%H:%M")))


def _interval(days, slot, include_past):
    code = _code(days, slot)
    start = slot
    if include_past:
        while _code(days, _shift(start, -1)) == code:
            start = _shift(start, -1)
    end = _shift(slot, 1)
    while _code(days, end) == code:
        end = _shift(end, 1)
    return start, end


def _duration(start, end):
    start = start.replace(second=0, microsecond=0)
    minutes = int(end.timestamp() - start.timestamp()) // 60
    duration = f"{minutes // 60} год" if minutes >= 60 else ""
    if minutes % 60:
        duration = f"{duration} {minutes % 60} хв".strip()
    return duration


def current_status(days, now):
    slot = _slot(now)
    code = _code(days, slot)
    if code is None:
        return "❓ На цей час немає даних у графіку."
    start, end = _interval(days, slot, True)
    label = {"0": "🟢 Є світло", "1": "🔴 Немає світла", "10": "🟡 Можливе вимкнення"}[code]
    if code == "10" and _code(days, _shift(start, -1)) == "1" and _code(days, end) == "0":
        label = "🟡 Можливе увімкнення"
    until = end.strftime("%H:%M") if end.date() == now.date() else end.strftime("%d.%m о %H:%M")
    if code == "1":
        return (f"Зараз ({now:%H:%M}) за графіком: <b>{label}</b>\n"
                f"Вимкнення з {start:%H:%M} до {until}\n"
                f"⏱ Залишилося <b>{_duration(now, end)}</b>")
    duration = _duration(start, end)
    return (f"Зараз ({now:%H:%M}) за графіком: <b>{label}</b>\n"
            f"Період з {start:%H:%M} до {until}\n⏱ Всього: <b>{duration}</b>")


def upcoming_alert(days, now):
    slot = _slot(now)
    event = _shift(slot, 1)
    before, after = _code(days, slot), _code(days, event)
    if not before or not after or (before == "1") == (after == "1"):
        return None
    _, end = _interval(days, event, False)
    duration = _duration(event, end)
    if after in ("1", "10"):
        until = end.strftime("%H:%M") if end.date() == event.date() else end.strftime("%d.%m о %H:%M")
        duration += f" ({event:%H:%M}-{until})"
    if after == "10" and _code(days, end) == "0":
        duration += ", далі 🟢 світло"
    text = {"0": "🟢 буде світло", "1": "🔴 вимкнення світла", "10": "🟡 можливе увімкнення світла"}[after]
    remaining = 30 - now.minute % 30
    return (int(event.timestamp()),
            f"Через {remaining} хв ({event:%H:%M}) {text}!\n⏱ За графіком: {duration}")
