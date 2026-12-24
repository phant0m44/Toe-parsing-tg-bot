import json
import logging
import os
import shutil
import tempfile
import time
from datetime import timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from schedules import NO_GPV, SLOTS, parse_ternopil

logger = logging.getLogger(__name__)
SITE = "https://poweron.toe.com.ua"
API_BASE = "https://api-poweron.toe.com.ua/api/a_gpv_g"
CACHE = Path(__file__).with_name(".env.toe.json")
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


def lookup(page, group, today):
    landing = page.goto(SITE, wait_until="domcontentloaded")
    if not landing or not landing.ok:
        raise RuntimeError("ТОЕ недоступне")
    for n, name in enumerate(ADDRESSES[group]):
        field = page.locator("input").nth(n)
        field.click()
        field.fill(name.split(" (")[0])
        with page.expect_response(lambda r: urlsplit(r.url).path == "/api/pw-accounts/building-groups") as ready:
            page.get_by_role("option", name=name, exact=True).click()
        ready.value.finished()

    with page.expect_response(lambda r: r.url.split("?")[0] == API_BASE) as pending:
        page.get_by_text("Знайти", exact=True).first.click()
    response = pending.value
    if response.status in (403, 429):
        raise RuntimeError("ТОЕ обмежило доступ")
    query = parse_qs(urlsplit(response.url).query)
    if response.status != 200 or query.get("group[]") != [group]:
        return None
    days = parse_response(response.json(), group, today)
    key = response.request.headers.get("x-debug-key")
    if not key or not query.get("time"):
        return None
    if days.get(today) != NO_GPV and not any(set(slots) == set(SLOTS) for slots in days.values()):
        return None
    return {"key": key, "time": query["time"][0]}, days


def refresh(groups, today, verify, policy=None):
    from playwright.sync_api import Error, sync_playwright

    updates = {}
    with sync_playwright() as pw:
        executable = os.getenv("TOE_CHROMIUM_PATH") or shutil.which("chromium")
        browser = pw.chromium.launch(executable_path=executable, headless=True)
        try:
            page = browser.new_page(timezone_id="Europe/Kyiv")
            page.set_default_timeout(7000)
            failures = 0
            for index, group in enumerate(groups):
                try:
                    candidate = lookup(page, group, today)
                    failures = 0
                    if candidate:
                        creds, expected = candidate
                        days = verify(group, today, creds)
                        if days and days == expected:
                            updates[group] = creds, days
                            continue
                    logger.warning("ТОЕ: не підтверджено графік групи %s", group)
                except (Error, KeyError, ValueError, TypeError, AttributeError) as exc:
                    logger.warning("ТОЕ: пошук групи %s не вдався (%s)", group, type(exc).__name__)
                    failures += 1
                    if failures >= 2 or page.is_closed():
                        if policy:
                            for skipped in groups[index + 1:]:
                                policy.next_attempt[skipped] = time.monotonic() + 60
                        logger.warning("ТОЕ: відкладаю решту груп до наступної перевірки")
                        break
        finally:
            browser.close()
    return updates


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
