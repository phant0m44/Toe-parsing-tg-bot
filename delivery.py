import logging
import sqlite3
import time

import database

logger = logging.getLogger(__name__)


def init(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS schedule_sources (
            region TEXT, group_id TEXT, day TEXT, priority INTEGER, version TEXT,
            PRIMARY KEY (region, group_id, day)
        );
        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER, region TEXT, group_id TEXT, day TEXT, event_time INTEGER,
            version TEXT, message TEXT, created TEXT, due REAL DEFAULT 0, attempts INTEGER DEFAULT 0,
            UNIQUE (user_id, region, group_id, day, event_time)
        );
        CREATE TABLE IF NOT EXISTS telegram_pause (id INTEGER PRIMARY KEY, until_time REAL);
    """)


def enqueue(conn, uid, region, group, day, event, version, message, today):
    conn.execute("""
        INSERT INTO outbox (user_id,region,group_id,day,event_time,version,message,created)
        VALUES (?,?,?,?,?,?,?,?)
        ON CONFLICT(user_id,region,group_id,day,event_time) DO UPDATE SET
            version=excluded.version, created=excluded.created, message=excluded.message, due=0, attempts=0
        WHERE outbox.version != excluded.version
    """, (uid, region, group, day, event, version, message, today.isoformat()))


def pending_message(conn, row, current, reminder):
    if row["created"] != current.date().isoformat():
        return None
    uid, region, group = row["user_id"], row["region"], row["group_id"]
    active = conn.execute("""
        SELECT 1 FROM users WHERE user_id=? AND region=? AND group_id=?
        AND notifications=1 AND is_active=1
    """, (uid, region, group)).fetchone()
    if not active:
        return None

    event = row["event_time"]
    if event:
        if current.minute % 30 >= 3 or event <= current.timestamp():
            return None
        sent = conn.execute("""
            SELECT 1 FROM sent_alerts WHERE user_id=? AND region=? AND group_id=? AND event_time=?
        """, (uid, region, group, event)).fetchone()
        if sent:
            return None
        alert = reminder(region, group, current)
        return alert[1] if alert and alert[0] == event else None

    key = region, group, row["day"]
    sent = conn.execute("""
        SELECT version FROM schedule_versions WHERE region=? AND group_id=? AND day=? AND user_id=?
    """, (*key, uid)).fetchone()
    if sent and sent[0] == row["version"]:
        return None
    latest = conn.execute("""
        SELECT version FROM schedule_sources WHERE region=? AND group_id=? AND day=?
    """, key).fetchone()
    if latest and latest[0] != row["version"]:
        return None
    return row["message"]


def handle_error(conn, row, exc, stamp):
    code = getattr(exc, "error_code", None)
    logger.warning("Помилка надсилання %s (%s)", type(exc).__name__, code)
    if code == 403:
        conn.execute("UPDATE users SET is_active=0 WHERE user_id=?", (row["user_id"],))
        return False
    if code == 400:
        return False
    delay = min(300, 5 * 2 ** min(row["attempts"], 6))
    if code == 429:
        params = (getattr(exc, "result_json", None) or {}).get("parameters", {})
        delay = max(1, int(params.get("retry_after", 30))) + 1
        conn.execute("INSERT OR REPLACE INTO telegram_pause VALUES (1,?)", (stamp + delay,))
    conn.execute("UPDATE outbox SET due=?, attempts=attempts+1 WHERE id=? AND version=?",
                 (stamp + delay, row["id"], row["version"]))
    return True


def deliver(db, bot, now, reminder):
    with database.connect(db) as conn:
        conn.row_factory = sqlite3.Row
        while True:
            current = now()
            stamp = current.timestamp()
            row = conn.execute("""
                SELECT * FROM outbox WHERE due <= ?
                AND NOT EXISTS (SELECT 1 FROM telegram_pause WHERE until_time > ?)
                ORDER BY event_time > 0 DESC, id LIMIT 1
            """, (stamp, stamp)).fetchone()
            if row is None:
                return
            uid, region, group = row["user_id"], row["region"], row["group_id"]
            message = pending_message(conn, row, current, reminder)
            error = None
            if message:
                try:
                    bot.send_message(uid, message, parse_mode="HTML")
                except Exception as exc:
                    error = exc

            with database.write_lock, conn:
                retry = False
                if error is not None:
                    retry = handle_error(conn, row, error, now().timestamp())
                elif message:
                    if row["event_time"]:
                        conn.execute("INSERT OR IGNORE INTO sent_alerts VALUES (?,?,?,?)",
                                     (uid, region, group, row["event_time"]))
                    else:
                        conn.execute("INSERT OR REPLACE INTO schedule_versions VALUES (?,?,?,?,?)",
                                     (region, group, row["day"], uid, row["version"]))
                if not retry:
                    conn.execute("DELETE FROM outbox WHERE id=? AND version=?", (row["id"], row["version"]))
            if message:
                time.sleep(0.04)
