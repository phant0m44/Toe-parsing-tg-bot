from datetime import timedelta
from html import escape

import alerts_source
import official
from schedules import NO_GPV, REFRESH_SECONDS, SLOTS

DIRECT = {
    "lviv": ("Львівобленерго", "https://poweron.loe.lviv.ua/"),
    "ivano-frankivsk": ("Прикарпаттяобленерго", "https://svitlo.oe.if.ua/"),
    "zakarpattia": ("Закарпаттяобленерго", "https://zakarpat.energy/customers/break-in-electricity-supply/schedule/"),
    "ternopil": ("Тернопільобленерго", "https://poweron.toe.com.ua/"),
    "kyiv-city": ("YASNO", "https://static.yasno.ua/kyiv/outages"),
    "dnipro": ("YASNO / ДТЕК ДнЕМ", official.URLS["dnipro"]),
    "odesa": ("ДТЕК", official.URLS["odesa"]),
    "poltava": ("Полтаваобленерго", "https://www.poe.pl.ua/disconnection/power-outages/"),
    "cherkasy": ("Черкасиобленерго", official.URLS["cherkasy"]),
    "kharkiv": ("Канал Харківобленерго", official.URLS["kharkiv"]),
    "kirovohrad": ("Два канали оператора", "https://kiroe.com.ua/news/telegram-kanali"),
    "zhytomyr": ("Житомиробленерго", official.URLS["zhytomyr"]),
    "mykolaiv": ("Миколаївобленерго", "https://off.energy.mk.ua/"),
    "rivne": ("Рівнеобленерго", official.URLS["rivne"]),
    "chernivtsi": ("Чернівціобленерго", official.URLS["chernivtsi"]),
    "khmelnytskyi": ("Хмельницькобленерго", official.URLS["khmelnytskyi"]),
    "zaporizhzhia": ("Запоріжжяобленерго", official.URLS["zaporizhzhia"]),
}
GITHUB = ("outage-data-ua", "https://github.com/uapowerguardkit/outage-data-ua")
REGIONAL = ("OE_OUTAGE_DATA", "https://github.com/yaroslav2901/OE_OUTAGE_DATA")
VINNYTSIA = ("gpv-voe-vinnytsia", "https://github.com/vn-progr/gpv-voe-vinnytsia")


def link(source):
    label, url = source
    return f'<a href="{escape(url, quote=True)}">{escape(label)}</a>'


def providers(region, regional_files):
    result = {}
    if region in DIRECT:
        result[-1] = DIRECT[region]
    if region == "ternopil":
        return result
    if region != "kherson":
        result[0] = VINNYTSIA if region == "vinnytsia" else GITHUB
    if region in regional_files:
        result[1] = REGIONAL
    if region != "dnipro":
        result[2] = ("alerts.org.ua", f"https://alerts.org.ua/{alerts_source.PATHS[region]}/")
    return result


def catalogue(regions):
    lines = ["📡 <b>Звідки бот бере графіки</b>", "", "<b>Прямі джерела</b>"]
    other = []
    for region, info in regions.items():
        name = info["name"]
        if region in DIRECT:
            lines.append(f"{name} · {link(DIRECT[region])}")
        elif region not in ("kherson", "vinnytsia"):
            other.append(name.split(" ", 1)[-1])
    lines.extend([
        "", "<b>Інші джерела</b>",
        f"{link(GITHUB)} · {', '.join(other)}",
        f"{link(VINNYTSIA)} · Вінницька",
        f'{link(providers("kherson", {})[2])} · Херсонська',
        "", "<b>Як бот перевіряє дані</b>",
        f"Бот перевіряє графіки підписників кожні {REFRESH_SECONDS // 60} хв. Час у графіках київський.",
        "На сьогодні й завтра джерела можуть відрізнятися. Для Тернопільщини бот використовує тільки ТОЕ.",
        f"Якщо даних бракує, бот перевіряє доступні резерви на GitHub, зокрема {link(REGIONAL)}, та alerts.org.ua.",
        "🟡 Можливе вимкнення або перемикання. ❓ Немає даних. Під час екстрених відключень графік може не діяти.",
    ])
    return "\n".join(lines)


def group_report(region_name, group, chain, snapshot, priorities, today):
    lines = [f"<b>{region_name} · група {escape(group)}</b>",
             " → ".join(link(source) for source in chain.values())]
    for offset, label in enumerate(("Сьогодні", "Завтра")):
        day = today + timedelta(days=offset)
        slots, confirmed = snapshot[day]
        if slots is None:
            status = "⚪ Графіка поки немає" if offset else "⚪ Немає актуальних даних"
        elif not confirmed:
            status = "🕓 Збережені дані без свіжого підтвердження"
        elif slots == NO_GPV:
            status = NO_GPV
        elif slots == {}:
            status = "🚨 Екстрені відключення, графік не діє"
        else:
            count = sum(slots.get(t) in ("0", "1", "10") for t in SLOTS)
            status = "✅ 48/48 інтервалів" if count == 48 else f"⚠️ Лише {count}/48 інтервалів"
        source = chain.get(priorities.get(day))
        if source and slots is not None:
            status += f" · {escape(source[0])}"
        lines.append(f"{label}, {day:%d.%m} · {status}")
    return "\n".join(lines)
