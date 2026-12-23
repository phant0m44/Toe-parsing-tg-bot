import io
import logging
import re
import shutil
import subprocess
from collections import defaultdict
from datetime import timedelta
from hashlib import sha256

from PIL import Image

from schedules import SLOTS

logger = logging.getLogger(__name__)
HOST = "https://api-outage-zakarpat-energy.inneti.net"
OPTIONS = HOST + "/api/options?option_key=pw_gpv_image_"

# Only read the verified layout with 48 columns and 12 labelled rows.
HOURS = "a169e800b7bd992661a284106ee26b79b648c03f32be6ec4fddcffc67f3ce542"
GROUPS = "45a6075ee57c4843e1645157f1f20169434127386975c01d7a6b86c9f05453bf"


def read_date(image):
    crop = image.crop((1290, 11, 1530, 45)).convert("L").resize((720, 102))
    data = io.BytesIO()
    crop.save(data, "PNG")
    output = subprocess.run(
        ["tesseract", "stdin", "stdout", "--psm", "7", "-c", "tessedit_char_whitelist=0123456789."],
        input=data.getvalue(), capture_output=True, check=True, timeout=5,
    )
    return output.stdout.decode().strip().rstrip(".")


def parse_image(content, day):
    with Image.open(io.BytesIO(content), formats=["PNG"]) as source:
        if source.size != (2020, 530):
            return {}
        image = source.convert("RGB")
    if sha256(image.crop((0, 48, 2020, 121)).tobytes()).hexdigest() != HOURS:
        return {}
    if sha256(image.crop((0, 120, 196, 530)).tobytes()).hexdigest() != GROUPS:
        return {}
    if read_date(image) != day.strftime("%d.%m.%Y"):
        return {}

    rows = {}
    for i in range(12):
        y = 140 + 66 * (i // 2) + 30 * (i % 2)
        color = image.getpixel((115, y))
        slots = {}
        for j, slot in enumerate(SLOTS):
            x = round(202 + (j + 0.5) * 1808 / 48)
            cell = image.crop((x - 10, y - 7, x + 10, y + 7))
            colors = cell.getcolors(1)
            if not colors or colors[0][1] not in (color, (255, 255, 255)):
                return {}
            slots[slot] = "1" if colors[0][1] == color else "0"
        rows[f"{i // 2 + 1}.{i % 2 + 1}"] = slots
    return rows


def fetch(download, today):
    if not shutil.which("tesseract"):
        return {}
    result = defaultdict(dict)
    for offset, name in enumerate(("today", "tomorrow")):
        day = today + timedelta(days=offset)
        try:
            item = download(OPTIONS + name).json()["hydra:member"][0]
            path = item["value"]
            if not path or not re.fullmatch(r"/media/\d{4}/\d{2}/[\w.-]+\.png", path):
                continue
            rows = parse_image(download(HOST + path).content, day)
            for group, slots in rows.items():
                result[group][day] = slots
        except (OSError, ValueError, KeyError, TypeError, IndexError, subprocess.SubprocessError,
                Image.DecompressionBombError) as exc:
            logger.warning("Помилка графіка Закарпаття за %s (%s)", day, type(exc).__name__)
    return dict(result)
