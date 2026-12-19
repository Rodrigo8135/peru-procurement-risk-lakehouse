"""Bronze ingestion for the SUNAT reduced taxpayer registry (padron reducido)."""

from __future__ import annotations

import io
import logging
import shutil
import zipfile
from datetime import date
from pathlib import Path

logger = logging.getLogger(__name__)

SOURCE_ENCODING = "ISO-8859-1"
TXT_NAME = "padron_reducido_ruc.txt"


def extract_to_utf8(zip_path: Path, out_dir: Path) -> tuple[Path, date]:
    """Extract the padron TXT from the ZIP, re-encoded as UTF-8.

    Returns the path of the UTF-8 file and the snapshot date, taken from the
    modification date that SUNAT stored inside the ZIP.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{zip_path.stem}.utf8.txt"

    with zipfile.ZipFile(zip_path) as zf:
        try:
            info = zf.getinfo(TXT_NAME)
        except KeyError as exc:
            raise ValueError(f"{zip_path.name} does not contain {TXT_NAME}") from exc

        snapshot_date = date(*info.date_time[:3])

        with zf.open(info) as src, out_path.open("w", encoding="utf-8", newline="") as dst:
            text = io.TextIOWrapper(src, encoding=SOURCE_ENCODING, newline="")
            shutil.copyfileobj(text, dst, length=1024 * 1024)

    logger.info("Extracted %s (snapshot %s) to %s", zip_path.name, snapshot_date, out_path)
    return out_path, snapshot_date