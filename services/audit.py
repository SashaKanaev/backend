import logging
import json
from pathlib import Path
from datetime import datetime, timezone


def append(path, **fields):
    try:
        p = Path("logs") / path
        p.parent.mkdir(exist_ok=True)
        with p.open("a", encoding="utf8") as f:
            f.write(
                json.dumps(dict(time=datetime.now(timezone.utc).isoformat(), **fields))
                + "\n"
            )
    except OSError:
        logging.exception("Cannot append log")


def audit(item_id, result, route):
    append("predictions.jsonl", item_id=item_id, result=result, route=route)
