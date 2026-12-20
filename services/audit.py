import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from tracing import trace


def append(path, **fields):
    try:
        p = Path("logs") / path
        p.parent.mkdir(exist_ok=True)
        with p.open("a", encoding="utf8") as f:
            f.write(
                json.dumps(
                    dict(
                        trace_id=trace.get(),
                        time=datetime.now(timezone.utc).isoformat(),
                        **fields,
                    )
                )
                + "\n"
            )
    except (OSError, ValueError, TypeError):
        logging.getLogger(__name__).exception("Cannot append log")


def audit(item_id, result, route):
    append("predictions.jsonl", item_id=item_id, result=result, route=route)
