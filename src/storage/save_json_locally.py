from pathlib import Path
import json

def save_json(path: Path, records: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", encoding="utf-8") as file:
        json.dump(
            {"data": records},
            file,
            indent=2,
            ensure_ascii=False,
        )