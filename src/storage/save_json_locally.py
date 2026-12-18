from pathlib import Path
import json

def save_json(path: Path, records: list[dict]):
    """Save a list of records as a JSON file at the specified path."""
    
    if not path:
        raise ValueError("path must be provided")
    if not records:
        raise ValueError("records must be provided")
    
    try: 
        path.parent.mkdir(parents=True, exist_ok=True)

        with path.open("w", encoding="utf-8") as file:
            json.dump(
                {"data": records},
                file,
                indent=2,
                ensure_ascii=False,
            )
    except Exception as exc:
        raise RuntimeError(f"Failed to save JSON to {path}") from exc