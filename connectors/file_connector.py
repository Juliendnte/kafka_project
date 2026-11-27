"""Lit les fichiers CSV / JSON / JSONL déposés dans data/input."""
import csv
import json
import shutil
from pathlib import Path


def _read_file(path: Path) -> list[dict]:
    if path.suffix == ".csv":
        with path.open(encoding="utf-8") as f:
            return list(csv.DictReader(f))
    if path.suffix == ".json":
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else [data]
    if path.suffix == ".jsonl":
        return [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]
    return []


def list_input_files(input_dir: str) -> list[Path]:
    return sorted(p for p in Path(input_dir).iterdir() if p.suffix in {".csv", ".json", ".jsonl"})


def read_events(input_dir: str) -> tuple[list[dict], list[str]]:
    """Retourne (événements, fichiers lus)."""
    events, files = [], []
    for path in list_input_files(input_dir):
        events.extend(_read_file(path))
        files.append(str(path))
    return events, files


def archive_files(files: list[str], archive_dir: str) -> None:
    """Déplace les fichiers traités pour ne pas les renvoyer au prochain run."""
    Path(archive_dir).mkdir(parents=True, exist_ok=True)
    for f in files:
        shutil.move(f, Path(archive_dir) / Path(f).name)
