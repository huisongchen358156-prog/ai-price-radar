import json
from pathlib import Path
from typing import Any, Dict, Optional

from backend.db import CATEGORIES_META, DEFAULT_DB_PATH, get_conn
from backend.quality import now_iso

BASE_DIR = Path(__file__).resolve().parent.parent
SNAPSHOT_OUT = BASE_DIR / "docs" / "data" / "radar_snapshot.json"


def build_snapshot_dict(db_path: Optional[Path] = None) -> Dict[str, Any]:
    conn = get_conn(db_path)
    try:
        tables = [
            "products", "suppliers", "sources", "offers", "price_history",
            "refresh_jobs", "refresh_logs", "favorites", "watch_rules", "risk_records",
        ]
        dump: Dict[str, Any] = {
            "schema_version": "1.0",
            "exported_at": now_iso(),
            "categories_meta": CATEGORIES_META,
        }
        for tbl in tables:
            rows = conn.execute(f"SELECT * FROM {tbl} ORDER BY id DESC").fetchall()
            parsed = []
            for r in rows:
                d = dict(r)
                if tbl == "suppliers":
                    for jf in ("main_categories", "payment_currencies"):
                        try:
                            d[jf] = json.loads(d[jf])
                        except Exception:
                            d[jf] = []
                parsed.append(d)
            dump[tbl] = parsed
        return dump
    finally:
        conn.close()


def export_snapshot(db_path: Optional[Path] = None, out_path: Optional[Path] = None) -> Path:
    data = build_snapshot_dict(db_path)
    dest = Path(out_path) if out_path else SNAPSHOT_OUT
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    return dest


if __name__ == "__main__":
    p = export_snapshot(DEFAULT_DB_PATH)
    print(f"Exported SQLite snapshot -> {p}")
