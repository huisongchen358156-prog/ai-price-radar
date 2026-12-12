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
        multi_verified_offers = conn.execute(
            "SELECT COUNT(*) FROM offers WHERE supports_cny_actual = 1 AND fee_note LIKE '多源去重核验(%'"
        ).fetchone()[0]
        aggregator_count = conn.execute(
            "SELECT COUNT(*) FROM suppliers WHERE data_source_type = '比价聚合站' AND is_enabled = 1"
        ).fetchone()[0]
        independent_rmb_stores = conn.execute(
            "SELECT COUNT(*) FROM suppliers WHERE data_source_type IN ('独立AI数字商品店', '垂直AI代充商', '数字商品商城', '官方直营', '合法授权经销') AND supports_cny_actual = 1 AND is_enabled = 1"
        ).fetchone()[0]
        overseas_dir_sites = conn.execute(
            "SELECT COUNT(*) FROM suppliers WHERE supports_cny_actual = 0 AND is_enabled = 1"
        ).fetchone()[0]

        dump: Dict[str, Any] = {
            "schema_version": "4.0",
            "exported_at": now_iso(),
            "categories_meta": CATEGORIES_META,
            "dedup_stats": {
                "aggregator_sites": aggregator_count,
                "independent_rmb_stores": independent_rmb_stores,
                "overseas_directory_sites": overseas_dir_sites,
                "multi_verified_offers": multi_verified_offers,
            },
        }
        table_limits = {
            "products": 800,
            "suppliers": 1800,
            "sources": 260,
            "offers": 10000,
            "price_history": 6000,
            "refresh_jobs": 60,
            "refresh_logs": 300,
            "favorites": 300,
            "watch_rules": 200,
            "risk_records": 200,
        }
        for tbl, lim in table_limits.items():
            rows = conn.execute(f"SELECT * FROM {tbl} ORDER BY id DESC LIMIT ?", (lim,)).fetchall()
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
    dest.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    return dest


if __name__ == "__main__":
    p = export_snapshot(DEFAULT_DB_PATH)
    print(f"Exported V4.0 compact snapshot -> {p} ({p.stat().st_size:,} bytes)")
