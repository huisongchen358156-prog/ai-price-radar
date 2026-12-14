import json
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

from backend.db import CATEGORIES_META, DEFAULT_DB_PATH, get_conn
from backend.quality import now_iso

BASE_DIR = Path(__file__).resolve().parent.parent
SNAPSHOT_OUT = BASE_DIR / "docs" / "data" / "radar_snapshot.json"

MAX_OFFERS_PER_PRODUCT = 35

_AGG_HOSTS = (
    "shuita.xyz", "aiapiprice.com", "priceai.club", "aiprice.club",
    "aiprice.top", "aibijia.top", "aibijia.vip", "daichongbijia.com",
    "airadar.vip", "biwu.ai", "openprice.club", "openprice.cc",
    "jiayl.cc", "boaile.com", "aiprice.io", "cardnav.online",
    "roohome.cn", "aifeeradar.com", "getcheapai.com", "grokcode.cn",
    "aidingyue.cc", "quanqusou.com", "aibijia.org", "priceai.io",
    "pk.upsui.com", "aihuiyuan.club", "9aib.com", "aipricegood.com",
    "aipricedb.com", "pickaiplan.com", "ai.pricememo.cn",
)


def _offer_rank_key(o: Dict[str, Any]) -> tuple:
    stk = o.get("stock_status") or "unknown"
    stk_rank = 0 if stk == "in_stock" else (1 if stk == "low_stock" else (2 if stk == "unknown" else 3))
    url = (o.get("source_url") or "").lower()
    is_direct = 0 if (url.startswith("http") and not any(h in url for h in _AGG_HOSTS)) else 1
    price = o.get("final_price_cny")
    price_val = float(price) if price is not None else 999999.0
    return (stk_rank, is_direct, price_val)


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
            "schema_version": "8.1",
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
            "products": 1000,
            "suppliers": 2500,
            "sources": 260,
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

        # Per-product cap on offers so mobile browsers stay fast even with 10,000+ DB rows
        all_offers = [dict(r) for r in conn.execute("SELECT * FROM offers ORDER BY id DESC LIMIT 20000").fetchall()]
        by_prod: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
        for o in all_offers:
            by_prod[o["product_id"]].append(o)

        capped_offers: List[Dict[str, Any]] = []
        for pid, olist in by_prod.items():
            olist.sort(key=_offer_rank_key)
            capped_offers.extend(olist[:MAX_OFFERS_PER_PRODUCT])

        dump["offers"] = capped_offers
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
    print(f"Exported V8.0 compact snapshot -> {p} ({p.stat().st_size:,} bytes)")
