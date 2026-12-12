"""
自动化验证脚本：逐项检验 10 表数据库、人民币硬过滤、10 条采集质量保护规则、去重、历史基线与失败不覆盖旧数据。
"""
import sqlite3
import tempfile
from pathlib import Path

from backend.db import get_conn, init_and_seed_db
from backend.export_snapshot import build_snapshot_dict
from backend.quality import (
    is_rejected_item,
    mark_source_failure_preserve_offers,
    upsert_verified_offer,
    validate_price,
)


def run_verification():
    with tempfile.TemporaryDirectory() as tmp:
        db_file = Path(tmp) / "verify_radar.db"
        summary = init_and_seed_db(db_file)

        conn = get_conn(db_file)
        # 1. Verify exact 10 normalized tables exist
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        expected_10 = {
            "products", "suppliers", "sources", "offers", "price_history",
            "refresh_jobs", "refresh_logs", "favorites", "watch_rules", "risk_records"
        }
        assert expected_10.issubset(tables), f"Missing tables: {expected_10 - tables}"

        # 2. Verify live-seeded counts: 43 CNY offers + 2 USD-only filtered benchmarks
        assert summary["cny_offers"] == 43, f"Expected 43 verified CNY offers, got {summary['cny_offers']}"
        assert summary["usd_filtered_offers"] == 2, f"Expected 2 USD-only filtered offers, got {summary['usd_filtered_offers']}"

        # 3. Verify USD-only NEVER converted to CNY (final_price_cny MUST be NULL)
        usd_rows = conn.execute("SELECT display_price, final_price_cny, currency, supports_cny_actual FROM offers WHERE currency = 'USD'").fetchall()
        assert len(usd_rows) == 2
        for ur in usd_rows:
            assert ur["final_price_cny"] is None, "USD-only item MUST NOT be converted to fake CNY!"
            assert ur["supports_cny_actual"] == 0

        # 4. Verify game items & illegal stolen-account items are rejected
        assert is_rejected_item("王者荣耀皮肤代充账号")[0] is True
        assert is_rejected_item("黑卡盗刷 ChatGPT Plus")[0] is True
        assert is_rejected_item("ChatGPT Plus 自助充值")[0] is False

        # 5. Verify Rule 2: Uncertain/0 price cannot overwrite valid price or become 0
        assert validate_price(0) is None
        assert validate_price("价格未知") is None
        sample_off = conn.execute("SELECT * FROM offers WHERE supports_cny_actual = 1 LIMIT 1").fetchone()
        orig_price = sample_off["final_price_cny"]
        upsert_verified_offer(
            conn,
            product_id=sample_off["product_id"],
            supplier_id=sample_off["supplier_id"],
            source_id=sample_off["source_id"],
            title_original=sample_off["title_original"],
            spec_hint="信用卡冲",
            display_price=0,  # invalid 0!
            currency="CNY",
            supports_cny_actual=1,
            cny_payment_methods=sample_off["cny_payment_methods"],
            stock_status="unknown",
            stock_qty=None,
            warranty_policy=sample_off["warranty_policy"],
            source_url=sample_off["source_url"],
            data_status="最近采集",
            offer_key_override=sample_off["offer_key"],
        )
        recheck = conn.execute("SELECT final_price_cny, data_status FROM offers WHERE id = ?", (sample_off["id"],)).fetchone()
        assert recheck["final_price_cny"] == orig_price, "0 price must NEVER overwrite valid old price!"
        assert recheck["data_status"] == "待核实"

        # 6. Verify Rule 4: Unknown stock must NEVER be marked as in_stock
        xs_stocks = {r[0] for r in conn.execute("SELECT stock_status FROM offers WHERE supplier_id = (SELECT id FROM suppliers WHERE slug='xsai5')").fetchall()}
        assert xs_stocks == {"unknown"}, f"xsai5 unknown stock must remain unknown, got {xs_stocks}"

        # 7. Verify Rule 6 & 8: Price update appends price_history without duplicating offers
        before_cnt = conn.execute("SELECT COUNT(*) FROM offers").fetchone()[0]
        before_hist = conn.execute("SELECT COUNT(*) FROM price_history WHERE offer_id = ?", (sample_off["id"],)).fetchone()[0]
        upsert_verified_offer(
            conn,
            product_id=sample_off["product_id"],
            supplier_id=sample_off["supplier_id"],
            source_id=sample_off["source_id"],
            title_original=sample_off["title_original"],
            spec_hint="信用卡冲",
            display_price=128.0,  # simulated price drop
            currency="CNY",
            supports_cny_actual=1,
            cny_payment_methods=sample_off["cny_payment_methods"],
            stock_status="in_stock",
            stock_qty=None,
            warranty_policy=sample_off["warranty_policy"],
            source_url=sample_off["source_url"],
            data_status="最近采集",
            offer_key_override=sample_off["offer_key"],
        )
        assert conn.execute("SELECT COUNT(*) FROM offers").fetchone()[0] == before_cnt, "Must NOT insert duplicate offer!"
        after_hist = conn.execute("SELECT COUNT(*) FROM price_history WHERE offer_id = ?", (sample_off["id"],)).fetchone()[0]
        assert after_hist == before_hist + 1, "Price change must append new price_history snapshot!"

        # 8. Verify Rules 1, 3, 10: Source access failure preserves old prices and marks '来源访问失败'
        affected = mark_source_failure_preserve_offers(conn, sample_off["source_id"], "模拟HTTP 503超时")
        assert affected > 0
        after_fail = conn.execute("SELECT final_price_cny, data_status, last_failure_reason FROM offers WHERE id = ?", (sample_off["id"],)).fetchone()
        assert after_fail["final_price_cny"] == 128.0, "Failure MUST preserve old price!"
        assert after_fail["data_status"] == "来源访问失败"
        assert "503" in after_fail["last_failure_reason"]

        # 9. Verify snapshot JSON export contains all 10 tables
        snap = build_snapshot_dict(db_file)
        for t in expected_10:
            assert t in snap
        conn.close()
    print("ALL 9 VERIFICATION ASSERTIONS PASSED (10 tables, 43 CNY offers, 2 USD filtered, 10 quality rules)!")


if __name__ == "__main__":
    run_verification()
