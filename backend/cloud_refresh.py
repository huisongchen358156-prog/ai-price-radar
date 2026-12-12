"""
云端真实联网刷新脚本（运行于 GitHub Actions 云端容器，支持定时 Cron 与手动 workflow_dispatch 触发）
严格遵守十条采集质量保护规则：
1. 采集失败绝不覆盖旧数据，保留旧报价并标为「来源访问失败」；
2. 无法确定的价格绝不写成 0 元；
3. 缺失商品不直接判定为已下架；
4. 库存未知绝不标记为有货；
5. 不绕过验证码、登录权限或 Cloudflare 防护。
"""
import argparse
import json
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse
from urllib.robotparser import RobotFileParser

import httpx
from bs4 import BeautifulSoup

from backend.db import DEFAULT_DB_PATH, get_conn, init_and_seed_db
from backend.export_snapshot import export_snapshot
from backend.quality import (
    mark_source_failure_preserve_offers,
    now_iso,
    upsert_verified_offer,
)

USER_AGENT = "PersonalAIServicePriceRadar/1.0 (+github-actions-cloud-cron; respects-robots)"
BLOCK_MARKERS = [
    "just a moment...",
    "checking your browser before accessing",
    "cf-browser-verification",
    "challenges.cloudflare.com",
    "verify you are human",
    "请先登录",
    "captcha-delivery",
]

CNY_PRICE_RE = re.compile(r"(?:[¥￥]\s*(\d{1,5}(?:\.\d{1,4})?)|(\d{1,5}(?:\.\d{1,4})?)\s*(?:元|人民币|CNY|RMB))", re.IGNORECASE)


def check_robots(client: httpx.Client, url: str) -> bool:
    p = urlparse(url)
    robots_url = f"{p.scheme}://{p.netloc}/robots.txt"
    try:
        r = client.get(robots_url, timeout=8.0)
        if r.status_code != 200:
            return True
        rp = RobotFileParser()
        rp.parse(r.text.splitlines())
        return rp.can_fetch(USER_AGENT, url)
    except Exception:
        return True


def is_blocked(status_code: int, text: str) -> Optional[str]:
    if status_code in (401, 403, 429, 503):
        return f"HTTP {status_code} 访问受限/触发频率保护，已停止抓取并保留旧报价"
    low = (text or "")[:6000].lower()
    for m in BLOCK_MARKERS:
        if m in low:
            return f"检测到反爬/验证保护({m})，遵守合规规则不绕过，保留旧报价"
    return None


def parse_stock_strict(text: str) -> str:
    """Never guesses in_stock when stock is not explicitly stated."""
    t = (text or "").lower()
    if any(k in t for k in ("补货中", "缺货", "无货", "售罄", "out of stock", "sold out")):
        return "out_of_stock"
    if any(k in t for k in ("紧张", "少量", "low stock")):
        return "low_stock"
    if any(k in t for k in ("有货", "现货", "充足", "in stock")):
        return "in_stock"
    return "unknown"


def extract_cny_price(text: str) -> Optional[float]:
    m = CNY_PRICE_RE.search(text or "")
    if not m:
        return None
    raw = m.group(1) or m.group(2)
    try:
        v = float(raw)
        return v if 0 < v < 100000 else None
    except ValueError:
        return None


def match_existing_offers_in_html(
    html: str,
    existing_offers: List[Dict[str, Any]],
) -> List[Tuple[Dict[str, Any], float, str]]:
    """
    Re-verifies existing tracked offers against live HTML text blocks.
    Returns list of (offer_row, verified_cny_price, strict_stock_status).
    """
    soup = BeautifulSoup(html, "lxml")
    full_text = soup.get_text("\n", strip=True)
    lines = [ln.strip() for ln in full_text.splitlines() if ln.strip()]
    matched: List[Tuple[Dict[str, Any], float, str]] = []

    for off in existing_offers:
        # Build strict keyword probes from product name / spec
        title = off["title_original"]
        key_part = title.split("｜")[0].strip()
        if len(key_part) < 4:
            continue
        for idx, ln in enumerate(lines):
            if key_part.lower() in ln.lower():
                window = " ".join(lines[max(0, idx - 1): min(len(lines), idx + 3)])
                p = extract_cny_price(window)
                if p is not None:
                    stk = parse_stock_strict(window)
                    matched.append((off, p, stk))
                    break
    return matched


def run_cloud_refresh(job_type: str = "scheduled_price", trigger_source: str = "github_actions_cron", db_path: Optional[Path] = None) -> Dict[str, Any]:
    init_and_seed_db(db_path)
    conn = get_conn(db_path)
    started = now_iso()

    try:
        sources = conn.execute(
            """SELECT src.*, sup.name AS supplier_name, sup.cny_payment_methods, sup.supports_cny_actual
               FROM sources src
               JOIN suppliers sup ON sup.id = src.supplier_id
               WHERE src.is_enabled = 1 AND sup.is_enabled = 1
               ORDER BY src.id ASC"""
        ).fetchall()

        job_cur = conn.execute(
            """INSERT INTO refresh_jobs (job_type, trigger_source, started_at, status, total_sources)
               VALUES (?, ?, ?, 'running', ?)""",
            (job_type, trigger_source, started, len(sources)),
        )
        job_id = job_cur.lastrowid
        conn.commit()

        success_cnt = 0
        failed_cnt = 0
        total_upserted = 0

        with httpx.Client(
            headers={"User-Agent": USER_AGENT, "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"},
            timeout=20.0,
            follow_redirects=True,
        ) as client:
            for src in sources:
                s_start = now_iso()
                t0 = time.monotonic()

                if src["fetch_method"] == "manual_verify":
                    conn.execute(
                        """INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                           VALUES (?, ?, ?, ?, 'skipped_manual', 0, 0, 0, '人工核查数据源，按合规规则跳过自动抓取')""",
                        (job_id, src["id"], s_start, now_iso()),
                    )
                    continue

                if not check_robots(client, src["source_url"]):
                    reason = "robots.txt 限制自动抓取，保留旧报价并跳过"
                    mark_source_failure_preserve_offers(conn, src["id"], reason)
                    conn.execute(
                        """INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                           VALUES (?, ?, ?, ?, 'blocked', 0, 0, ?, ?)""",
                        (job_id, src["id"], s_start, now_iso(), int((time.monotonic() - t0) * 1000), reason),
                    )
                    failed_cnt += 1
                    continue

                try:
                    resp = client.get(src["source_url"])
                    blk = is_blocked(resp.status_code, resp.text)
                    if blk:
                        mark_source_failure_preserve_offers(conn, src["id"], blk)
                        conn.execute(
                            """INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                               VALUES (?, ?, ?, ?, 'blocked', 0, 0, ?, ?)""",
                            (job_id, src["id"], s_start, now_iso(), int((time.monotonic() - t0) * 1000), blk),
                        )
                        failed_cnt += 1
                        continue

                    if resp.status_code != 200:
                        reason = f"HTTP {resp.status_code}，保留旧报价"
                        mark_source_failure_preserve_offers(conn, src["id"], reason)
                        conn.execute(
                            """INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                               VALUES (?, ?, ?, ?, 'failed', 0, 0, ?, ?)""",
                            (job_id, src["id"], s_start, now_iso(), int((time.monotonic() - t0) * 1000), reason),
                        )
                        failed_cnt += 1
                        continue

                    # Source reachable -> re-verify tracked offers without ever deleting missing ones!
                    existing = [
                        dict(r)
                        for r in conn.execute("SELECT * FROM offers WHERE source_id = ?", (src["id"],)).fetchall()
                    ]
                    matched = match_existing_offers_in_html(resp.text, existing)
                    up_cnt = 0
                    ts_now = now_iso()
                    for off, new_price, new_stk in matched:
                        oid = upsert_verified_offer(
                            conn,
                            product_id=off["product_id"],
                            supplier_id=off["supplier_id"],
                            source_id=off["source_id"],
                            title_original=off["title_original"],
                            spec_hint=off["title_original"],
                            display_price=new_price,
                            currency=off["currency"],
                            supports_cny_actual=off["supports_cny_actual"],
                            cny_payment_methods=off["cny_payment_methods"],
                            stock_status=new_stk if new_stk != "unknown" else off["stock_status"],
                            stock_qty=off["stock_qty"],
                            warranty_policy=off["warranty_policy"],
                            source_url=off["source_url"],
                            data_status="最近采集",
                            fee_note=off["fee_note"],
                            checked_at=ts_now,
                            offer_key_override=off["offer_key"],
                        )
                        if oid:
                            up_cnt += 1

                    conn.execute(
                        """UPDATE sources SET health_status = 'healthy', last_checked_at = ?, last_success_at = ?, last_error = ''
                           WHERE id = ?""",
                        (ts_now, ts_now, src["id"]),
                    )
                    conn.execute(
                        "UPDATE suppliers SET last_visited_at = ? WHERE id = ?",
                        (ts_now, src["supplier_id"]),
                    )
                    log_st = "success" if up_cnt > 0 or not existing else "partial"
                    note = "" if up_cnt > 0 else "网页访问正常(HTTP 200)，但静态结构变化未匹配到价格，已保留旧报价"
                    conn.execute(
                        """INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        (job_id, src["id"], s_start, now_iso(), log_st, len(matched), up_cnt, int((time.monotonic() - t0) * 1000), note),
                    )
                    success_cnt += 1
                    total_upserted += up_cnt

                except Exception as exc:
                    reason = f"网络异常({exc})，已保留旧报价"
                    mark_source_failure_preserve_offers(conn, src["id"], reason)
                    conn.execute(
                        """INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                           VALUES (?, ?, ?, ?, 'failed', 0, 0, ?, ?)""",
                        (job_id, src["id"], s_start, now_iso(), int((time.monotonic() - t0) * 1000), reason[:400]),
                    )
                    failed_cnt += 1

                # Polite rate limiting between sources
                time.sleep(1.0)

        # Mark offers older than 7 days as '已过期' without deleting them
        conn.execute(
            """UPDATE offers SET data_status = '已过期'
               WHERE data_status IN ('最新已核实', '最近采集')
                 AND (julianday('now', 'localtime') - julianday(last_checked_at)) > 7.0"""
        )

        final_status = "success" if failed_cnt == 0 else ("partial" if success_cnt > 0 else "failed")
        summary = f"云端任务完成：成功 {success_cnt} 源，失败/受限 {failed_cnt} 源，更新 {total_upserted} 条报价"
        conn.execute(
            """UPDATE refresh_jobs SET finished_at = ?, status = ?, success_count = ?, failed_count = ?, updated_offers = ?, summary = ?
               WHERE id = ?""",
            (now_iso(), final_status, success_cnt, failed_cnt, total_upserted, summary, job_id),
        )
        conn.commit()
        return {"job_id": job_id, "status": final_status, "success": success_cnt, "failed": failed_cnt, "updated": total_upserted, "summary": summary}
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--job-type", default="scheduled_price")
    parser.add_argument("--trigger", default="github_actions_cron")
    args = parser.parse_args()
    result = run_cloud_refresh(job_type=args.job_type, trigger_source=args.trigger)
    export_snapshot(DEFAULT_DB_PATH)
    print(json.dumps(result, ensure_ascii=False, indent=2))
