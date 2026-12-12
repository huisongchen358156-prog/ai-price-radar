import hashlib
import re
import sqlite3
from datetime import datetime
from typing import Any, Dict, Optional, Tuple

VALID_DATA_STATUSES = (
    "最新已核实",
    "最近采集",
    "待核实",
    "已过期",
    "来源访问失败",
    "已下架",
)

# Strictly exclude game accounts/equipment & illegal stolen/black-card items
GAME_EXCLUDE_RE = re.compile(
    r"王者荣耀|原神|和平精英|英雄联盟|绝地求生|steam游戏|游戏账号|游戏装备|游戏代练|游戏点卡|手游号|端游号|cf账号|dnf金币|魔兽金币",
    re.IGNORECASE,
)
ILLEGAL_RE = re.compile(
    r"黑卡|盗刷|料子|cvv|撞库|扫号|盗号|窃取|泄露凭据|社工库|洗钱|跑分",
    re.IGNORECASE,
)


def now_iso() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def is_rejected_item(title: str, description: str = "") -> Tuple[bool, str]:
    text = f"{title} {description}"
    if ILLEGAL_RE.search(text):
        return True, "触发违规/盗号/黑卡过滤规则，已拒绝收录"
    if GAME_EXCLUDE_RE.search(text):
        return True, "属于游戏账号/游戏装备类商品，按范围要求排除"
    return False, ""


def validate_price(price: Any) -> Optional[float]:
    """Rule 2: Uncertain or <=0 price must NEVER be stored as 0 CNY."""
    if price is None or price == "":
        return None
    try:
        val = float(str(price).replace("¥", "").replace("￥", "").replace("$", "").replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    if val <= 0 or val > 100000:
        return None
    return round(val, 4) if val < 1 else round(val, 2)


def normalize_stock_status(raw_status: Optional[str], qty: Optional[int] = None) -> Tuple[str, Optional[int]]:
    """Rule 4: Unknown stock must NEVER be marked as in_stock."""
    if qty is not None:
        if qty <= 0:
            return "out_of_stock", 0
        if qty <= 5:
            return "low_stock", qty
        return "in_stock", qty
    s = (raw_status or "").strip().lower()
    if s in ("in_stock", "有货", "现货", "充足"):
        return "in_stock", None
    if s in ("low_stock", "紧张", "少量"):
        return "low_stock", None
    if s in ("out_of_stock", "补货中", "缺货", "无货", "售罄"):
        return "out_of_stock", 0
    return "unknown", None


def compute_offer_key(supplier_id: int, product_id: int, spec_hint: str) -> str:
    """Rule 6: Deterministic deduplication key preventing duplicate inserts."""
    raw = f"{supplier_id}|{product_id}|{spec_hint.strip().lower()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def enforce_rmb_settlement_rule(
    display_price: Optional[float],
    currency: str,
    supports_cny_actual: int,
    fee_multiplier: float = 1.0,
) -> Tuple[Optional[float], int]:
    """
    Section 4 Hard Rule:
    - Only offers verified to support actual CNY payment get final_price_cny.
    - USD-only offers MUST keep final_price_cny = None and supports_cny_actual = 0.
    - NEVER convert USD into CNY to fake CNY payment support!
    """
    cur = (currency or "CNY").upper()
    if cur == "RMB":
        cur = "CNY"
    if supports_cny_actual == 1 and cur == "CNY" and display_price is not None:
        final_cny = round(display_price * fee_multiplier, 4) if display_price < 1 else round(display_price * fee_multiplier, 2)
        return final_cny, 1
    if cur != "CNY" and supports_cny_actual != 1:
        return None, 0
    return None, -1


def upsert_verified_offer(
    conn: sqlite3.Connection,
    *,
    product_id: int,
    supplier_id: int,
    source_id: int,
    title_original: str,
    spec_hint: str,
    display_price: Any,
    currency: str,
    supports_cny_actual: int,
    cny_payment_methods: str,
    stock_status: str,
    stock_qty: Optional[int],
    warranty_policy: str,
    source_url: str,
    data_status: str,
    fee_note: str = "",
    checked_at: Optional[str] = None,
    offer_key_override: Optional[str] = None,
) -> Optional[int]:
    """
    Safely upserts an offer while strictly enforcing:
    - No game/illegal items
    - No 0-price overwrite when price is uncertain
    - No fake CNY conversion for USD-only items
    - No unknown-stock -> in_stock promotion
    - Deduplication via offer_key
    - Appending price_history baseline/snapshot only when valid price exists
    """
    rejected, _ = is_rejected_item(title_original, warranty_policy)
    if rejected:
        return None

    ts = checked_at or now_iso()
    valid_price = validate_price(display_price)
    cur = "CNY" if (currency or "").upper() in ("CNY", "RMB") else (currency or "USD").upper()
    final_cny, cny_flag = enforce_rmb_settlement_rule(valid_price, cur, supports_cny_actual)
    stk_st, stk_q = normalize_stock_status(stock_status, stock_qty)

    effective_status = data_status if data_status in VALID_DATA_STATUSES else "待核实"
    if valid_price is None:
        effective_status = "待核实"

    offer_key = offer_key_override or compute_offer_key(supplier_id, product_id, spec_hint or title_original)
    existing = conn.execute("SELECT * FROM offers WHERE offer_key = ?", (offer_key,)).fetchone()

    if existing:
        # Rule 1 & 2: Never wipe an existing valid price with None/0
        keep_display = valid_price if valid_price is not None else existing["display_price"]
        keep_final_cny = final_cny if valid_price is not None else existing["final_price_cny"]
        verified_ts = ts if effective_status in ("最新已核实", "最近采集") else existing["last_verified_at"]

        conn.execute(
            """UPDATE offers SET
               title_original = ?, display_price = ?, final_price_cny = ?, fee_note = ?,
               currency = ?, supports_cny_actual = ?, cny_payment_methods = ?,
               stock_status = ?, stock_qty = ?, warranty_policy = ?, source_url = ?,
               data_status = ?, last_checked_at = ?, last_verified_at = ?, last_failure_reason = ''
               WHERE id = ?""",
            (
                title_original, keep_display, keep_final_cny, fee_note,
                cur, cny_flag, cny_payment_methods,
                stk_st, stk_q, warranty_policy, source_url,
                effective_status, ts, verified_ts, existing["id"],
            ),
        )
        offer_id = existing["id"]
        # Snapshot price_history if price changed or no snapshot today
        if valid_price is not None:
            last_hist = conn.execute(
                "SELECT price_cny, display_price, recorded_at FROM price_history WHERE offer_id = ? ORDER BY id DESC LIMIT 1",
                (offer_id,),
            ).fetchone()
            same_day = last_hist and last_hist["recorded_at"][:10] == ts[:10]
            price_changed = (not last_hist) or (last_hist["display_price"] != valid_price)
            if price_changed or not same_day:
                conn.execute(
                    """INSERT INTO price_history (offer_id, product_id, supplier_id, price_cny, display_price, currency, stock_status, recorded_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (offer_id, product_id, supplier_id, final_cny, valid_price, cur, stk_st, ts),
                )
        return offer_id
    else:
        verified_ts = ts if effective_status in ("最新已核实", "最近采集") else None
        cursor = conn.execute(
            """INSERT INTO offers
               (offer_key, product_id, supplier_id, source_id, title_original,
                display_price, final_price_cny, fee_note, currency, supports_cny_actual,
                cny_payment_methods, stock_status, stock_qty, warranty_policy,
                source_url, data_status, first_seen_at, last_checked_at, last_verified_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                offer_key, product_id, supplier_id, source_id, title_original,
                valid_price, final_cny, fee_note, cur, cny_flag,
                cny_payment_methods, stk_st, stk_q, warranty_policy,
                source_url, effective_status, ts, ts, verified_ts,
            ),
        )
        offer_id = cursor.lastrowid
        # Establish initial price baseline on first discovery (never fabricate earlier history)
        if valid_price is not None:
            conn.execute(
                """INSERT INTO price_history (offer_id, product_id, supplier_id, price_cny, display_price, currency, stock_status, recorded_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (offer_id, product_id, supplier_id, final_cny, valid_price, cur, stk_st, ts),
            )
        return offer_id


def mark_source_failure_preserve_offers(
    conn: sqlite3.Connection,
    source_id: int,
    error_reason: str,
    checked_at: Optional[str] = None,
) -> int:
    """
    Rules 1, 3, 10:
    When a source cannot be fetched, NEVER delete or overwrite old prices or mark items delisted!
    Preserve all old prices and mark their status as '来源访问失败' with failure reason.
    """
    ts = checked_at or now_iso()
    conn.execute(
        """UPDATE sources SET health_status = 'failed', last_checked_at = ?, last_error = ?
           WHERE id = ?""",
        (ts, error_reason[:400], source_id),
    )
    cur = conn.execute(
        """UPDATE offers SET data_status = '来源访问失败', last_checked_at = ?, last_failure_reason = ?
           WHERE source_id = ?""",
        (ts, error_reason[:300], source_id),
    )
    return cur.rowcount
