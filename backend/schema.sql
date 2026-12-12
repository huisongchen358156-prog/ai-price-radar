PRAGMA foreign_keys = ON;
PRAGMA journal_mode = WAL;

-- 1. products: 标准商品资料（不同供应商同一商品关联到同一 standard_code，严禁混同账号类型/套餐/期限）
CREATE TABLE IF NOT EXISTS products (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    standard_code   TEXT NOT NULL UNIQUE,
    category_code   TEXT NOT NULL,          -- A_AI / B_SOFTWARE / C_EMAIL_COMM / D_SOCIAL / E_GIFT_CARD / F_CLOUD_NET
    category_name   TEXT NOT NULL,
    sub_category    TEXT NOT NULL,
    brand           TEXT NOT NULL,
    name            TEXT NOT NULL,
    plan_tier       TEXT DEFAULT '',        -- 如 Plus / Pro 100 / Max 5x / 标准版
    service_period  TEXT DEFAULT '',        -- 如 30天 / 12个月 / 按量计费 / 一次性
    account_auth_type TEXT NOT NULL,        -- 官方直营 / 合法授权分销 / 第三方自助代充 / 第三方成品号(高风险) / 礼品卡兑换码
    spec_summary    TEXT NOT NULL,
    risk_level      TEXT NOT NULL DEFAULT 'low' CHECK (risk_level IN ('low', 'medium', 'high')),
    risk_notice     TEXT DEFAULT '',
    created_at      TEXT NOT NULL
);

-- 2. suppliers: 供应商资料库
CREATE TABLE IF NOT EXISTS suppliers (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    slug                TEXT NOT NULL UNIQUE,
    name                TEXT NOT NULL,
    website_url         TEXT NOT NULL,
    domain              TEXT NOT NULL UNIQUE,
    main_categories     TEXT NOT NULL,      -- JSON array of category codes
    payment_currencies  TEXT NOT NULL,      -- JSON array e.g. ["CNY"] or ["USD"]
    supports_cny_actual INTEGER NOT NULL DEFAULT 0, -- 1=已核实支持人民币实际结算, 0=不支持(如USD-only), -1=待核查
    cny_payment_methods TEXT DEFAULT '',    -- 支付宝 / 微信支付 / 企业对公转账
    requires_login_view INTEGER NOT NULL DEFAULT 0,
    requires_manual_check INTEGER NOT NULL DEFAULT 0,
    after_sales_policy  TEXT DEFAULT '',
    refund_policy       TEXT DEFAULT '',
    supports_auto_check INTEGER NOT NULL DEFAULT 0,
    reliability_score   INTEGER NOT NULL DEFAULT 60 CHECK (reliability_score BETWEEN 0 AND 100),
    reliability_label   TEXT NOT NULL DEFAULT '中等',
    data_source_type    TEXT NOT NULL,      -- 官方直营 / 合法授权经销 / 垂直AI代充商 / 数字商品商城 / 比价聚合站
    is_enabled          INTEGER NOT NULL DEFAULT 1,
    last_visited_at     TEXT,
    anomaly_notes       TEXT DEFAULT '',
    created_at          TEXT NOT NULL
);

-- 3. sources: 数据来源与访问限制目录
CREATE TABLE IF NOT EXISTS sources (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    supplier_id         INTEGER NOT NULL,
    source_name         TEXT NOT NULL,
    source_url          TEXT NOT NULL UNIQUE,
    fetch_method        TEXT NOT NULL CHECK (fetch_method IN ('http_html', 'http_json', 'http_csv', 'manual_verify')),
    access_restrictions TEXT DEFAULT '',    -- robots.txt / 登录门槛 / 频率限制说明
    check_interval_hours INTEGER NOT NULL DEFAULT 12,
    health_status       TEXT NOT NULL DEFAULT 'unknown' CHECK (health_status IN ('healthy', 'degraded', 'failed', 'manual_only', 'unknown')),
    last_checked_at     TEXT,
    last_success_at     TEXT,
    last_error          TEXT DEFAULT '',
    is_enabled          INTEGER NOT NULL DEFAULT 1,
    FOREIGN KEY (supplier_id) REFERENCES suppliers(id) ON DELETE CASCADE
);

-- 4. offers: 当前商品报价（每条严格可追溯至 source_id + source_url + last_checked_at）
CREATE TABLE IF NOT EXISTS offers (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    offer_key           TEXT NOT NULL UNIQUE, -- 去重唯一键: supplier_id + product_id + spec_key
    product_id          INTEGER NOT NULL,
    supplier_id         INTEGER NOT NULL,
    source_id           INTEGER NOT NULL,
    title_original      TEXT NOT NULL,
    display_price       REAL,               -- NULL表示价格待核实，绝不写成0
    final_price_cny     REAL,               -- 仅当实际支持人民币付款时有值；USD-only必须为NULL，严禁换算冒充！
    fee_note            TEXT DEFAULT '',    -- 附加费/开票税费说明
    currency            TEXT NOT NULL,      -- CNY / USD / ...
    supports_cny_actual INTEGER NOT NULL DEFAULT 0, -- 1=真实支持人民币付款, 0=外币(默认过滤), -1=待核查
    cny_payment_methods TEXT DEFAULT '',
    stock_status        TEXT NOT NULL DEFAULT 'unknown' CHECK (stock_status IN ('in_stock', 'low_stock', 'out_of_stock', 'unknown')),
    stock_qty           INTEGER,
    warranty_policy     TEXT DEFAULT '',
    source_url          TEXT NOT NULL,
    data_status         TEXT NOT NULL DEFAULT '待核实' CHECK (data_status IN ('最新已核实', '最近采集', '待核实', '已过期', '来源访问失败', '已下架')),
    first_seen_at       TEXT NOT NULL,
    last_checked_at     TEXT NOT NULL,
    last_verified_at    TEXT,
    last_failure_reason TEXT DEFAULT '',
    FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE CASCADE,
    FOREIGN KEY (supplier_id) REFERENCES suppliers(id) ON DELETE CASCADE,
    FOREIGN KEY (source_id) REFERENCES sources(id) ON DELETE CASCADE
);

-- 5. price_history: 历史价格快照（首次发现建立基线，不推测之前价格）
CREATE TABLE IF NOT EXISTS price_history (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    offer_id        INTEGER NOT NULL,
    product_id      INTEGER NOT NULL,
    supplier_id     INTEGER NOT NULL,
    price_cny       REAL,
    display_price   REAL,
    currency        TEXT NOT NULL,
    stock_status    TEXT NOT NULL,
    recorded_at     TEXT NOT NULL,
    FOREIGN KEY (offer_id) REFERENCES offers(id) ON DELETE CASCADE,
    FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE CASCADE,
    FOREIGN KEY (supplier_id) REFERENCES suppliers(id) ON DELETE CASCADE
);

-- 6. refresh_jobs: 云端/手动刷新任务记录
CREATE TABLE IF NOT EXISTS refresh_jobs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_type        TEXT NOT NULL CHECK (job_type IN ('scheduled_price', 'scheduled_health', 'scheduled_discovery', 'manual_refresh', 'initial_live_verify')),
    trigger_source  TEXT NOT NULL,          -- github_actions_cron / workflow_dispatch / cli / live_search_verify
    started_at      TEXT NOT NULL,
    finished_at     TEXT,
    status          TEXT NOT NULL CHECK (status IN ('running', 'success', 'partial', 'failed')),
    total_sources   INTEGER NOT NULL DEFAULT 0,
    success_count   INTEGER NOT NULL DEFAULT 0,
    failed_count    INTEGER NOT NULL DEFAULT 0,
    updated_offers  INTEGER NOT NULL DEFAULT 0,
    summary         TEXT DEFAULT ''
);

-- 7. refresh_logs: 单源采集日志
CREATE TABLE IF NOT EXISTS refresh_logs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id          INTEGER NOT NULL,
    source_id       INTEGER NOT NULL,
    started_at      TEXT NOT NULL,
    finished_at     TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('success', 'partial', 'failed', 'skipped_manual', 'blocked')),
    fetched_count   INTEGER NOT NULL DEFAULT 0,
    upserted_count  INTEGER NOT NULL DEFAULT 0,
    duration_ms     INTEGER NOT NULL DEFAULT 0,
    error_reason    TEXT DEFAULT '',
    FOREIGN KEY (job_id) REFERENCES refresh_jobs(id) ON DELETE CASCADE,
    FOREIGN KEY (source_id) REFERENCES sources(id) ON DELETE CASCADE
);

-- 8. favorites: 我的采购清单
CREATE TABLE IF NOT EXISTS favorites (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id      INTEGER NOT NULL UNIQUE,
    target_price_cny REAL,
    verify_status   TEXT NOT NULL DEFAULT '待核查' CHECK (verify_status IN ('已核查', '待核查')),
    purchase_status TEXT NOT NULL DEFAULT '暂不购买' CHECK (purchase_status IN ('已购买', '暂不购买')),
    note            TEXT DEFAULT '',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE CASCADE
);

-- 9. watch_rules: 降价与目标价提醒规则
CREATE TABLE IF NOT EXISTS watch_rules (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id      INTEGER NOT NULL,
    rule_name       TEXT NOT NULL,
    target_price_cny REAL NOT NULL,
    require_in_stock INTEGER NOT NULL DEFAULT 1,
    is_active       INTEGER NOT NULL DEFAULT 1,
    last_triggered_at TEXT,
    created_at      TEXT NOT NULL,
    FOREIGN KEY (product_id) REFERENCES products(id) ON DELETE CASCADE
);

-- 10. risk_records: 风险与合规核查记录（账号归属/转让权限/授权风险/异常记录）
CREATE TABLE IF NOT EXISTS risk_records (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    entity_type     TEXT NOT NULL CHECK (entity_type IN ('product', 'supplier', 'offer')),
    entity_id       INTEGER NOT NULL,
    risk_category   TEXT NOT NULL,          -- 账号转让违约风险 / 封号KYC风险 / 退款限制 / 需人工核价 / USD过滤
    severity        TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'high')),
    description     TEXT NOT NULL,
    verified_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_offers_cny_filter ON offers(supports_cny_actual, data_status, final_price_cny);
CREATE INDEX IF NOT EXISTS idx_offers_product ON offers(product_id, final_price_cny);
CREATE INDEX IF NOT EXISTS idx_price_history_prod ON price_history(product_id, recorded_at);
CREATE INDEX IF NOT EXISTS idx_refresh_logs_job ON refresh_logs(job_id, status);
