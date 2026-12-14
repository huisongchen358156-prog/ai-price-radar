"""
AI 数字服务价格雷达 V3.0 — 全网 14 大比价聚合站 + 7 家直营/官方源 · 三级智能去重引擎
运行于 GitHub Actions 云端容器（每 6 小时定时 Cron + 手动 workflow_dispatch 触发）。

核心升级（V3.0）：
  1. 多站全网覆盖（不仅限于水獭，聚合 14 家同类比价/开放数据站 + 7 家直营/官方源）：
     - 开放 JSON/CSV 聚合源：水獭 Shuita、AI API Price、PriceAI (priceai.club)、OpenPrice (openprice.club)、AI Price Memory (GitHub开源)
     - 公开网页/Next.js 比价聚合源：OpenPrice (openprice.cc)、价引力 (jiayl.cc)、伯AI乐 (boaile.com)、
       AIPrice 现货 (aiprice.io)、卡网大全 (cardnav.online)、RooHome (roohome.cn)、
       AIFeeRadar (aifeeradar.com)、GetCheapAI (getcheapai.com，严守仅CNY)、GrokCode (grokcode.cn)
     - 原有 7 家直营/官方源：贝果科技、GETGPT Pro、星算AI、BuyAI Online、阿里云官方、腾讯云官方、丽萨主机
  2. 真·跨站三级去重合并（彻底消灭同一店铺同一商品在多站重复刷屏）：
     - 第一级：标准商品统一归一化（无平台前缀，不同比价站的同一规格自动归入同一个 standard_code，
               同时严守「成品号 / 代充 / Team / 家庭组 / 年付 / 月付」绝不误合并）
     - 第二级：跨站店铺实体归一化（自动剔除 PRO/链动/16688/标点后缀，不同站抓到的「码愿AI PRO」与「码愿AI」归为同一店铺）
     - 第三级：同店同品报价去重 + 多源交叉核验（自动剔除跳转链接中的 ref/from/utm 追踪参数，
               合并重复报价为唯一记录，标注「✓ 多源去重核验(N站: 水獭/价引力/OpenPrice)」并统计本轮去重数）
"""
import argparse
import csv
import hashlib
import io
import json
import os
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse
from urllib.robotparser import RobotFileParser

import httpx
from bs4 import BeautifulSoup

from backend.db import DEFAULT_DB_PATH, get_conn, init_and_seed_db
from backend.export_snapshot import export_snapshot
from backend.quality import (
    is_rejected_item,
    mark_source_failure_preserve_offers,
    normalize_stock_status,
    now_iso,
    upsert_verified_offer,
    validate_price,
)

USER_AGENT = "PersonalAIServicePriceRadar/8.1 (+github-actions-cloud-cron; multi-source-dedup)"
BLOCK_MARKERS = [
    "just a moment...",
    "checking your browser before accessing",
    "cf-browser-verification",
    "challenges.cloudflare.com",
    "verify you are human",
    "请先登录",
    "captcha-delivery",
]
PRICE_WITH_CUR_RE = re.compile(
    r"(?:(?P<sym>[¥￥$€£]|CNY|RMB|USD|HKD|EUR)\s*(?P<p1>\d{1,5}(?:\.\d{1,4})?)|(?P<p2>\d{1,5}(?:\.\d{1,4})?)\s*(?P<unit>元|人民币|CNY|RMB|USD|美元|港币|HKD))",
    re.IGNORECASE,
)
TRACKING_QUERY_KEYS = {
    "ref", "from", "source", "via", "aff", "invite", "code", "utm_source",
    "utm_medium", "utm_campaign", "utm_content", "utm_term", "channel", "s",
}

# 14 Real Peer Aggregator Sites like Shuita (priceai_club already in db.py, updated here too)
AGGREGATOR_REGISTRY: List[Dict[str, Any]] = [
    {
        "slug": "shuita_aggregator", "short_tag": "水獭",
        "name": "水獭 Shuita（全网比价聚合源）",
        "website_url": "https://shuita.xyz/", "domain": "shuita.xyz",
        "source_url": "https://shuita.xyz/api/mcp/index.json",
        "fetch_method": "http_json", "adapter": "shuita",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD", "F_CLOUD_NET"],
        "score": 90, "notes": "160+店铺公开MCP只读JSON切片，含AI/邮箱/IP/虚拟卡/AppleID/社媒及30天走势",
    },
    {
        "slug": "aiapiprice_aggregator", "short_tag": "AIAPIPrice",
        "name": "AI API Price（全网订阅报价聚合）",
        "website_url": "https://aiapiprice.com/", "domain": "aiapiprice.com",
        "source_url": "https://aiapiprice.com/api/index.json",
        "fetch_method": "http_json", "adapter": "aiapiprice",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD"],
        "score": 88, "notes": "公开 /api/index.json 与 /api/quotes/*.json 报价聚合接口",
    },
    {
        "slug": "openprice_club", "short_tag": "OpenPrice开放",
        "name": "OpenPrice 开放数据（openprice.club）",
        "website_url": "https://openprice.club/open-data", "domain": "openprice.club",
        "source_url": "https://openprice.club/open-data",
        "fetch_method": "http_json", "adapter": "opendata_plans",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM", "E_GIFT_CARD"],
        "score": 89, "notes": "CC BY 4.0 每小时更新 /open-data/plans.json 与 plans.csv（61种标准商品）",
    },
    {
        "slug": "priceai_club", "short_tag": "PriceAI",
        "name": "AI价网 / PriceAI 开放数据",
        "website_url": "https://priceai.club/open-data", "domain": "priceai.club",
        "source_url": "https://priceai.club/open-data",
        "fetch_method": "http_json", "adapter": "opendata_plans",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM"],
        "score": 90, "notes": "每小时更新 CC BY 公开 JSON/CSV（监控千余家卡网店铺实时有货最低价）",
    },
    {
        "slug": "ai_price_memory", "short_tag": "AIPriceMemory",
        "name": "AI Price Memory（GitHub开源聚合）",
        "website_url": "https://github.com/BeterXie/ai_price_radar", "domain": "github.com/beterxie",
        "source_url": "https://api.github.com/repos/BeterXie/ai_price_radar/contents",
        "fetch_method": "http_json", "adapter": "github_radar",
        "cats": ["A_AI", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD", "F_CLOUD_NET"],
        "score": 85, "notes": "MIT 开源公开报价聚合数据仓库，无需密钥读取",
    },
    {
        "slug": "openprice_cc", "short_tag": "OpenPrice卡网",
        "name": "OpenPrice 卡网比价（openprice.cc）",
        "website_url": "https://www.openprice.cc/card-products", "domain": "openprice.cc",
        "source_url": "https://www.openprice.cc/card-products",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD", "F_CLOUD_NET"],
        "score": 84, "notes": "开源 AI 订阅与卡网渠道比价站，覆盖 API/账号/邮箱/社媒",
    },
    {
        "slug": "jiayl", "short_tag": "价引力",
        "name": "价引力（jiayl.cc）",
        "website_url": "https://jiayl.cc/", "domain": "jiayl.cc",
        "source_url": "https://jiayl.cc/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM", "E_GIFT_CARD"],
        "score": 85, "notes": "专注已核验、有货、费用算得清的卡网到手价，不收排名费",
    },
    {
        "slug": "boaile", "short_tag": "伯AI乐",
        "name": "伯AI乐 BoAIle（boaile.com）",
        "website_url": "https://boaile.com/deals/", "domain": "boaile.com",
        "source_url": "https://boaile.com/deals/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD"],
        "score": 83, "notes": "AI 订阅卡网比价（ChatGPT/Claude/Gemini/Grok/Muse 及辅助商品今日低价）",
    },
    {
        "slug": "aiprice_io", "short_tag": "AIPrice现货",
        "name": "AIPrice 现货雷达（aiprice.io）",
        "website_url": "https://aiprice.io/stock/", "domain": "aiprice.io",
        "source_url": "https://aiprice.io/stock/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM"],
        "score": 84, "notes": "把官方订阅价、官方API与卡网现货最低价同页对比",
    },
    {
        "slug": "cardnav", "short_tag": "卡网大全",
        "name": "卡网大全 CardNav（cardnav.online）",
        "website_url": "https://cardnav.online/", "domain": "cardnav.online",
        "source_url": "https://cardnav.online/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM", "E_GIFT_CARD"],
        "score": 82, "notes": "一站式 AI 账号与卡网商品比价聚合",
    },
    {
        "slug": "roohome", "short_tag": "RooHome",
        "name": "RooHome 现货渠道（roohome.cn）",
        "website_url": "https://www.roohome.cn/en/channels?scope=products&stock=available", "domain": "roohome.cn",
        "source_url": "https://www.roohome.cn/en/channels?scope=products&stock=available",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 82, "notes": "按现货筛选聚合 AI 订阅渠道报价",
    },
    {
        "slug": "aifeeradar", "short_tag": "AIFeeRadar",
        "name": "AIFeeRadar（aifeeradar.com）",
        "website_url": "https://aifeeradar.com/", "domain": "aifeeradar.com",
        "source_url": "https://aifeeradar.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 80, "notes": "卡网与中转站比价聚合雷达",
    },
    {
        "slug": "getcheapai", "short_tag": "GetCheapAI",
        "name": "GetCheapAI（getcheapai.com）",
        "website_url": "https://www.getcheapai.com/zh-cn/resellers", "domain": "getcheapai.com",
        "source_url": "https://www.getcheapai.com/zh-cn/resellers",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 82, "notes": "仅保留明确人民币结算报价，外币项自动按硬规则过滤",
    },
    {
        "slug": "grokcode", "short_tag": "GrokCode",
        "name": "GrokCode 比价（grokcode.cn）",
        "website_url": "https://www.grokcode.cn/", "domain": "grokcode.cn",
        "source_url": "https://www.grokcode.cn/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 78, "notes": "AI 卡网订阅与额度比价站",
    },
]


# Append 7 additional S-tier RMB Aggregators from user's uploaded directory (total: 21 RMB Aggregators!)
AGGREGATOR_REGISTRY.extend([
    {
        "slug": "aiprice_club", "short_tag": "AI价网",
        "name": "AI 价网（aiprice.club）",
        "website_url": "https://aiprice.club/", "domain": "aiprice.club",
        "source_url": "https://aiprice.club/",
        "fetch_method": "http_html", "adapter": "aiprice_club_hybrid",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD", "G_SMS_VERIFY"],
        "score": 92, "notes": "超大规模人民币比价源（公开展示约1,990家店铺/7万+报价），覆盖AI/邮箱/接码/卡网",
    },
    {
        "slug": "aiprice_terminal", "short_tag": "AIPriceTerminal",
        "name": "AI Price Terminal（aiprice.top）",
        "website_url": "https://aiprice.top/", "domain": "aiprice.top",
        "source_url": "https://aiprice.top/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM", "E_GIFT_CARD", "G_SMS_VERIFY"],
        "score": 88, "notes": "直抓16688/云猫(catfk.com)/链动小铺快照，区分AI账号、邮箱、临时接码、企业/教育邮箱、虚拟卡与API",
    },
    {
        "slug": "aibijia_top", "short_tag": "AI聚合空间",
        "name": "AI 聚合比价空间（aibijia.top）",
        "website_url": "https://aibijia.top/", "domain": "aibijia.top",
        "source_url": "https://aibijia.top/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM", "G_SMS_VERIFY"],
        "score": 87, "notes": "8万+ AI服务实时比价聚合空间，跨源汇集AI价网/水獭/BiWu.Ai/16688/云猫/链动",
    },
    {
        "slug": "aibijia_vip", "short_tag": "AI比价店铺库",
        "name": "AI 比价店铺库（aibijia.vip）",
        "website_url": "https://aibijia.vip/shops", "domain": "aibijia.vip",
        "source_url": "https://aibijia.vip/shops",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "B_SOFTWARE"],
        "score": 84, "notes": "人民币AI会员店铺与实时价格导航库",
    },
    {
        "slug": "daichongbijia", "short_tag": "权益比价",
        "name": "权益比价（daichongbijia.com）",
        "website_url": "https://daichongbijia.com/ai/", "domain": "daichongbijia.com",
        "source_url": "https://daichongbijia.com/ai/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "B_SOFTWARE"],
        "score": 88, "notes": "ChatGPT/Claude/Gemini/Grok/X代充比价，靠谱度0-100公开打分、不交密码优先",
    },
    {
        "slug": "airadar_vip", "short_tag": "AIradar",
        "name": "AIradar（airadar.vip）",
        "website_url": "https://airadar.vip/", "domain": "airadar.vip",
        "source_url": "https://airadar.vip/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 86, "notes": "按交付方式、期限和币种严格拆分的AI会员/成品号/代充比价雷达",
    },
    {
        "slug": "biwu_ai", "short_tag": "BiWu.Ai",
        "name": "BiWu.Ai 比武AI（biwu.ai）",
        "website_url": "https://biwu.ai/", "domain": "biwu.ai",
        "source_url": "https://biwu.ai/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM"],
        "score": 84, "notes": "AI账号与卡网实时比价平台",
    },
])


# V8.1: 11 Additional Core RMB Price Aggregators from user's verified directory (total: 32 RMB Aggregators)
AGGREGATOR_REGISTRY.extend([
    {
        "slug": "aidingyue", "short_tag": "AI订阅比价",
        "name": "AI 订阅比价（aidingyue.cc）",
        "website_url": "https://aidingyue.cc/", "domain": "aidingyue.cc",
        "source_url": "https://aidingyue.cc/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "E_GIFT_CARD"],
        "score": 90, "notes": "公开49家人民币商家、511条在售报价及明确支付宝/微信支付方式明细",
    },
    {
        "slug": "quanqusou", "short_tag": "全渠搜",
        "name": "全渠搜（quanqusou.com）",
        "website_url": "https://quanqusou.com/", "domain": "quanqusou.com",
        "source_url": "https://quanqusou.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "C_EMAIL_COMM", "G_SMS_VERIFY"],
        "score": 87, "notes": "成品号、代充、邮箱、接码全渠道人民币比价聚合",
    },
    {
        "slug": "aibijia_org", "short_tag": "Aibijia开源",
        "name": "Aibijia（aibijia.org）",
        "website_url": "https://aibijia.org/", "domain": "aibijia.org",
        "source_url": "https://aibijia.org/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 86, "notes": "AI 订阅比价与开源价格数据聚合",
    },
    {
        "slug": "priceai_io", "short_tag": "PriceAI_IO",
        "name": "PriceAI（priceai.io）",
        "website_url": "https://priceai.io/", "domain": "priceai.io",
        "source_url": "https://priceai.io/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 85, "notes": "独立于 priceai.club 的 AI 订阅与渠道人民币报价站",
    },
    {
        "slug": "pk_upsui", "short_tag": "铺街",
        "name": "铺街（pk.upsui.com）",
        "website_url": "https://pk.upsui.com/", "domain": "pk.upsui.com",
        "source_url": "https://pk.upsui.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "B_SOFTWARE"],
        "score": 82, "notes": "AI 账号、订阅与数字商品比价聚合（支付方式待核实）",
    },
    {
        "slug": "aihuiyuan_club", "short_tag": "AIClub",
        "name": "AI Club（aihuiyuan.club）",
        "website_url": "https://aihuiyuan.club/", "domain": "aihuiyuan.club",
        "source_url": "https://aihuiyuan.club/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 84, "notes": "AI 会员与人民币渠道报价汇总",
    },
    {
        "slug": "nine_aib", "short_tag": "就爱比9AIB",
        "name": "就爱比 9AIB（9aib.com）",
        "website_url": "https://9aib.com/", "domain": "9aib.com",
        "source_url": "https://9aib.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 85, "notes": "AI 会员、商家与订阅方案人民币比价",
    },
    {
        "slug": "aipricegood", "short_tag": "AIPriceGood",
        "name": "AI Price Good（aipricegood.com）",
        "website_url": "https://aipricegood.com/", "domain": "aipricegood.com",
        "source_url": "https://aipricegood.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 82, "notes": "AI 账号与会员报价聚合站",
    },
    {
        "slug": "aipricedb", "short_tag": "AIPricedb",
        "name": "AIPricedb（aipricedb.com）",
        "website_url": "https://aipricedb.com/", "domain": "aipricedb.com",
        "source_url": "https://aipricedb.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 84, "notes": "AI 报价、店铺与 API 人民币比价数据库",
    },
    {
        "slug": "pickaiplan", "short_tag": "PickAIPlan",
        "name": "PickAIPlan（pickaiplan.com）",
        "website_url": "https://pickaiplan.com/", "domain": "pickaiplan.com",
        "source_url": "https://pickaiplan.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 82, "notes": "AI 代充与 API 方案比价站",
    },
    {
        "slug": "ai_pricememo_web", "short_tag": "PriceMemo",
        "name": "AI Price Memory 网页版（ai.pricememo.cn）",
        "website_url": "https://ai.pricememo.cn/", "domain": "ai.pricememo.cn",
        "source_url": "https://ai.pricememo.cn/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "score": 85, "notes": "AI 价格、库存与交付方式人民币实时比价",
    },
])

# 4 Newly Added Direct Independent RMB AI Digital Goods Stores (auto-crawlable via generic_aggregator + dedup!)
INDEPENDENT_RMB_STORES: List[Dict[str, Any]] = [
    {
        "slug": "monstergoai", "short_tag": "怪兽AI",
        "name": "怪兽 AI（monstergoai.store）",
        "website_url": "https://monstergoai.store/", "domain": "monstergoai.store",
        "source_url": "https://monstergoai.store/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "B_SOFTWARE", "C_EMAIL_COMM"],
        "pay": "支付宝、微信支付、USDT",
        "score": 80, "notes": "独立数字商品店：ChatGPT/Gemini/Claude/Codex/Canva/Figma/CapCut/M365/VPN/邮箱",
    },
    {
        "slug": "gigi_ai", "short_tag": "GigiAI",
        "name": "Gigi AI（gigi.gmo888.com）",
        "website_url": "https://gigi.gmo888.com/", "domain": "gigi.gmo888.com",
        "source_url": "https://gigi.gmo888.com/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI", "D_SOCIAL"],
        "pay": "支付宝、微信支付、USDT",
        "score": 79, "notes": "独立数字商城：ChatGPT/Claude/Grok/Codex 及 Telegram/Discord 账号",
    },

    {
        "slug": "aisou_store", "short_tag": "Aisou爱搜",
        "name": "Aisou / 爱搜智充（aisou.pro / aixiamo.com）",
        "website_url": "https://aisou.pro/", "domain": "aisou.pro",
        "source_url": "https://aisou.pro/",
        "fetch_method": "http_html", "adapter": "generic_aggregator",
        "cats": ["A_AI"],
        "pay": "支付宝、微信支付",
        "score": 80, "notes": "独立自建店：专注 ChatGPT/Claude/Gemini/Grok/Cursor 账号与充值（备用入口 aixiamo.com）",
    },
]

# Underlying Card Platform (RMB) + 18 Overseas Social / SMS / Gift-Card Directory Sites (STRICTLY non-CNY isolated!)
DIRECTORY_ONLY_SITES: List[Dict[str, Any]] = [
    # Underlying RMB Card Platform
    {"slug": "catfk_platform", "name": "云猫寄售（catfk.com · 底层发卡平台）", "url": "https://catfk.com/", "domain": "catfk.com", "cats": ["A_AI", "C_EMAIL_COMM", "D_SOCIAL", "E_GIFT_CARD"], "cny": 1, "pay": "支付宝、微信支付（平台费率低至1.8%）", "dtype": "底层发卡平台", "score": 82, "notes": "与16688、链动小铺并列的国内三大底层发卡源之一，子店报价由AI Price Terminal/AI价网自动聚合"},
    # 5 Overseas Social Account Marketplaces (USD/Non-CNY — Hidden from default RMB view!)
    {"slug": "fameswap", "name": "Fameswap（海外社媒资产市场）", "url": "https://fameswap.com/browse", "domain": "fameswap.com", "cats": ["D_SOCIAL"], "cny": 0, "pay": "外币/非人民币（默认过滤）", "dtype": "海外社媒交易市场", "score": 78, "notes": "约26,700+ YouTube/TikTok/X/网站挂牌，可按原始邮箱/变现筛选；不直接支持人民币且存在平台转让风险"},
    {"slug": "playerup", "name": "PlayerUp（海外综合账号市场）", "url": "https://www.playerup.com/", "domain": "playerup.com", "cats": ["D_SOCIAL", "C_EMAIL_COMM"], "cny": 0, "pay": "外币/非人民币（默认过滤）", "dtype": "海外社媒交易市场", "score": 75, "notes": "覆盖TikTok/X/YouTube/FB/Gmail/Telegram/Reddit/Discord账号交易；仅作海外参考目录，不混入人民币比价"},
    {"slug": "swapd", "name": "SWAPD（海外社媒资产交易市场）", "url": "https://swapd.co/categories?tl=en", "domain": "swapd.co", "cats": ["D_SOCIAL"], "cny": 0, "pay": "外币/非人民币（默认过滤）", "dtype": "海外社媒交易市场", "score": 76, "notes": "覆盖FB Pages/IG/YouTube/X/广告账号/AI服务与营销资产；官方定位为海外资产中介，无人民币结算"},
    {"slug": "accsmarket", "name": "AccsMarket（海外社媒与邮箱账号市场）", "url": "https://accsmarket.com/", "domain": "accsmarket.com", "cats": ["D_SOCIAL", "C_EMAIL_COMM"], "cny": 0, "pay": "外币/非人民币（默认过滤）", "dtype": "海外社媒交易市场", "score": 72, "notes": "海外社媒账号与Gmail/Outlook/数字账号目录；非人民币且存在找回与违约封号风险"},
    {"slug": "socialtradia", "name": "Social Tradia（海外Instagram账号市场）", "url": "https://socialtradia.com/", "domain": "socialtradia.com", "cats": ["D_SOCIAL"], "cny": 0, "pay": "外币/非人民币（默认过滤）", "dtype": "海外社媒交易市场", "score": 74, "notes": "主打Instagram等社媒账号买卖；外币结算，默认不进入人民币比价"},
    # 8 SMS / Virtual Phone Number Platforms (SEPARATE G_SMS_VERIFY library, Non-CNY, directory only!)
    {"slug": "grizzlysms", "name": "Grizzly SMS（接码独立库）", "url": "https://grizzlysms.com/", "domain": "grizzlysms.com", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币/多通道（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 80, "notes": "支持150+国家OTP接码（含OpenAI/Google/TG/FB/TikTok），按国家实时展示库存与价格；仅作价格目录，不自动接码"},
    {"slug": "pvacodes", "name": "PVACodes（接码与租号独立库）", "url": "https://pvacodes.com/", "domain": "pvacodes.com", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 78, "notes": "190+国家、8,000+网站/APP临时号码及美加30天租号，支持批量/API；独立于账号库管理"},
    {"slug": "herosms", "name": "HeroSMS（全球接码独立库）", "url": "https://hero-sms.com/", "domain": "hero-sms.com", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 76, "notes": "180+国家虚拟号码接收OTP与租号，独立于账号库管理"},
    {"slug": "getsmshub", "name": "GetSMSHub（AI/社交接码独立库）", "url": "https://getsmshub.com/", "domain": "getsmshub.com", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 72, "notes": "AI/社交/电商验证码接码服务目录（非人民币）"},
    {"slug": "5sim", "name": "5SIM（全球短信验证独立库）", "url": "https://5sim.net/zh", "domain": "5sim.net", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币/多币种（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 82, "notes": "老牌全球虚拟号码OTP接码平台，支持中文界面；仅作信息目录，不自动执行接码"},
    {"slug": "sms_activate", "name": "SMS-Activate（短信验证独立库）", "url": "https://sms-activate.io/", "domain": "sms-activate.io", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币/多币种（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 80, "notes": "主流海外SMS验证与租号平台目录，独立于账号买卖库"},
    {"slug": "onlinesim", "name": "OnlineSIM（虚拟号码独立库）", "url": "https://onlinesim.io/", "domain": "onlinesim.io", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 79, "notes": "海外虚拟号码接收SMS验证服务目录，独立于账号库管理"},
    {"slug": "smsbower", "name": "SMSBower（SMS激活独立库）", "url": "https://smsbower.com/", "domain": "smsbower.com", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "外币（非默认人民币）", "dtype": "接码与虚拟号平台", "score": 74, "notes": "海外SMS激活服务目录，独立于账号库管理"},
    # 5 Overseas Multi-Currency Gift Card Platforms (Low priority, non-RMB default)
    {"slug": "bitrefill", "name": "Bitrefill（海外数字卡/礼品卡 · 低优先级）", "url": "https://www.bitrefill.com/", "domain": "bitrefill.com", "cats": ["E_GIFT_CARD"], "cny": 0, "pay": "加密货币为主（不支持人民币）", "dtype": "海外礼品卡平台", "score": 84, "notes": "6,500+礼品卡与8,000+数字卡（含OpenAI/Apple/Google Play/Amazon/eSIM），因主要加密货币支付标为低优先级"},
    {"slug": "g2a", "name": "G2A（海外多币种礼品卡市场）", "url": "https://www.g2a.com/", "domain": "g2a.com", "cats": ["E_GIFT_CARD"], "cny": 0, "pay": "多币种/外币信用卡（非人民币优先）", "dtype": "海外礼品卡平台", "score": 78, "notes": "全球数字商品与礼品卡市场；仅保留非游戏类礼品卡参考，默认从人民币比价隐藏"},
    {"slug": "eneba", "name": "Eneba（海外多币种数字卡市场）", "url": "https://www.eneba.com/", "domain": "eneba.com", "cats": ["E_GIFT_CARD"], "cny": 0, "pay": "多币种/外币（非人民币优先）", "dtype": "海外礼品卡平台", "score": 76, "notes": "海外礼品卡与数字商品比价参考（排除游戏商品，默认隐藏）"},
    {"slug": "dundle", "name": "Dundle（海外礼品卡与充值卡）", "url": "https://dundle.com/", "domain": "dundle.com", "cats": ["E_GIFT_CARD"], "cny": 0, "pay": "多币种/外币（非人民币优先）", "dtype": "海外礼品卡平台", "score": 78, "notes": "海外礼品卡与预付充值卡平台，默认从人民币比价隐藏"},
    {"slug": "recharge_com", "name": "Recharge.com（海外礼品卡与话费充值）", "url": "https://www.recharge.com/", "domain": "recharge.com", "cats": ["E_GIFT_CARD"], "cny": 0, "pay": "多币种/外币（非人民币优先）", "dtype": "海外礼品卡平台", "score": 78, "notes": "全球礼品卡与海外手机充值平台，默认从人民币比价隐藏"},
]


# V8.1: 33 Verified Alipay/WeChat Independent RMB Stores (from aidingyue.cc / user directory) + ijiema.com
DIRECTORY_ONLY_SITES.extend([
    {"slug": "laoshiren_ai", "name": "老实人 AI（laoshirenvip.com）", "url": "https://laoshirenvip.com/", "domain": "laoshirenvip.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 82, "notes": "主营 GPT、Claude、Grok（明确支持支付宝）"},
    {"slug": "ycloudshop", "name": "云端小铺（ycloudshop.com）", "url": "https://ycloudshop.com/", "domain": "ycloudshop.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 83, "notes": "主营 GPT、Claude、Gemini、Grok（支持支付宝/微信）"},
    {"slug": "yaoyao_ai", "name": "瑶瑶 AI 训练师（kw.yaoyao.chat）", "url": "https://kw.yaoyao.chat/", "domain": "kw.yaoyao.chat", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 82, "notes": "主营 GPT、Claude、Gemini、Grok（支持支付宝/微信）"},
    {"slug": "gptpro20x", "name": "闪充 AI（gptpro20x.com）", "url": "https://gptpro20x.com/", "domain": "gptpro20x.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 82, "notes": "主营 GPT 等 AI 会员（支持支付宝/微信）"},
    {"slug": "gptpro5x", "name": "GPTPro（gptpro5x.com）", "url": "https://gptpro5x.com/", "domain": "gptpro5x.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 82, "notes": "主营 GPT、Claude 等（支持支付宝/微信）"},
    {"slug": "beibei_shop", "name": "贝贝商店（bei-bei.shop）", "url": "https://bei-bei.shop/", "domain": "bei-bei.shop", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 81, "notes": "主营 GPT、Claude、Gemini、Grok（支持支付宝）"},
    {"slug": "woaimaihao", "name": "我爱买号网（woaimaihao.com）", "url": "https://woaimaihao.com/", "domain": "woaimaihao.com", "cats": ["A_AI", "C_EMAIL_COMM", "D_SOCIAL"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 82, "notes": "综合 AI 账号与会员服务交易（支持支付宝/微信）"},
    {"slug": "tdouai", "name": "土豆 AI（tdouai.top）", "url": "https://tdouai.top/", "domain": "tdouai.top", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Claude、Grok（支持支付宝）"},
    {"slug": "ai66_org", "name": "Ai66（ai66.org）", "url": "https://ai66.org/", "domain": "ai66.org", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 82, "notes": "主营 GPT、Claude、Gemini、Grok（支持支付宝/微信）"},
    {"slug": "payprm", "name": "PAYPRM（payprm.com）", "url": "https://payprm.com/", "domain": "payprm.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Gemini、Grok（支持支付宝）"},
    {"slug": "ektmalls", "name": "跨境 E 卡（ektmalls.com）", "url": "https://ektmalls.com/", "domain": "ektmalls.com", "cats": ["A_AI", "E_GIFT_CARD"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 82, "notes": "主营 GPT、Claude、Gemini、Cursor 等（支持支付宝）"},
    {"slug": "alivip_vip", "name": "aliAI（alivip.vip）", "url": "https://alivip.vip/", "domain": "alivip.vip", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Claude、Gemini、Grok（支持支付宝）"},
    {"slug": "catcard_uk", "name": "猫咔（catcard.uk）", "url": "https://catcard.uk/", "domain": "catcard.uk", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Claude、Gemini（支持支付宝）"},
    {"slug": "xingqiaosub", "name": "星桥订阅（xingqiaosub.com）", "url": "https://xingqiaosub.com/", "domain": "xingqiaosub.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 81, "notes": "主营 GPT、Claude（支持支付宝/微信）"},
    {"slug": "qingtian_shop", "name": "晴天小店（cool.cheggnow.com）", "url": "https://cool.cheggnow.com/", "domain": "cool.cheggnow.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT 服务（支持支付宝/微信）"},
    {"slug": "eleven_ai", "name": "11AI（11aix.com）", "url": "https://11aix.com/", "domain": "11aix.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Claude（支持支付宝）"},
    {"slug": "zhanghaoshang", "name": "ChatGPT 充值网（zhanghaoshang.com）", "url": "https://zhanghaoshang.com/", "domain": "zhanghaoshang.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 原账号代充（支持支付宝）"},
    {"slug": "hi_codex", "name": "Hi Codex（hi-codex.com）", "url": "https://hi-codex.com/", "domain": "hi-codex.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Gemini 与 Codex（支持支付宝）"},
    {"slug": "ccsub_net", "name": "CCSub（ccsub.net）", "url": "https://ccsub.net/", "domain": "ccsub.net", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 卡密、代充（支持支付宝/微信）"},
    {"slug": "gpt20x_com", "name": "GPT20X 商店（gpt20x.com）", "url": "https://gpt20x.com/", "domain": "gpt20x.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 81, "notes": "主营 GPT 会员与高额档（支持支付宝/微信）"},
    {"slug": "payforgpt", "name": "PayForGPT（payforgpt.com）", "url": "https://payforgpt.com/", "domain": "payforgpt.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、银行转账", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT、Claude（支持支付宝/银行转账）"},
    {"slug": "suzhe_ai", "name": "苏哲 AI（suzhe.ai）", "url": "https://suzhe.ai/", "domain": "suzhe.ai", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 81, "notes": "主营 GPT、Claude、Gemini（支持支付宝）"},
    {"slug": "yunr_org", "name": "AI 源头分销（shop.yunr.org）", "url": "https://shop.yunr.org/", "domain": "shop.yunr.org", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 81, "notes": "主营 GPT、Claude 源头分销（支持支付宝/微信）"},
    {"slug": "aliadafu", "name": "Aliada 的小卖铺（aliadafu.cc）", "url": "https://aliadafu.cc/", "domain": "aliadafu.cc", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "垂直AI代充商", "score": 80, "notes": "主营 GPT 卡密、代充（支持支付宝）"},
    {"slug": "aonir_com", "name": "AONIR（aonir.com）", "url": "https://aonir.com/", "domain": "aonir.com", "cats": ["A_AI"], "cny": 1, "pay": "微信支付", "dtype": "垂直AI代充商", "score": 80, "notes": "主营 GPT 原账号代付（支持微信）"},
    {"slug": "payforchat", "name": "PayForChat（payforchat.com）", "url": "https://payforchat.com/", "domain": "payforchat.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT、Gemini（支持支付宝/微信）"},
    {"slug": "plusgo_pro", "name": "PlusGO（plusgo.pro）", "url": "https://plusgo.pro/", "domain": "plusgo.pro", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 代充（支持支付宝/微信）"},
    {"slug": "pluscosmo", "name": "Plus 宇宙（pluscosmo.com）", "url": "https://pluscosmo.com/", "domain": "pluscosmo.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 代充（支持支付宝/微信）"},
    {"slug": "xiaoyangplus", "name": "小羊 Plus（xiaoyangplus.com）", "url": "https://xiaoyangplus.com/", "domain": "xiaoyangplus.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 代充（支持支付宝/微信）"},
    {"slug": "zhangsan_link", "name": "张三的店（zhangsan.link）", "url": "https://zhangsan.link/", "domain": "zhangsan.link", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "独立AI数字商品店", "score": 80, "notes": "主营 GPT、Claude（支持支付宝/微信）"},
    {"slug": "orion_key", "name": "Orion Key（bcai.store）", "url": "https://bcai.store/", "domain": "bcai.store", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 卡密、代充（支持支付宝/微信）"},
    {"slug": "cursorvip_shop", "name": "一颗苹果（shop.cursorvip.com）", "url": "https://shop.cursorvip.com/", "domain": "shop.cursorvip.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝", "dtype": "独立AI数字商品店", "score": 81, "notes": "主营 GPT / Cursor 等 AI 服务（支持支付宝）"},
    {"slug": "aicz123", "name": "明月 Plus（aicz123.com）", "url": "https://aicz123.com/", "domain": "aicz123.com", "cats": ["A_AI"], "cny": 1, "pay": "支付宝、微信支付", "dtype": "垂直AI代充商", "score": 81, "notes": "主营 GPT 代充（支持支付宝/微信）"},
    {"slug": "ijiema_sms", "name": "爱接码（ijiema.com · 待核实）", "url": "https://ijiema.com/", "domain": "ijiema.com", "cats": ["G_SMS_VERIFY"], "cny": 0, "pay": "待核实（国内接码参考）", "dtype": "接码与虚拟号平台", "score": 70, "notes": "国内接码服务目录（待核实人民币与可用性，独立于账号库）"},
])

AGG_SHORT_MAP = {a["slug"]: a["short_tag"] for a in AGGREGATOR_REGISTRY + INDEPENDENT_RMB_STORES}


# ============================================================
# LEVEL 1: UNIFIED CROSS-AGGREGATOR CANONICAL PRODUCT MAPPER
# (No site prefixes! Same SKU from Shuita / PriceAI / OpenPrice /
#  Jiayl / BoAIle / BigoLab maps to ONE canonical standard_code!)
# ============================================================
def _slugify(text: str, max_len: int = 44) -> str:
    s = re.sub(r"[^a-zA-Z0-9\u4e00-\u9fff]+", "_", (text or "").strip()).strip("_").lower()
    return (s or hashlib.md5((text or "x").encode("utf-8")).hexdigest()[:10])[:max_len]


def _detect_delivery_mode(hay: str) -> str:
    """Strictly separates 成品号 vs 代充 vs Team/拼车 vs 卡密."""
    if re.search(r"team|团队版|团队席位|车位|拉人", hay):
        return "TEAM"
    if re.search(r"家庭组|family|拼家庭", hay):
        return "FAMILY"
    if re.search(r"拼车|合租|共享|镜像|轮换|轮转|多人", hay):
        return "SHARED"
    if re.search(r"代充|直充|充值|续费|topup|top-up|自助充|官方充|原号升级|免密充|代开", hay):
        return "TOPUP"
    if re.search(r"成品号|成品账号|独享号|普号|老号|新号|白号|账号|account", hay):
        return "ACCOUNT"
    if re.search(r"礼品卡|gift\s*card|兑换码|cdk|卡密|激活码|积分|credits|额度", hay):
        return "CDK"
    return "STD"


def _detect_period(hay: str) -> Tuple[str, str]:
    """Returns (period_code, period_label)."""
    if re.search(r"年付|年卡|年费|12个月|一年|1年|annual|yearly", hay):
        return "12M", "12个月"
    if re.search(r"季卡|3个月|90天|quarterly", hay):
        return "3M", "3个月"
    if re.search(r"月付|月卡|30天|1个月|每月|/月|monthly", hay):
        return "30D", "30天"
    if re.search(r"周卡|7天|短期|过夜", hay):
        return "7D", "短期/7天内"
    if re.search(r"一次性|终身|永久|积分|token|礼品卡|虚拟卡|提链", hay):
        return "ONCE", "一次性/按额度"
    return "30D", "30天/按规格"


def canonicalize_product(raw_name: str, raw_sku: str = "", raw_cat: str = "", raw_desc: str = "") -> Dict[str, Any]:
    """
    Level 1 Deduplication:
    Maps ANY product from ANY aggregator into ONE unified canonical standard_code,
    matching existing V1.0 codes where applicable so direct + aggregator offers merge side-by-side!
    """
    hay = f"{raw_sku} {raw_name} {raw_cat} {raw_desc}".lower()
    mode = _detect_delivery_mode(hay)
    pcode, plabel = _detect_period(hay)

    def _pack(code: str, cat_code: str, cat_name: str, sub: str, brand: str, cname: str,
              tier: str, period: str, auth: str, risk: str, notice: str) -> Dict[str, Any]:
        return {
            "standard_code": code,
            "category_code": cat_code,
            "category_name": cat_name,
            "sub_category": sub,
            "brand": brand,
            "name": cname,
            "plan_tier": tier,
            "service_period": period,
            "account_auth_type": auth,
            "spec_summary": f"{brand} · {auth} · {period}",
            "risk_level": risk,
            "risk_notice": notice,
        }

    RISK_ACCT = "【账号买卖高风险】海外厂商条款普遍明文禁止账号转让与转售，存在封号、原号找回及风控失效风险；采购前请核对质保时长，切勿当作官方正规授权商品。"
    RISK_SHARED = "【共享/Team拆卖高风险】共享拼车或Team席位拆卖违反个人条款，存在掉车、被踢及隐私隔离风险。"
    RISK_TOPUP = "第三方渠道代充无海外厂商官方经销授权；请核对质保条款，充值后建议重置多余登录会话。"
    RISK_CLAUDE = "【极高风控】Anthropic 风控极严，跨区IP或转手成品号极易触发KYC活人验证或直接封号且上游通常不质保封号。"
    RISK_CDK = "卡密/礼品卡核销前请确认适用地区与面额，核销后通常不支持退换。"
    RISK_SMS = "接码与虚拟号码已按规范单独建库，与成品账号买卖和AI代充严格隔离；仅作公开价格比对，绝不执行自动接码。"

    # --- 0. PRIORITY-0: Independent SMS / Virtual Phone Numbers (MUST run BEFORE ChatGPT/Claude/Muse brand rules!) ---
    if re.search(r"接码|短信验证|临时号码|虚拟手机号|\botp\b|\bsms\b|代收短信", hay) and not re.search(r"阿里云|企业短信", hay):
        if re.search(r"chatgpt|openai|\bgpt\b", hay):
            return _pack("SMS_OTP_CHATGPT", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "ChatGPT 接码", "ChatGPT / OpenAI 临时接码服务（独立库）", "OpenAI接码", "按次/租用", "接码与验证服务（独立库）", "medium", RISK_SMS)
        if re.search(r"claude|anthropic", hay):
            return _pack("SMS_OTP_CLAUDE", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "Claude 接码", "Claude / Anthropic 临时接码服务（独立库）", "Claude接码", "按次/租用", "接码与验证服务（独立库）", "medium", RISK_SMS)
        if re.search(r"muse|meta", hay):
            return _pack("SMS_OTP_MUSE", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "Muse 接码", "Meta / Muse 临时接码服务（独立库）", "Muse接码", "按次/租用", "接码与验证服务（独立库）", "medium", RISK_SMS)
        if re.search(r"telegram|电报|\btg\b", hay):
            return _pack("SMS_OTP_TELEGRAM", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "Telegram 接码", "Telegram 临时接码服务（独立库）", "TG接码", "按次/租用", "接码与验证服务（独立库）", "medium", RISK_SMS)
        if re.search(r"google|gmail|gemini", hay):
            return _pack("SMS_OTP_GOOGLE", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "Google 接码", "Google / Gmail 临时接码服务（独立库）", "Google接码", "按次/租用", "接码与验证服务（独立库）", "medium", RISK_SMS)
        return _pack("SMS_OTP_VERIFY_SERVICE", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "接码 / 虚拟号", "海外临时接码 / 短信验证码服务（独立库）", "临时接码", "按次/租用", "接码与验证服务（独立库）", "medium", RISK_SMS)

    # --- 1. ChatGPT / OpenAI ---
    if re.search(r"codex.*(1000|40美|40刀)", hay):
        return _pack("CODEX_1000_CREDITS", "A_AI", "A. AI 服务", "API / Token / Credits", "OpenAI Codex", "Codex 弹性额度补充包（1000积分 / $40档）", "1000积分", "按额度消耗", "卡密自助兑换", "low", RISK_CDK)
    if re.search(r"codex.*(500|20美|20刀)", hay):
        return _pack("CODEX_500_CREDITS", "A_AI", "A. AI 服务", "API / Token / Credits", "OpenAI Codex", "Codex 弹性额度补充包（500积分 / $20档）", "500积分", "按额度消耗", "卡密自助兑换", "low", RISK_CDK)
    if re.search(r"codex.*(250|10美|10刀)", hay):
        return _pack("CODEX_250_CREDITS", "A_AI", "A. AI 服务", "API / Token / Credits", "OpenAI Codex", "Codex 弹性额度补充包（250积分 / $10档）", "250积分", "按额度消耗", "卡密自助兑换", "low", RISK_CDK)
    if re.search(r"(chatgpt|gpt).*pro.*(200|20x|20倍)", hay):
        if mode == "ACCOUNT":
            return _pack("CHATGPT_PRO200_ACCOUNT_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Pro 200 成品账号（30天）", "Pro 200 成品号", "30天", "第三方成品号（高违约风险）", "high", RISK_ACCT)
        return _pack("CHATGPT_PRO200_TOPUP_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Pro 200（20x 档）代充（30天）", "Pro 200", "30天", "第三方自助代充（原账号升级）", "medium", RISK_TOPUP)
    if re.search(r"(chatgpt|gpt).*pro.*(100|5x|10x|5倍|10倍)|\bgpt\s*pro\b|chatgpt\s*pro", hay):
        if mode == "ACCOUNT":
            return _pack("CHATGPT_PRO100_ACCOUNT_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Pro 100 成品账号（30天）", "Pro 100 成品号", "30天", "第三方成品号（高违约风险）", "high", RISK_ACCT)
        return _pack("CHATGPT_PRO100_TOPUP_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Pro 100（5x/10x 档）代充（30天）", "Pro 100", "30天", "第三方自助代充（原账号升级）", "medium", RISK_TOPUP)
    if re.search(r"(chatgpt|gpt).*team", hay):
        return _pack(f"CHATGPT_TEAM_{pcode}", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", f"ChatGPT Team 团队席位 / 母号（{plabel}）", "Team", plabel, "第三方共享/Team车位（高风控）", "high", RISK_SHARED)
    if re.search(r"(chatgpt|gpt).*go\b", hay):
        return _pack("CHATGPT_GO_TOPUP_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Go 入门订阅（30天）", "Go", "30天", "第三方自助代充", "medium", RISK_TOPUP)
    if re.search(r"(chatgpt|gpt).*plus|plus\s*会员|plus\s*代充|plus\s*成品", hay):
        if mode == "SHARED":
            return _pack("CHATGPT_PLUS_SHARED_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Plus 拼车 / 镜像共享（30天）", "Plus 拼车", "30天", "第三方共享/拼车（高风控）", "high", RISK_SHARED)
        if mode == "ACCOUNT":
            return _pack("CHATGPT_PLUS_ACCOUNT_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Plus 成品账号（30天）", "Plus 成品号", "30天", "第三方成品号（高违约风险）", "high", RISK_ACCT)
        if pcode == "12M":
            return _pack("CHATGPT_PLUS_TOPUP_12M", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Plus 会员年付代充（12个月）", "Plus 年付", "12个月", "第三方自助代充（原账号升级）", "medium", RISK_TOPUP)
        return _pack("CHATGPT_PLUS_TOPUP_30D", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT Plus 会员自助代充（30天）", "Plus", "30天", "第三方自助代充（原账号升级）", "medium", RISK_TOPUP)
    if re.search(r"(chatgpt|gpt).*(普号|普通号|免费号|白号|基础号|账号)", hay):
        return _pack("CHATGPT_FREE_ACCOUNT", "A_AI", "A. AI 服务", "ChatGPT 相关服务", "ChatGPT", "ChatGPT 基础普号 / 独享新号", "基础普号", "一次性", "第三方成品号（高违约风险）", "high", RISK_ACCT)

    # --- 2. Claude ---
    if re.search(r"claude.*max.*20x|claude.*20x", hay):
        if mode == "ACCOUNT":
            return _pack("CLAUDE_MAX20X_ACCOUNT_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Max 20x 成品账号（30天）", "Max 20x 成品号", "30天", "第三方成品号（极高风险）", "high", RISK_CLAUDE)
        return _pack("CLAUDE_MAX20X_TOPUP_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Max 20x 自助代充（30天）", "Max 20x", "30天", "第三方自助代充（iOS订阅）", "high", RISK_CLAUDE)
    if re.search(r"claude.*max.*5x|claude.*5x|claude.*max", hay):
        if mode == "ACCOUNT":
            return _pack("CLAUDE_MAX5X_ACCOUNT_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Max 5x 成品账号（30天）", "Max 5x 成品号", "30天", "第三方成品号（极高风险）", "high", RISK_CLAUDE)
        return _pack("CLAUDE_MAX5X_TOPUP_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Max 5x 自助代充（30天）", "Max 5x", "30天", "第三方自助代充（iOS订阅）", "high", RISK_CLAUDE)
    if re.search(r"claude", hay):
        if mode == "SHARED":
            return _pack("CLAUDE_PRO_SHARED_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Pro 拼车 / 镜像共享（30天）", "Pro 拼车", "30天", "第三方共享/拼车（极高风险）", "high", RISK_CLAUDE)
        if mode == "ACCOUNT":
            return _pack("CLAUDE_PRO_ACCOUNT_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Pro 成品账号（30天）", "Pro 成品号", "30天", "第三方成品号（极高风险）", "high", RISK_CLAUDE)
        return _pack("CLAUDE_PRO_TOPUP_30D", "A_AI", "A. AI 服务", "Claude 相关服务", "Claude", "Claude Pro 会员自助代充（30天）", "Pro", "30天", "第三方自助代充", "high", RISK_CLAUDE)

    # --- 3. Gemini ---
    if re.search(r"gemini.*ultra.*(20x|200)", hay):
        return _pack("GEMINI_ULTRA20X_TOPUP_30D", "A_AI", "A. AI 服务", "Gemini 相关服务", "Gemini", "Gemini Google AI Ultra 20x（$200档）代充（30天）", "Ultra 20x", "30天", "第三方自助代充（iOS通道）", "medium", RISK_TOPUP)
    if re.search(r"gemini.*ultra", hay):
        return _pack("GEMINI_ULTRA5X_TOPUP_30D", "A_AI", "A. AI 服务", "Gemini 相关服务", "Gemini", "Gemini Google AI Ultra 5x（$100档）代充（30天）", "Ultra 5x", "30天", "第三方自助代充（iOS通道）", "medium", RISK_TOPUP)
    if re.search(r"gemini|google\s*ai\s*pro|antigravity|反重力", hay):
        if mode == "FAMILY":
            return _pack("GEMINI_FAMILY_SLOT", "A_AI", "A. AI 服务", "Gemini 相关服务", "Gemini", "Gemini Pro 家庭组车位", "家庭组", plabel, "第三方家庭组车位（高风控）", "high", RISK_SHARED)
        if mode == "ACCOUNT" or pcode == "12M":
            return _pack("GEMINI_PRO_ACCOUNT_12M", "A_AI", "A. AI 服务", "Gemini 相关服务", "Gemini", f"Gemini Pro 成品号 / 学生优惠号（{plabel}）", "AI Pro 成品号", plabel, "第三方成品号（高违约风险）", "high", RISK_ACCT)
        return _pack("GEMINI_PRO_TOPUP_30D", "A_AI", "A. AI 服务", "Gemini 相关服务", "Gemini", "Gemini Google AI Pro（$20档）自助代充（30天）", "AI Pro", "30天", "第三方自助代充", "medium", RISK_TOPUP)

    # --- 4. Other Major AI Tools & Creative Platforms ---
    if re.search(r"\bmuse\b|meta\s*muse", hay):
        return _pack("MUSE_AI_ACCOUNT_1B", "A_AI", "A. AI 服务", "AI 编程工具", "Muse AI", "Muse AI 成品号（含高额 Token）", "Token成品号", "一次性/按额度", "第三方成品号（极高风险）", "high", RISK_ACCT)
    if re.search(r"grok", hay):
        if mode == "ACCOUNT":
            return _pack("GROK_ACCOUNT_30D", "A_AI", "A. AI 服务", "Grok 相关服务", "Grok", "Grok / SuperGrok 成品账号（30天）", "Grok 成品号", "30天", "第三方成品号（高违约风险）", "high", RISK_ACCT)
        return _pack("GROK_SUPER_30D", "A_AI", "A. AI 服务", "Grok 相关服务", "Grok", "Grok / SuperGrok 会员代充（30天）", "SuperGrok", "30天", "第三方代充/订阅服务", "medium", RISK_TOPUP)
    if re.search(r"cursor", hay):
        if mode == "TOPUP":
            return _pack("CURSOR_PRO_TOPUP_30D", "A_AI", "A. AI 服务", "AI 编程工具", "Cursor", "Cursor Pro 会员自助代充（30天）", "Pro 代充", "30天", "第三方自助代充", "medium", RISK_TOPUP)
        return _pack("CURSOR_PRO_ACCOUNT_30D", "A_AI", "A. AI 服务", "AI 编程工具", "Cursor", "Cursor Pro 独享成品账号（30天）", "Pro 成品号", "30天", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"\bkiro\b", hay):
        return _pack("KIRO_PRO_ACCOUNT", "A_AI", "A. AI 服务", "AI 编程工具", "Kiro", "Kiro Pro AI 编程账号 / 会员", "Kiro Pro", plabel, "第三方账号/代充", "high" if mode == "ACCOUNT" else "medium", RISK_ACCT if mode == "ACCOUNT" else RISK_TOPUP)
    if re.search(r"\bdevin\b", hay):
        return _pack("DEVIN_AI_SUB", "A_AI", "A. AI 服务", "AI 编程工具", "Devin", "Devin AI 编程订阅账号", "Devin", plabel, "第三方账号/订阅", "high", RISK_ACCT)
    if re.search(r"windsurf", hay):
        return _pack("WINDSURF_PRO_SUB", "A_AI", "A. AI 服务", "AI 编程工具", "Windsurf", "Windsurf Pro AI 编程账号 / 代充", "Pro", plabel, "第三方账号/代充", "high" if mode == "ACCOUNT" else "medium", RISK_ACCT)
    if re.search(r"kling|可灵", hay):
        return _pack("KLING_AI_INTL", "A_AI", "A. AI 服务", "视频生成平台", "Kling 可灵", "Kling 可灵 AI 国际版会员账号 / 积分", "Standard/Pro", plabel, "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"即梦|dreamina", hay):
        return _pack("JIMENG_DREAMINA_AI", "A_AI", "A. AI 服务", "视频生成平台", "即梦 Dreamina", "即梦 Dreamina AI 视频会员账号 / 积分", "Dreamina", plabel, "第三方成品号/代充", "high" if mode == "ACCOUNT" else "medium", RISK_ACCT)
    if re.search(r"runway", hay):
        return _pack("RUNWAY_AI_SUB", "A_AI", "A. AI 服务", "视频生成平台", "Runway", "Runway 视频生成会员账号 / 积分代充", "Standard/Pro", plabel, "第三方成品号/代充", "high" if mode == "ACCOUNT" else "medium", RISK_ACCT)
    if re.search(r"\bsuno\b", hay):
        return _pack("SUNO_AI_SUB", "A_AI", "A. AI 服务", "AI 音频与音乐", "Suno", "Suno Pro / Premier 音乐会员账号与代充", "Pro/Premier", plabel, "第三方代充/成品号", "medium" if mode == "TOPUP" else "high", RISK_TOPUP if mode == "TOPUP" else RISK_ACCT)
    if re.search(r"midjourney|\bmj\b", hay):
        return _pack("MIDJOURNEY_AI_SUB", "A_AI", "A. AI 服务", "AI 绘图平台", "Midjourney", "Midjourney 绘图会员代充 / 账号", "Basic/Standard/Pro", plabel, "第三方代充/成品号", "high", RISK_ACCT)
    if re.search(r"leonardo", hay):
        return _pack("LEONARDO_AI_SUB", "A_AI", "A. AI 服务", "AI 绘图平台", "Leonardo", "Leonardo AI 生图会员 / 8500积分账号", "8500积分", plabel, "第三方成品号", "high", RISK_ACCT)
    if re.search(r"elevenlabs|11labs", hay):
        return _pack("ELEVENLABS_AI_SUB", "A_AI", "A. AI 服务", "AI 音频与音乐", "ElevenLabs", "ElevenLabs 语音合成会员 / 额度", "Starter/Creator", plabel, "第三方代充/账号", "medium", RISK_TOPUP)
    if re.search(r"perplexity", hay):
        return _pack("PERPLEXITY_PRO_SUB", "A_AI", "A. AI 服务", "AI 搜索与研究工具", "Perplexity", "Perplexity Pro 会员账号 / 代充", "Pro", plabel, "第三方成品号/代充", "high" if mode == "ACCOUNT" else "medium", RISK_ACCT)
    if re.search(r"\bpoe\b", hay):
        return _pack("POE_AI_SUB", "A_AI", "A. AI 服务", "AI 搜索与研究工具", "Poe", "Poe AI 订阅会员账号 / 代充", "Poe Sub", plabel, "第三方成品号/代充", "medium", RISK_TOPUP)
    if re.search(r"notion\s*ai|notion", hay):
        return _pack("NOTION_AI_SUB", "A_AI", "A. AI 服务", "效率办公软件", "Notion AI", "Notion AI 会员 / 教育认证账号", "Notion AI", plabel, "第三方账号/代充", "high", RISK_ACCT)

    # --- 5. Gift Cards & Virtual Cards (Category E) ---
    if re.search(r"(apple|苹果|app\s*store|itunes).*(gift|礼品卡|充值卡)", hay):
        return _pack("APPLE_GIFTCARD_US_100", "E_GIFT_CARD", "E. 礼品卡和充值", "国外平台充值卡", "Apple", "海外 Apple Gift Card 苹果礼品卡", "美区/多区礼品卡", "一次性兑换", "国外平台充值卡密", "low", RISK_CDK)
    if re.search(r"google\s*play.*(gift|礼品卡|充值卡)", hay):
        return _pack("GOOGLE_PLAY_US_100", "E_GIFT_CARD", "E. 礼品卡和充值", "国外平台充值卡", "Google Play", "美区 Google Play 礼品卡", "美区礼品卡", "一次性兑换", "国外平台充值卡密", "medium", RISK_CDK)
    if re.search(r"虚拟卡|验证卡|预付卡|\bvcc\b|visa.*卡|mastercard", hay):
        return _pack("VIRTUAL_VERIFY_CARD", "E_GIFT_CARD", "E. 礼品卡和充值", "数字服务兑换码", "虚拟卡", "海外试用验证虚拟卡 / 预付卡", "验证虚拟卡", "一次性", "虚拟预付卡服务", "medium", "仅用于合法试用绑卡与开发者测试，请勿涉及任何盗刷或黑卡来源。")
    if re.search(r"提链|兑换链接|提取链接", hay):
        return _pack("LINK_EXTRACT_TOOL", "E_GIFT_CARD", "E. 礼品卡和充值", "数字服务兑换码", "提链工具", "海外订阅提链 / 资格提取服务", "提链", "一次性", "第三方辅助服务", "medium", RISK_TOPUP)

    # --- 5.5 Independent SMS / Virtual Phone Numbers (Category G — Strictly separated from accounts!) ---
    if re.search(r"接码|短信验证|临时号码|虚拟手机号|\botp\b|\bsms\b|代收短信", hay) and not re.search(r"阿里云|企业短信", hay):
        return _pack("SMS_OTP_VERIFY_SERVICE", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "临时接码 / OTP", "接码 / 虚拟号", "海外临时接码 / 短信验证码服务（独立库）", "临时接码", "按次/租用", "接码与验证服务（独立库）", "medium", "接码与虚拟号码已按规范单独建库，与成品账号买卖隔离；仅作公开价格比对，绝不执行自动接码。")

    # --- 6. Overseas Accounts, Emails & Social (Categories C & D) ---
    if re.search(r"google\s*voice|\bgv\b", hay):
        return _pack("GOOGLE_VOICE_NUMBER", "G_SMS_VERIFY", "G. 接码与虚拟手机号（独立库）", "海外号码租用", "Google Voice", "Google Voice 美国虚拟号码", "GV号码", "长期/需保号", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"教育邮箱|\bedu\b.*邮箱|edu\s*mail", hay):
        return _pack("EDU_EMAIL_ACCOUNT", "C_EMAIL_COMM", "C. 邮箱与通信服务", "邮箱服务订阅", "Edu 邮箱", "海外 Edu 教育认证邮箱账号", "Edu邮箱", "一次性", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"gmail|谷歌邮箱|outlook|hotmail|邮箱账号|mail_account", hay):
        return _pack("GMAIL_MAIL_ACCOUNT", "C_EMAIL_COMM", "C. 邮箱与通信服务", "邮箱服务订阅", "Google / Mail", "Gmail / 海外邮箱账号（新号 / 老号）", "邮箱账号", "一次性", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"苹果\s*id|apple\s*id|海外苹果|美区\s*id|icloud", hay):
        return _pack("OVERSEAS_APPLE_ID", "C_EMAIL_COMM", "C. 邮箱与通信服务", "海外基础账号", "Apple", "海外 Apple ID（美区/日区/港区独享号）", "海外Apple ID", "一次性", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"telegram.*premium|tg.*会员|电报会员", hay):
        return _pack("TELEGRAM_PREMIUM_SUB", "D_SOCIAL", "D. 社交平台相关服务", "官方认证与商业服务", "Telegram", "Telegram Premium 大会员代充 / 礼品链接", "Premium", plabel, "第三方代充/礼品链接", "medium", RISK_TOPUP)
    if re.search(r"telegram|电报|\btg\b.*号", hay):
        return _pack("TELEGRAM_ACCOUNT", "D_SOCIAL", "D. 社交平台相关服务", "社交平台账号", "Telegram", "Telegram 海外成品账号", "TG账号", "一次性", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"twitter|推特|\bx\s*账号|\bx账号", hay):
        return _pack("TWITTER_X_ACCOUNT", "D_SOCIAL", "D. 社交平台相关服务", "社交平台账号", "X / Twitter", "推特 / X 海外成品账号", "X账号", "一次性", "第三方成品号（高违约风险）", "high", RISK_ACCT)
    if re.search(r"discord", hay):
        return _pack("DISCORD_ACCOUNT_NITRO", "D_SOCIAL", "D. 社交平台相关服务", "社交平台账号", "Discord", "Discord 账号 / Nitro 会员", "Discord", plabel, "第三方成品号/代充", "high", RISK_ACCT)

    # --- 7. Foreign Software & Entertainment (Category B) ---
    if re.search(r"figma", hay):
        return _pack("FIGMA_PRO_EDU", "B_SOFTWARE", "B. 国外软件与会员", "设计软件", "Figma", "Figma 教育认证专业版账号 / 代认证", "Figma Pro", plabel, "第三方成品号/代认证", "high", RISK_ACCT)
    if re.search(r"adobe.*firefly", hay):
        return _pack("ADOBE_FIREFLY_SUB", "B_SOFTWARE", "B. 国外软件与会员", "设计软件", "Adobe", "Adobe Firefly 创意生成订阅", "Firefly", plabel, "第三方代充/兑换码", "medium", RISK_TOPUP)
    if re.search(r"adobe.*express|adobe", hay):
        return _pack("ADOBE_EXPRESS_CC", "B_SOFTWARE", "B. 国外软件与会员", "设计软件", "Adobe", "Adobe Express / Creative Cloud 订阅与激活码", "Adobe", plabel, "兑换码/第三方订阅", "medium", RISK_CDK)
    if re.search(r"capcut", hay):
        return _pack("CAPCUT_PRO_SUB", "B_SOFTWARE", "B. 国外软件与会员", "视频剪辑软件", "CapCut", "CapCut Pro 国际版剪辑会员账号", "CapCut Pro", plabel, "第三方成品号", "high", RISK_ACCT)
    if re.search(r"多邻国|duolingo", hay):
        return _pack("DUOLINGO_SUPER_SUB", "B_SOFTWARE", "B. 国外软件与会员", "效率办公软件", "Duolingo", "多邻国 Duolingo Super 会员家庭组 / 账号", "Super", plabel, "第三方拼车/账号", "medium", RISK_SHARED)
    if re.search(r"netflix|spotify|youtube\s*premium|disney\+", hay):
        br = "Netflix" if "netflix" in hay else ("Spotify" if "spotify" in hay else ("YouTube" if "youtube" in hay else "Disney+"))
        return _pack(f"MEDIA_{br.upper()}_SUB", "B_SOFTWARE", "B. 国外软件与会员", "娱乐及媒体会员", br, f"{br} 海外流媒体会员订阅", br, plabel, "第三方拼车/代充", "medium", RISK_SHARED)

    # --- 8. Cloud, VPS, Residential IP & Mac Hosting (Category F) ---
    if re.search(r"mac\s*托管|mac\s*mini", hay):
        return _pack("MAC_MINI_HOSTING", "F_CLOUD_NET", "F. 云服务与网络工具", "云服务器", "Mac 托管", "海外家宽真实环境 Mac mini 独享租用", "Mac mini", plabel, "独立设备托管租用", "low", "适合海外纯净原生环境研发与测试，请确认服务商隐私清空机制。")
    if re.search(r"住宅|原生\s*ip|美国\s*ip|\bisp\b|静态.*ip|socks5", hay):
        return _pack("US_RESIDENTIAL_ISP_IP", "F_CLOUD_NET", "F. 云服务与网络工具", "合规的 IP 服务", "住宅 / ISP IP", "美国/海外静态住宅 ISP 原生 IP", "住宅ISP", plabel, "合规网络IP资源", "low", "仅限合法网络研发测试与合规跨境业务使用。")

    # Fallback canonical code (NO aggregator prefix!)
    clean_fallback = _slugify(raw_name or raw_sku, 36).upper()
    return _pack(f"STD_{clean_fallback}_{mode}", "A_AI", "A. AI 服务", "AI 工具与订阅服务", "综合数字服务", raw_name[:90] or raw_sku, mode, plabel, "第三方数字服务", "medium", RISK_TOPUP)


# ============================================================
# LEVEL 2: UNIFIED CROSS-AGGREGATOR SHOP ENTITY NORMALIZER
# ============================================================
SHOP_DECOR_RE = re.compile(
    r"(?:\bpro\b|\bvip\b|\bplus\b|链动小铺|链动|16688|自建卡网|独立站|官方合作|官方|源头店?|卡网|发卡网?|小铺|商城|商店|旗舰店|专卖店|\(.*?\)|（.*?）|\[.*?\]|【.*?】)",
    re.IGNORECASE,
)



# ============================================================
# DIRECT-TO-SHOP LINK RESOLVER (Bypass Aggregator Middleman!)
# ============================================================
AGGREGATOR_HOSTS = {
    "shuita.xyz", "aiapiprice.com", "priceai.club", "priceai.cc", "priceai.pro",
    "aiprice.club", "aiprice.top", "aibijia.top", "aibijia.vip", "daichongbijia.com",
    "airadar.vip", "biwu.ai", "openprice.club", "openprice.cc", "jiayl.cc",
    "boaile.com", "aiprice.io", "cardnav.online", "cardnav.xyz", "roohome.cn",
    "aidingyue.cc", "quanqusou.com", "aibijia.org", "priceai.io",
    "pk.upsui.com", "aihuiyuan.club", "9aib.com", "aipricegood.com",
    "aipricedb.com", "pickaiplan.com", "ai.pricememo.cn",
    "aifeeradar.com", "getcheapai.com", "grokcode.cn", "github.com",
}
REDIRECT_QUERY_KEYS = ("url", "target", "redirect", "to", "dest", "destination", "link", "u", "goto", "jump")
REDIRECT_PATH_RE = re.compile(r"/(?:go|out|jump|redirect|visit|click|r|link|outbound|ext)(?:/|\?|$)", re.IGNORECASE)
DIRECT_URL_FIELDS = (
    "direct_url", "merchant_url", "store_url", "shop_url", "goods_url", "product_url",
    "item_url", "buy_url", "original_url", "outbound_url", "target_url", "buyLink",
    "productUrl", "shopUrl", "storeUrl", "shop_link", "website", "url", "link", "href",
)
SHOP_URL_FIELDS = (
    "direct_url", "shop_url", "store_url", "merchant_url", "website", "homepage",
    "shopUrl", "storeUrl", "shop_link", "domain", "url", "link",
)
_REDIRECT_CACHE: Dict[str, str] = {}
_REDIRECT_BUDGET = {"used": 0, "max": 60}


def get_clean_host(url: str) -> str:
    if not url:
        return ""
    try:
        return urlparse(url.strip()).netloc.lower().removeprefix("www.")
    except Exception:
        return ""


def is_aggregator_url(url: str) -> bool:
    host = get_clean_host(url)
    if not host:
        return True
    if host in AGGREGATOR_HOSTS:
        return True
    return any(host.endswith("." + ah) for ah in AGGREGATOR_HOSTS)


def url_direct_priority(url: str) -> int:
    """
    3 = Direct merchant product/item URL (non-aggregator + specific path/query)
    2 = Direct merchant shop homepage URL (non-aggregator)
    1 = Aggregator intermediate URL
    0 = Invalid/empty
    """
    if not url or not re.match(r"^https?://", url.strip(), re.IGNORECASE):
        return 0
    if is_aggregator_url(url):
        return 1
    p = urlparse(url.strip())
    if len(p.path.strip("/")) > 0 or bool(p.query):
        return 3
    return 2


def strip_tracking_params(url: str) -> str:
    """Preserves original scheme/case while stripping ?ref=/aff=/utm_* tracking clutter."""
    if not url or not re.match(r"^https?://", url.strip(), re.IGNORECASE):
        return url or ""
    try:
        p = urlparse(url.strip())
        qs = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=False) if k.lower() not in TRACKING_QUERY_KEYS]
        return urlunparse((p.scheme, p.netloc, p.path, p.params, urlencode(qs), ""))
    except Exception:
        return url.strip()


def unwrap_embedded_redirect(url: str) -> str:
    """Instant zero-request unwrapping of https://agg.com/go?url=https%3A%2F%2Fwzyp.cn%2F..."""
    if not url:
        return ""
    cur = url.strip()
    for _ in range(2):
        try:
            p = urlparse(cur)
            qmap = dict(parse_qsl(p.query))
            unwrapped = None
            for k, v in qmap.items():
                if k.lower() in REDIRECT_QUERY_KEYS and re.match(r"^https?://", v.strip(), re.IGNORECASE):
                    unwrapped = v.strip()
                    break
            if unwrapped and unwrapped != cur:
                cur = unwrapped
            else:
                break
        except Exception:
            break
    return strip_tracking_params(cur)


def resolve_direct_url(raw_url: str, base_url: str = "", client: Optional[httpx.Client] = None) -> str:
    """
    Resolves an offer/shop URL to the real merchant destination whenever possible:
      1. Normalizes relative URLs and bare domains.
      2. Instantly unwraps ?url= / ?target= query redirects.
      3. For aggregator redirect paths (/go/, /out/, /jump/), resolves HTTP 301/302 Location headers (cached & budgeted).
      4. Strips tracking query params.
    """
    u = (raw_url or "").strip()
    if not u:
        return base_url
    if u.startswith("//"):
        u = "https:" + u
    elif u.startswith("/"):
        u = urljoin(base_url, u) if base_url else ""
    elif not re.match(r"^https?://", u, re.IGNORECASE):
        if "." in u and " " not in u:
            u = "https://" + u
        else:
            return base_url

    u = unwrap_embedded_redirect(u)
    if not is_aggregator_url(u):
        return u

    # Only probe HTTP redirects for explicit outbound jump paths on aggregators (never crawl normal SKU pages!)
    if client is not None and REDIRECT_PATH_RE.search(urlparse(u).path or ""):
        if u in _REDIRECT_CACHE:
            return _REDIRECT_CACHE[u]
        if _REDIRECT_BUDGET["used"] < _REDIRECT_BUDGET["max"]:
            _REDIRECT_BUDGET["used"] += 1
            resolved = u
            try:
                cur = u
                for _ in range(3):
                    resp = client.head(cur, timeout=5.0, follow_redirects=False)
                    if resp.status_code in (405, 403):
                        resp = client.get(cur, timeout=5.0, follow_redirects=False)
                    loc = resp.headers.get("location") or resp.headers.get("Location")
                    if resp.status_code in (301, 302, 303, 307, 308) and loc:
                        nxt = unwrap_embedded_redirect(urljoin(cur, loc.strip()))
                        cur = nxt
                        if not is_aggregator_url(cur):
                            resolved = cur
                            break
                    else:
                        break
            except Exception:
                pass
            _REDIRECT_CACHE[u] = strip_tracking_params(resolved)
            return _REDIRECT_CACHE[u]
    return u


def pick_best_direct_url(obj: Dict[str, Any], fields: Tuple[str, ...], fallback: str, base_url: str = "", client: Optional[httpx.Client] = None) -> str:
    """Scans all candidate URL fields on an offer/shop dict and picks the highest-priority direct merchant URL."""
    candidates: List[str] = []
    for fk in fields:
        v = obj.get(fk)
        if isinstance(v, str) and v.strip():
            resolved = resolve_direct_url(v.strip(), base_url=base_url, client=client)
            if resolved:
                candidates.append(resolved)
    if not candidates:
        return fallback
    candidates.sort(key=url_direct_priority, reverse=True)
    best = candidates[0]
    if url_direct_priority(best) >= url_direct_priority(fallback):
        return best
    return fallback


def choose_better_url(url_a: str, url_b: str) -> str:
    """Never overwrites a direct merchant URL (priority 2-3) with an aggregator URL (priority 1)!"""
    pa, pb = url_direct_priority(url_a), url_direct_priority(url_b)
    if pa > pb:
        return url_a
    if pb > pa:
        return url_b
    return url_a or url_b


def backfill_direct_shop_urls(conn: sqlite3.Connection) -> int:
    """
    Post-ingest cross-source direct-link upgrade:
    If offer X still points to an aggregator URL (e.g. shuita.xyz/sku/... or priceai.club/open-data),
    check if its normalized supplier has a real direct shop URL learned from ANY other aggregator
    or from another offer of the same shop, and upgrade offer X to jump directly to the shop!
    """
    upgraded = 0
    # 0. Build known official website map from verified independent RMB stores (for cross-source direct-link upgrade)
    known_name_url: Dict[str, str] = {}
    dir_rows = conn.execute(
        "SELECT name, website_url FROM suppliers WHERE data_source_type IN ('独立AI数字商品店', '垂直AI代充商', '数字商品商城') AND is_enabled = 1"
    ).fetchall()
    for dr in dir_rows:
        if dr["website_url"] and not is_aggregator_url(dr["website_url"]):
            known_name_url[normalize_shop_key(dr["name"])] = dr["website_url"]

    # 1. Propagate any direct offer URL back up to its supplier's website_url if supplier still has aggregator URL
    sup_rows = conn.execute("SELECT id, name, website_url FROM suppliers WHERE data_source_type = '聚合收录卡网店铺'").fetchall()
    sup_best: Dict[int, str] = {}
    for sr in sup_rows:
        if not is_aggregator_url(sr["website_url"]):
            sup_best[sr["id"]] = sr["website_url"]
        else:
            known_u = known_name_url.get(normalize_shop_key(sr["name"]))
            if known_u:
                sup_best[sr["id"]] = known_u
                conn.execute("UPDATE suppliers SET website_url = ? WHERE id = ?", (known_u, sr["id"]))

    off_rows = conn.execute("SELECT id, supplier_id, source_url FROM offers").fetchall()
    for o in off_rows:
        if not is_aggregator_url(o["source_url"]):
            sid = o["supplier_id"]
            if sid not in sup_best:
                p = urlparse(o["source_url"])
                shop_root = f"{p.scheme}://{p.netloc}"
                sup_best[sid] = shop_root
                conn.execute("UPDATE suppliers SET website_url = ? WHERE id = ?", (shop_root, sid))

    # 2. Upgrade any offer still pointing to an aggregator URL using its supplier's direct shop URL
    for o in off_rows:
        if is_aggregator_url(o["source_url"]):
            direct_shop = sup_best.get(o["supplier_id"])
            if direct_shop and not is_aggregator_url(direct_shop):
                conn.execute("UPDATE offers SET source_url = ? WHERE id = ?", (direct_shop, o["id"]))
                upgraded += 1
    return upgraded


def normalize_shop_key(shop_name: str) -> str:
    """'码愿AI PRO' == '码愿AI(链动)' == '码愿AI' -> 'shop_码愿ai'."""
    base = SHOP_DECOR_RE.sub("", (shop_name or "").strip())
    base = re.sub(r"[\s·•\-_|/\\.,，。!！?？~`'\"]+", "", base).lower()
    if len(base) < 2:
        base = re.sub(r"[\s\-_|/\\]+", "", (shop_name or "unknown").strip()).lower()
    return "shop_" + base[:36]


def upsert_canonical_shop(
    conn: sqlite3.Connection,
    *,
    shop_name: str,
    shop_url: str,
    agg_tag: str,
    platform_note: str = "",
    cat_code: str = "A_AI",
) -> int:
    clean_name = re.sub(r"\s+(?:PRO|VIP)\b", "", (shop_name or "收录店铺").strip(), flags=re.IGNORECASE)[:80]
    slug = normalize_shop_key(clean_name)

    row = conn.execute("SELECT id, website_url, main_categories, anomaly_notes FROM suppliers WHERE slug = ?", (slug,)).fetchone()
    if row:
        try:
            cats = json.loads(row["main_categories"] or "[]")
        except Exception:
            cats = []
        if cat_code not in cats:
            cats.append(cat_code)
        seen_aggs = set(re.findall(r"[^\s,/、]+", (row["anomaly_notes"] or "").replace("聚合收录来源:", "")))
        seen_aggs.add(agg_tag)
        agg_str = "聚合收录来源:" + "/".join(sorted(seen_aggs))
        better_shop_url = choose_better_url(shop_url, row["website_url"] or "")
        conn.execute(
            "UPDATE suppliers SET website_url = ?, main_categories = ?, last_visited_at = ?, anomaly_notes = ? WHERE id = ?",
            (better_shop_url, json.dumps(cats, ensure_ascii=False), now_iso(), agg_str[:220], row["id"]),
        )
        return row["id"]

    parsed = urlparse(shop_url or "")
    host = parsed.netloc.lower() or "cardshop.local"
    domain_key = f"{host}/{slug}"
    ts = now_iso()
    policy = f"来源平台：{platform_note or agg_tag}；下单前请核实店内质保标签与原卡网担保期"
    conn.execute(
        """INSERT OR IGNORE INTO suppliers
           (slug, name, website_url, domain, main_categories, payment_currencies,
            supports_cny_actual, cny_payment_methods, requires_login_view, requires_manual_check,
            after_sales_policy, refund_policy, supports_auto_check, reliability_score,
            reliability_label, data_source_type, is_enabled, last_visited_at, anomaly_notes, created_at)
           VALUES (?, ?, ?, ?, ?, '["CNY"]', 1, '支付宝、微信支付（按原卡网收银台）', 0, 0, ?, '按原卡网担保规则（链动当日/16688 24h）执行', 1, 76, '多源聚合收录店铺', '聚合收录卡网店铺', 1, ?, ?, ?)""",
        (
            slug, clean_name, shop_url or f"https://{host}", domain_key,
            json.dumps([cat_code], ensure_ascii=False), policy, ts, f"聚合收录来源:{agg_tag}", ts,
        ),
    )
    return conn.execute("SELECT id FROM suppliers WHERE slug = ?", (slug,)).fetchone()["id"]


def upsert_canonical_product(conn: sqlite3.Connection, info: Dict[str, Any]) -> int:
    row = conn.execute("SELECT id FROM products WHERE standard_code = ?", (info["standard_code"],)).fetchone()
    if row:
        return row["id"]
    cur = conn.execute(
        """INSERT INTO products
           (standard_code, category_code, category_name, sub_category, brand, name,
            plan_tier, service_period, account_auth_type, spec_summary, risk_level, risk_notice, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            info["standard_code"], info["category_code"], info["category_name"], info["sub_category"],
            info["brand"], info["name"], info["plan_tier"], info["service_period"],
            info["account_auth_type"], info["spec_summary"], info["risk_level"], info["risk_notice"], now_iso(),
        ),
    )
    return cur.lastrowid


# ============================================================
# LEVEL 3: CROSS-AGGREGATOR OFFER DEDUPLICATION & CROSS-VERIFY
# ============================================================
def canonicalize_buy_url(url: str) -> str:
    """Strips referral/tracking params (?ref=shuita, ?from=priceai, ?utm_source=...) so identical store links match!"""
    if not url:
        return ""
    try:
        p = urlparse(url.strip())
        clean_qs = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=False) if k.lower() not in TRACKING_QUERY_KEYS]
        clean_qs.sort()
        host = p.netloc.lower().removeprefix("www.")
        path = p.path.rstrip("/")
        return urlunparse(("https", host, path, "", urlencode(clean_qs), ""))
    except Exception:
        return url.strip().lower()


def _is_generic_fallback_shop(shop_name: str) -> bool:
    sn = (shop_name or "").strip()
    return sn.endswith("收录店") or sn.endswith("全网最低渠道") or sn == "收录店铺"


def compute_dedup_offer_key(
    product_id: int, supplier_id: int, title: str, buy_url: str, price_cny: float, shop_name: str = ""
) -> str:
    """
    Cross-aggregator deduplication fingerprint (V8.0):
    1. Direct merchant item URL -> key by (product_id, supplier_id, canonical_url).
    2. Generic fallback shop name ("XX收录店") -> preserve distinct offers by exact title + exact price + URL
       so different shops on the same aggregator are NEVER falsely collapsed into one row!
    3. Named real shop without direct item URL -> key by (product_id, supplier_id, price_bucket) to merge duplicates.
    """
    curl = canonicalize_buy_url(buy_url)
    agg_hosts = {"shuita.xyz", "aiapiprice.com", "priceai.club", "priceai.cc", "aiprice.club", "aiprice.top",
                 "aibijia.top", "aibijia.vip", "daichongbijia.com", "airadar.vip", "biwu.ai",
                 "openprice.club", "openprice.cc", "jiayl.cc", "boaile.com", "aiprice.io",
                 "cardnav.online", "cardnav.xyz", "roohome.cn", "aifeeradar.com",
                 "aidingyue.cc", "quanqusou.com", "aibijia.org", "priceai.io",
                 "pk.upsui.com", "aihuiyuan.club", "9aib.com", "aipricegood.com",
                 "aipricedb.com", "pickaiplan.com", "ai.pricememo.cn",
                 "getcheapai.com", "grokcode.cn", "github.com"}
    parsed_host = urlparse(curl).netloc if curl else ""
    if curl and parsed_host and parsed_host not in agg_hosts and len(urlparse(curl).path) > 1:
        raw = f"URL|{product_id}|{supplier_id}|{curl}"
    elif _is_generic_fallback_shop(shop_name):
        tclean = re.sub(r"\s+", " ", (title or "").strip().lower())[:100]
        raw = f"FALLBACK|{product_id}|{supplier_id}|{tclean}|{price_cny:.4f}|{curl}"
    else:
        pbucket = int(round(price_cny / 2.0) * 2) if price_cny >= 20 else round(price_cny, 1)
        raw = f"SHOP_PROD|{product_id}|{supplier_id}|{pbucket}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


def merge_multi_source_fee_note(existing_note: str, new_agg_tag: str, extra_fee: str = "") -> Tuple[str, bool]:
    """
    Merges source tags into a structured cross-verification string inside fee_note.
    Returns (merged_fee_note, was_duplicate_merged).
    """
    m = re.search(r"多源去重核验\(\d+站:\s*([^)]+)\)", existing_note or "")
    tags: List[str] = []
    if m:
        tags = [t.strip() for t in m.group(1).split("/") if t.strip()]
    else:
        m_single = re.search(r"来源[:：]\s*([^\s（(｜|]+)", existing_note or "")
        if m_single:
            tags = [m_single.group(1).strip()]

    was_dup = False
    if new_agg_tag in tags:
        was_dup = len(tags) >= 1
    else:
        if tags:
            was_dup = True
        tags.append(new_agg_tag)

    tags = list(dict.fromkeys(tags))
    if len(tags) >= 2:
        prefix = f"多源去重核验({len(tags)}站: {'/'.join(tags)})"
    else:
        prefix = f"来源:{tags[0]}"

    clean_extra = extra_fee.strip()
    if clean_extra and clean_extra not in prefix:
        return f"{prefix} ｜ {clean_extra}"[:220], was_dup
    return prefix[:220], was_dup


def upsert_dedup_aggregator_offer(
    conn: sqlite3.Connection,
    *,
    agg_tag: str,
    source_id: int,
    prod_info: Dict[str, Any],
    shop_name: str,
    shop_url: str,
    platform_note: str,
    title_original: str,
    price_val: float,
    currency: str,
    stock_status: str,
    stock_qty: Optional[int],
    warranty: str,
    buy_url: str,
    extra_fee: str,
    checked_at: str,
    stats_counter: Dict[str, int],
) -> Tuple[Optional[int], int, int]:
    """Centralized Level 1+2+3 deduplicating insert/merge for ALL 14 aggregators."""
    rejected, _ = is_rejected_item(title_original, warranty)
    if rejected:
        return None, 0, 0

    cur = "CNY" if (currency or "CNY").upper() in ("CNY", "RMB") else (currency or "USD").upper()
    cny_flag = 1 if cur == "CNY" else 0

    buy_url = choose_better_url(unwrap_embedded_redirect(buy_url), unwrap_embedded_redirect(shop_url))
    shop_url = choose_better_url(unwrap_embedded_redirect(shop_url), buy_url)
    prod_id = upsert_canonical_product(conn, prod_info)
    sup_id = upsert_canonical_shop(
        conn,
        shop_name=shop_name,
        shop_url=shop_url or buy_url,
        agg_tag=agg_tag,
        platform_note=platform_note,
        cat_code=prod_info["category_code"],
    )

    okey = compute_dedup_offer_key(prod_id, sup_id, title_original, buy_url, price_val, shop_name=shop_name)
    existing = conn.execute("SELECT * FROM offers WHERE offer_key = ?", (okey,)).fetchone()

    if existing:
        merged_note, was_dup = merge_multi_source_fee_note(existing["fee_note"] or "", agg_tag, extra_fee)
        if was_dup:
            stats_counter["dedup_merged"] += 1
        # Prefer explicit stock over unknown, and keep better/more detailed warranty & direct buy_url
        best_stk = stock_status if stock_status != "unknown" else existing["stock_status"]
        best_qty = stock_qty if stock_qty is not None else existing["stock_qty"]
        best_war = warranty if len(warranty or "") > len(existing["warranty_policy"] or "") else existing["warranty_policy"]
        best_url = choose_better_url(buy_url, existing["source_url"] or "")
        oid = upsert_verified_offer(
            conn,
            product_id=prod_id,
            supplier_id=sup_id,
            source_id=existing["source_id"],
            title_original=title_original[:180],
            spec_hint=okey,
            display_price=price_val,
            currency=cur,
            supports_cny_actual=cny_flag,
            cny_payment_methods="支付宝、微信支付（按原卡网收银台）" if cny_flag == 1 else "外币（默认隐藏）",
            stock_status=best_stk,
            stock_qty=best_qty,
            warranty_policy=best_war or "请进原店铺核对最新质保标签",
            source_url=best_url,
            data_status="最近采集",
            fee_note=merged_note,
            checked_at=checked_at,
            offer_key_override=okey,
        )
        return oid, prod_id, sup_id
    else:
        note, _ = merge_multi_source_fee_note("", agg_tag, extra_fee)
        oid = upsert_verified_offer(
            conn,
            product_id=prod_id,
            supplier_id=sup_id,
            source_id=source_id,
            title_original=title_original[:180],
            spec_hint=okey,
            display_price=price_val,
            currency=cur,
            supports_cny_actual=cny_flag,
            cny_payment_methods="支付宝、微信支付（按原卡网收银台）" if cny_flag == 1 else "外币（默认隐藏）",
            stock_status=stock_status,
            stock_qty=stock_qty,
            warranty_policy=warranty or "请进原店铺核对最新质保标签",
            source_url=buy_url,
            data_status="最近采集",
            fee_note=note,
            checked_at=checked_at,
            offer_key_override=okey,
        )
        return oid, prod_id, sup_id


# ============================================================
# HELPER PARSERS & ADAPTERS FOR ALL 14 AGGREGATORS
# ============================================================
def _safe_float(val: Any) -> Optional[float]:
    if isinstance(val, dict):
        for k in ("cny", "rmb", "landed", "total", "final", "price", "amount", "value"):
            if k in val and val[k] is not None:
                return validate_price(val[k])
        return None
    return validate_price(val)


def _extract_tags_str(raw_tags: Any, raw_warranty: Any) -> str:
    parts: List[str] = []
    if isinstance(raw_warranty, str) and raw_warranty.strip():
        parts.append(raw_warranty.strip())
    if isinstance(raw_tags, list):
        for t in raw_tags:
            if isinstance(t, str) and t.strip():
                parts.append(t.strip())
            elif isinstance(t, dict) and (t.get("label") or t.get("name")):
                parts.append(str(t.get("label") or t.get("name")).strip())
    elif isinstance(raw_tags, str) and raw_tags.strip():
        parts.append(raw_tags.strip())
    return " · ".join(dict.fromkeys(parts))[:180]


def parse_stock_from_dict(obj: Dict[str, Any]) -> Tuple[str, Optional[int]]:
    raw_qty = obj.get("stock")
    if isinstance(raw_qty, bool):
        return ("in_stock" if raw_qty else "out_of_stock"), None
    if isinstance(raw_qty, (int, float)) and not isinstance(raw_qty, bool):
        return normalize_stock_status(None, int(raw_qty))
    for bkey in ("in_stock", "inStock", "available", "is_in_stock", "has_stock"):
        if isinstance(obj.get(bkey), bool):
            return ("in_stock" if obj[bkey] else "out_of_stock"), None
    st_text = str(obj.get("stock_status") or obj.get("status") or obj.get("stockText") or "").lower()
    if any(k in st_text for k in ("无货", "缺货", "售罄", "补货", "out", "sold")):
        return "out_of_stock", 0
    if any(k in st_text for k in ("紧张", "少量", "low")):
        return "low_stock", None
    if any(k in st_text for k in ("在售", "有货", "现货", "in_stock", "available")):
        return "in_stock", None
    return "unknown", None


def parse_stock_strict_text(text: str) -> Tuple[str, Optional[int]]:
    t = (text or "").lower()
    if any(k in t for k in ("补货中", "缺货", "无货", "售罄", "out of stock", "sold out", "余0", "库存0")):
        return "out_of_stock", 0
    m = re.search(r"(?:余|库存|剩余|stock)\s*[:：]?\s*(\d+)", t)
    if m:
        return normalize_stock_status(None, int(m.group(1)))
    if any(k in t for k in ("在售", "有货", "现货", "充足", "in stock")):
        return "in_stock", None
    return "unknown", None


def parse_price_and_cur_text(text: str, default_cur: str = "CNY") -> Optional[Tuple[float, str]]:
    m = PRICE_WITH_CUR_RE.search(text or "")
    if not m:
        return None
    raw = m.group("p1") or m.group("p2")
    val = validate_price(raw)
    if val is None:
        return None
    sym = (m.group("sym") or m.group("unit") or "").upper()
    if sym in ("¥", "￥", "元", "人民币", "CNY", "RMB"):
        cur = "CNY"
    elif sym in ("$", "USD", "美元"):
        cur = "USD"
    elif sym in ("HKD", "港币"):
        cur = "HKD"
    elif sym in ("€", "EUR"):
        cur = "EUR"
    elif sym in ("£", "GBP"):
        cur = "GBP"
    else:
        cur = default_cur
    return val, cur


def check_robots(client: httpx.Client, url: str) -> bool:
    p = urlparse(url)
    try:
        r = client.get(f"{p.scheme}://{p.netloc}/robots.txt", timeout=7.0)
        if r.status_code != 200:
            return True
        rp = RobotFileParser()
        rp.parse(r.text.splitlines())
        return rp.can_fetch(USER_AGENT, url)
    except Exception:
        return True


def is_blocked(status_code: int, text: str) -> Optional[str]:
    if status_code in (401, 403, 429, 503):
        return f"HTTP {status_code} 访问受限/触发频率保护，遵守合规规则不绕过并保留旧报价"
    low = (text or "")[:6000].lower()
    for m in BLOCK_MARKERS:
        if m in low:
            return f"检测到反爬/验证保护({m})，遵守合规规则不绕过并保留旧报价"
    return None


def ensure_all_aggregators(conn: sqlite3.Connection) -> None:
    ts = now_iso()
    # 1. 21 RMB Price Aggregator Sites
    for ag in AGGREGATOR_REGISTRY:
        conn.execute(
            """INSERT OR IGNORE INTO suppliers
               (slug, name, website_url, domain, main_categories, payment_currencies,
                supports_cny_actual, cny_payment_methods, requires_login_view, requires_manual_check,
                after_sales_policy, refund_policy, supports_auto_check, reliability_score,
                reliability_label, data_source_type, is_enabled, last_visited_at, anomaly_notes, created_at)
               VALUES (?, ?, ?, ?, ?, '["CNY"]', 1, '跳转原卡网人民币结算（支付宝/微信）', 0, 0,
                       '比价聚合源（不直接卖货，售后由原店铺与原卡网担保规则承担）',
                       '按跳转原卡网担保期执行', 1, ?, '高（公开比价聚合源）', '比价聚合站', 1, NULL, ?, ?)""",
            (
                ag["slug"], ag["name"], ag["website_url"], ag["domain"],
                json.dumps(ag["cats"], ensure_ascii=False), ag["score"], ag["notes"], ts,
            ),
        )
        sup_id = conn.execute("SELECT id FROM suppliers WHERE slug = ?", (ag["slug"],)).fetchone()["id"]
        conn.execute(
            """INSERT OR IGNORE INTO sources
               (supplier_id, source_name, source_url, fetch_method, access_restrictions,
                check_interval_hours, health_status, last_checked_at, is_enabled)
               VALUES (?, ?, ?, ?, ?, 6, 'unknown', ?, 1)""",
            (sup_id, ag["name"], ag["source_url"], ag["fetch_method"], ag["notes"], ts),
        )

    # 2. 4 Direct Independent RMB AI Stores (怪兽AI / Gigi AI / 全能AI店铺 / Aisou爱搜)
    for st in INDEPENDENT_RMB_STORES:
        conn.execute(
            """INSERT OR IGNORE INTO suppliers
               (slug, name, website_url, domain, main_categories, payment_currencies,
                supports_cny_actual, cny_payment_methods, requires_login_view, requires_manual_check,
                after_sales_policy, refund_policy, supports_auto_check, reliability_score,
                reliability_label, data_source_type, is_enabled, last_visited_at, anomaly_notes, created_at)
               VALUES (?, ?, ?, ?, ?, '["CNY"]', 1, ?, 0, 0,
                       '独立AI数字商品自营店，下单前请核对单品页质保与售后说明',
                       '以单品详情页退款政策为准', 1, ?, '独立人民币数字店', '独立AI数字商品店', 1, NULL, ?, ?)""",
            (
                st["slug"], st["name"], st["website_url"], st["domain"],
                json.dumps(st["cats"], ensure_ascii=False), st["pay"], st["score"], st["notes"], ts,
            ),
        )
        sup_id = conn.execute("SELECT id FROM suppliers WHERE slug = ?", (st["slug"],)).fetchone()["id"]
        conn.execute(
            """INSERT OR IGNORE INTO sources
               (supplier_id, source_name, source_url, fetch_method, access_restrictions,
                check_interval_hours, health_status, last_checked_at, is_enabled)
               VALUES (?, ?, ?, ?, ?, 12, 'unknown', ?, 1)""",
            (sup_id, st["name"], st["source_url"], st["fetch_method"], st["notes"], ts),
        )

    # 3. Underlying RMB Card Platform (catfk.com) + 18 Segregated Overseas Social/SMS/GiftCard Directory Sites
    for ds in DIRECTORY_ONLY_SITES:
        cur_json = '["CNY"]' if ds["cny"] == 1 else '["USD"]'
        rel_lbl = "底层人民币发卡源" if ds["cny"] == 1 else "海外参考目录（非人民币/默认隐藏）"
        conn.execute(
            """INSERT OR IGNORE INTO suppliers
               (slug, name, website_url, domain, main_categories, payment_currencies,
                supports_cny_actual, cny_payment_methods, requires_login_view, requires_manual_check,
                after_sales_policy, refund_policy, supports_auto_check, reliability_score,
                reliability_label, data_source_type, is_enabled, last_visited_at, anomaly_notes, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 1, ?, '以原平台官方担保与条款为准', 0, ?, ?, ?, 1, NULL, ?, ?)""",
            (
                ds["slug"], ds["name"], ds["url"], ds["domain"],
                json.dumps(ds["cats"], ensure_ascii=False), cur_json, ds["cny"], ds["pay"],
                ds["notes"], ds["score"], rel_lbl, ds["dtype"], ds["notes"], ts,
            ),
        )
        sup_id = conn.execute("SELECT id FROM suppliers WHERE slug = ?", (ds["slug"],)).fetchone()["id"]
        conn.execute(
            """INSERT OR IGNORE INTO sources
               (supplier_id, source_name, source_url, fetch_method, access_restrictions,
                check_interval_hours, health_status, last_checked_at, is_enabled)
               VALUES (?, ?, ?, 'manual_verify', ?, 24, 'manual_only', ?, 1)""",
            (sup_id, ds["name"], ds["url"], ds["notes"], ts),
        )


def _ingest_shuita(conn: sqlite3.Connection, client: httpx.Client, source_id: int, stats_counter: Dict[str, int]) -> Tuple[str, int, int, str]:
    base = "https://shuita.xyz"
    shops_map: Dict[str, Dict[str, Any]] = {}
    try:
        rs = client.get(f"{base}/api/mcp/shops.json", timeout=15.0)
        if rs.status_code == 200:
            sd = rs.json()
            sl = sd.get("shops") or sd.get("data") or (sd if isinstance(sd, list) else [])
            if isinstance(sl, dict):
                sl = [{"id": k, **v} if isinstance(v, dict) else {"id": k, "name": str(v)} for k, v in sl.items()]
            for sh in sl:
                if isinstance(sh, dict):
                    sid = str(sh.get("id") or sh.get("slug") or sh.get("shop_id") or sh.get("name") or "")
                    if sid:
                        shops_map[sid] = sh
    except Exception:
        pass

    r_idx = client.get(f"{base}/api/mcp/index.json", timeout=12.0)
    blk = is_blocked(r_idx.status_code, r_idx.text)
    if blk:
        return "blocked", 0, 0, blk
    if r_idx.status_code != 200:
        return "failed", 0, 0, f"HTTP {r_idx.status_code} 无法读取水獭 /api/mcp/index.json"

    idx = r_idx.json()
    raw_prods = idx.get("products") or idx.get("skus") or idx.get("items") or idx.get("catalog") or (idx if isinstance(idx, list) else [])
    if isinstance(raw_prods, dict):
        raw_prods = [{"sku": k, **v} if isinstance(v, dict) else {"sku": k, "name": str(v)} for k, v in raw_prods.items()]

    sku_metas: List[Tuple[str, Dict[str, Any]]] = []
    for it in raw_prods:
        if isinstance(it, str):
            sku_metas.append((it, {"name": it}))
        elif isinstance(it, dict):
            code = str(it.get("sku") or it.get("slug") or it.get("id") or "").strip()
            if code:
                sku_metas.append((code, it))

    sku_payloads: List[Tuple[str, Dict[str, Any], Dict[str, Any]]] = []

    def _fetch_one(cm: Tuple[str, Dict[str, Any]]) -> Optional[Tuple[str, Dict[str, Any], Dict[str, Any]]]:
        try:
            rr = client.get(f"{base}/api/mcp/sku/{cm[0]}.json", timeout=14.0)
            if rr.status_code == 200:
                return cm[0], cm[1], rr.json()
        except Exception:
            pass
        return None

    with ThreadPoolExecutor(max_workers=12) as pool:
        for res in pool.map(_fetch_one, sku_metas[:260]):
            if res:
                sku_payloads.append(res)

    fetched, upserted = 0, 0
    ts_now = now_iso()

    for sku_code, meta, data in sku_payloads:
        if not isinstance(data, dict):
            continue
        pname = str(data.get("name") or data.get("title") or meta.get("name") or meta.get("title") or sku_code).strip()
        pcat = str(data.get("category") or meta.get("category") or "")
        pdesc = str(data.get("description") or meta.get("description") or "")
        offers_list = data.get("offers") or data.get("items") or data.get("listings") or data.get("quotes") or []
        if not isinstance(offers_list, list):
            continue

        first_oid: Optional[int] = None
        first_pid: Optional[int] = None
        first_sid: Optional[int] = None

        for o in offers_list:
            if not isinstance(o, dict):
                continue
            fetched += 1
            pval = None
            for pk in ("landed_price", "price_cny", "cny_price", "total_price", "final_price", "price", "rmb", "amount"):
                if pk in o and o[pk] is not None:
                    pval = _safe_float(o[pk])
                    if pval is not None:
                        break
            if pval is None:
                continue

            shop_id_raw = str(o.get("shop_id") or o.get("shop_slug") or o.get("merchant_id") or "")
            sh_info = shops_map.get(shop_id_raw, {})
            shop_name = str(o.get("shop_name") or o.get("shop") or o.get("merchant") or sh_info.get("name") or shop_id_raw or "水獭收录店").strip()
            fallback_sku_url = f"{base}/sku/{sku_code}"
            shop_url = pick_best_direct_url({**sh_info, **o}, SHOP_URL_FIELDS, fallback_sku_url, base_url=base, client=client)
            buy_url = pick_best_direct_url(o, DIRECT_URL_FIELDS, shop_url, base_url=base, client=client)
            raw_title = str(o.get("title") or o.get("raw_title") or o.get("product_title") or o.get("name") or pname).strip()

            prod_info = canonicalize_product(f"{pname} {raw_title}", sku_code, pcat, pdesc)
            stk_st, stk_qty = parse_stock_from_dict(o)
            war = _extract_tags_str(o.get("tags"), o.get("warranty") or o.get("guarantee"))
            fee_raw = o.get("fee") or o.get("payment_fee") or o.get("fee_cny")
            extra_fee = f"含通道费¥{fee_raw}" if fee_raw else ""
            checked = str(o.get("checked_at") or o.get("last_checked") or o.get("updated_at") or ts_now)[:19].replace("T", " ")
            if not re.match(r"^\d{4}-\d{2}-\d{2}", checked):
                checked = ts_now

            oid, pid, sid = upsert_dedup_aggregator_offer(
                conn, agg_tag="水獭", source_id=source_id, prod_info=prod_info,
                shop_name=shop_name, shop_url=shop_url,
                platform_note=str(o.get("platform") or sh_info.get("platform") or "链动/16688"),
                title_original=raw_title, price_val=pval, currency=str(o.get("currency") or "CNY"),
                stock_status=stk_st, stock_qty=stk_qty, warranty=war,
                buy_url=buy_url, extra_fee=extra_fee, checked_at=checked, stats_counter=stats_counter,
            )
            if oid:
                upserted += 1
                if first_oid is None:
                    first_oid, first_pid, first_sid = oid, pid, sid

        trend = data.get("trend") or data.get("price_trend") or data.get("history") or data.get("daily_lows") or []
        if first_oid and first_pid and isinstance(trend, list):
            existing_dates = {r[0][:10] for r in conn.execute("SELECT recorded_at FROM price_history WHERE product_id = ?", (first_pid,)).fetchall()}
            for pt in trend[-30:]:
                if not isinstance(pt, dict):
                    continue
                d_str = str(pt.get("date") or pt.get("day") or pt.get("d") or "")[:10]
                p_low = _safe_float(pt.get("min") or pt.get("low") or pt.get("price") or pt.get("min_price") or pt.get("p"))
                if d_str and re.match(r"^\d{4}-\d{2}-\d{2}$", d_str) and p_low and d_str not in existing_dates:
                    conn.execute(
                        "INSERT INTO price_history (offer_id, product_id, supplier_id, price_cny, display_price, currency, stock_status, recorded_at) VALUES (?, ?, ?, ?, ?, 'CNY', 'in_stock', ?)",
                        (first_oid, first_pid, first_sid, p_low, p_low, f"{d_str} 12:00:00"),
                    )
                    existing_dates.add(d_str)

    return ("success" if upserted > 0 else "partial"), fetched, upserted, f"水獭读取 {len(sku_payloads)} 个规格，同步 {upserted} 条报价"


def _ingest_aiapiprice(conn: sqlite3.Connection, client: httpx.Client, source_id: int, stats_counter: Dict[str, int]) -> Tuple[str, int, int, str]:
    base = "https://aiapiprice.com"
    r = client.get(f"{base}/api/index.json", timeout=12.0)
    blk = is_blocked(r.status_code, r.text)
    if blk:
        return "blocked", 0, 0, blk
    if r.status_code != 200:
        return "failed", 0, 0, f"HTTP {r.status_code}"

    idx = r.json()
    buckets: Dict[str, Tuple[str, str, str]] = {}

    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 5 or len(buckets) >= 80:
            return
        if isinstance(node, dict):
            q_url = node.get("quotes_url") or node.get("api") or node.get("url") or node.get("endpoint")
            slug = node.get("slug") or node.get("id") or node.get("key")
            name = node.get("name") or node.get("title") or slug or ""
            if isinstance(q_url, str) and ".json" in q_url and "quotes" in q_url:
                full = urljoin(base, q_url)
                buckets[full] = (str(slug or _slugify(full)), str(name), full)
            elif isinstance(slug, str) and node.get("count") and not q_url:
                full = f"{base}/api/quotes/{slug}.json"
                buckets[full] = (slug, str(name), full)
            for v in node.values():
                _walk(v, depth + 1)
        elif isinstance(node, list):
            for it in node:
                _walk(it, depth + 1)

    _walk(idx)
    if not buckets:
        for sl in ("plus", "pro", "claude", "gemini", "grok", "cursor", "muse", "midjourney", "codex", "perplexity"):
            u = f"{base}/api/quotes/{sl}.json"
            buckets[u] = (sl, sl.upper(), u)

    fetched, upserted = 0, 0
    ts_now = now_iso()

    for slug, bname, burl in list(buckets.values())[:120]:
        try:
            qr = client.get(burl, timeout=14.0)
            if qr.status_code != 200:
                continue
            qj = qr.json()
        except Exception:
            continue
        rows = qj if isinstance(qj, list) else (qj.get("quotes") or qj.get("offers") or qj.get("items") or qj.get("data") or [])
        if not isinstance(rows, list):
            continue
        pname = str((qj.get("name") or qj.get("title") if isinstance(qj, dict) else "") or bname or slug)

        for row in rows[:150]:
            if not isinstance(row, dict):
                continue
            fetched += 1
            pval = None
            for pk in ("price_cny", "cny", "landed_price", "final_price", "price", "rmb"):
                if pk in row and row[pk] is not None:
                    pval = _safe_float(row[pk])
                    if pval is not None:
                        break
            if pval is None:
                continue
            shop_name = str(row.get("shop_name") or row.get("shop") or row.get("merchant") or row.get("channel") or "AIAPIPrice收录店").strip()
            buy_url = pick_best_direct_url(row, DIRECT_URL_FIELDS, f"{base}/channels-shops", base_url=base, client=client)
            title = str(row.get("title") or row.get("name") or pname).strip()
            prod_info = canonicalize_product(f"{pname} {title}", slug, "A_AI")
            stk_st, stk_qty = parse_stock_from_dict(row)
            war = _extract_tags_str(row.get("tags"), row.get("warranty") or row.get("note"))
            oid, _, _ = upsert_dedup_aggregator_offer(
                conn, agg_tag="AIAPIPrice", source_id=source_id, prod_info=prod_info,
                shop_name=shop_name, shop_url=buy_url, platform_note=str(row.get("platform") or "卡网"),
                title_original=title, price_val=pval, currency=str(row.get("currency") or "CNY"),
                stock_status=stk_st, stock_qty=stk_qty, warranty=war,
                buy_url=buy_url, extra_fee="", checked_at=ts_now, stats_counter=stats_counter,
            )
            if oid:
                upserted += 1

    return ("success" if upserted > 0 else "partial"), fetched, upserted, f"AIAPIPrice 读取 {len(buckets)} 桶，同步 {upserted} 条报价"


def _ingest_opendata_plans(conn: sqlite3.Connection, client: httpx.Client, source_id: int, entry_url: str, agg_tag: str, stats_counter: Dict[str, int]) -> Tuple[str, int, int, str]:
    """Reads CC BY /open-data/plans.json & plans.csv (used by both openprice.club and priceai.club!)."""
    p = urlparse(entry_url)
    base = f"{p.scheme}://{p.netloc}"
    candidate_links = [
        f"{base}/open-data/plans.json",
        f"{base}/open-data/plans.csv",
        f"{base}/open-data/subscriptions.json",
        f"{base}/open-data/offers.json",
    ]
    try:
        r = client.get(entry_url, timeout=16.0)
        blk = is_blocked(r.status_code, r.text)
        if blk:
            return "blocked", 0, 0, blk
        if r.status_code == 200:
            soup = BeautifulSoup(r.text, "lxml")
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                if any(ext in href.lower() for ext in (".json", ".csv")):
                    candidate_links.append(urljoin(entry_url, href))
    except Exception:
        pass

    uniq_links = list(dict.fromkeys(candidate_links))
    fetched, upserted = 0, 0
    ts_now = now_iso()

    for lk in uniq_links[:6]:
        try:
            dr = client.get(lk, timeout=16.0)
            if dr.status_code != 200:
                continue
        except Exception:
            continue

        records: List[Dict[str, Any]] = []
        if ".json" in lk.lower():
            try:
                payload = dr.json()
                if isinstance(payload, list):
                    records = [x for x in payload if isinstance(x, dict)]
                elif isinstance(payload, dict):
                    for k in ("plans", "subscriptions", "items", "data", "offers", "products"):
                        if isinstance(payload.get(k), list):
                            records.extend(x for x in payload[k] if isinstance(x, dict))
            except Exception:
                continue
        elif ".csv" in lk.lower():
            try:
                records = [dict(row) for row in csv.DictReader(io.StringIO(dr.text))]
            except Exception:
                continue

        for row in records[:350]:
            # Support nested buy_methods / channels inside open-data plans.json!
            sub_items = row.get("buy_methods") or row.get("methods") or row.get("channels") or row.get("offers")
            base_name = str(row.get("name") or row.get("title") or row.get("plan") or row.get("product") or row.get("商品") or "").strip()
            expanded: List[Dict[str, Any]] = []
            if isinstance(sub_items, list) and sub_items:
                for si in sub_items:
                    if isinstance(si, dict):
                        expanded.append({**row, **si, "_parent_name": base_name})
            elif isinstance(sub_items, dict):
                for mkey, mval in sub_items.items():
                    if isinstance(mval, dict):
                        expanded.append({**row, **mval, "type": mkey, "_parent_name": base_name})
            else:
                expanded.append(row)

            for item in expanded[:800]:
                fetched += 1
                title = str(item.get("_parent_name") or item.get("name") or item.get("title") or item.get("product") or item.get("plan") or item.get("商品") or "").strip()
                dtype = str(item.get("type") or item.get("method") or item.get("buy_method") or item.get("delivery_type") or item.get("买法") or "").strip()
                full_title = f"{title} {dtype}".strip() if dtype and dtype.lower() not in title.lower() else title
                if not full_title:
                    continue

                pval = None
                for pk in ("min_price_cny", "lowest_price_cny", "price_cny", "min_price", "lowest_price", "price", "最低价", "价格"):
                    if pk in item and item[pk] not in (None, ""):
                        pval = _safe_float(item[pk])
                        if pval is not None:
                            break
                if pval is None:
                    continue

                shop_name = str(item.get("shop") or item.get("shop_name") or item.get("merchant") or item.get("lowest_shop") or item.get("店铺") or f"{agg_tag}全网最低渠道").strip()
                buy_url = pick_best_direct_url(item, DIRECT_URL_FIELDS, entry_url, base_url=base, client=client)
                prod_info = canonicalize_product(full_title, str(item.get("slug") or item.get("id") or ""), "A_AI")
                stk_st, stk_qty = parse_stock_from_dict(item)
                if stk_st == "unknown" and (item.get("in_stock_shops") or item.get("shop_count")):
                    try:
                        stk_st = "in_stock" if int(item.get("in_stock_shops") or item.get("shop_count")) > 0 else "out_of_stock"
                    except Exception:
                        pass

                oid, _, _ = upsert_dedup_aggregator_offer(
                    conn, agg_tag=agg_tag, source_id=source_id, prod_info=prod_info,
                    shop_name=shop_name, shop_url=buy_url, platform_note=f"{agg_tag}开放数据",
                    title_original=full_title, price_val=pval, currency=str(item.get("currency") or "CNY"),
                    stock_status=stk_st, stock_qty=stk_qty, warranty=str(item.get("warranty") or ""),
                    buy_url=buy_url, extra_fee="开放数据核验", checked_at=ts_now, stats_counter=stats_counter,
                )
                if oid:
                    upserted += 1

    return ("success" if upserted > 0 else "partial"), fetched, upserted, f"{agg_tag} 开放数据同步 {upserted} 条报价"


def _ingest_github_radar(conn: sqlite3.Connection, client: httpx.Client, source_id: int, entry_url: str, stats_counter: Dict[str, int]) -> Tuple[str, int, int, str]:
    r = client.get(entry_url, timeout=16.0)
    if r.status_code != 200:
        return "failed", 0, 0, f"GitHub API HTTP {r.status_code}"
    entries = r.json()
    json_urls: List[str] = []
    if isinstance(entries, list):
        for ent in entries:
            if ent.get("type") == "file" and str(ent.get("name", "")).endswith(".json") and ent.get("download_url"):
                json_urls.append(ent["download_url"])
            elif ent.get("type") == "dir" and ent.get("name") in ("data", "public", "snapshots", "prices"):
                sub = client.get(ent["url"], timeout=12.0)
                if sub.status_code == 200:
                    for se in sub.json():
                        if str(se.get("name", "")).endswith(".json") and se.get("download_url"):
                            json_urls.append(se["download_url"])

    fetched, upserted = 0, 0
    ts_now = now_iso()
    for ju in json_urls[:6]:
        try:
            jr = client.get(ju, timeout=14.0)
            if jr.status_code != 200:
                continue
            payload = jr.json()
            rows = payload if isinstance(payload, list) else (payload.get("offers") or payload.get("items") or payload.get("data") or [])
            for row in rows[:250]:
                if not isinstance(row, dict):
                    continue
                fetched += 1
                title = str(row.get("title") or row.get("name") or "").strip()
                pval = _safe_float(row.get("price_cny") or row.get("price"))
                if not title or pval is None:
                    continue
                shop = str(row.get("merchant") or row.get("shop") or "AIPriceMemory收录店").strip()
                url = pick_best_direct_url(row, DIRECT_URL_FIELDS, "https://github.com/BeterXie/ai_price_radar", client=client)
                stk_st, stk_qty = parse_stock_from_dict(row)
                oid, _, _ = upsert_dedup_aggregator_offer(
                    conn, agg_tag="AIPriceMemory", source_id=source_id,
                    prod_info=canonicalize_product(title), shop_name=shop, shop_url=url,
                    platform_note="GitHub开源聚合", title_original=title, price_val=pval,
                    currency=str(row.get("currency") or "CNY"), stock_status=stk_st, stock_qty=stk_qty,
                    warranty=str(row.get("warranty") or ""), buy_url=url, extra_fee="",
                    checked_at=ts_now, stats_counter=stats_counter,
                )
                if oid:
                    upserted += 1
        except Exception:
            continue
    return ("success" if upserted > 0 else "partial"), fetched, upserted, f"AI Price Memory 同步 {upserted} 条报价"


def _ingest_generic_aggregator_html(
    conn: sqlite3.Connection, client: httpx.Client, source_id: int, entry_url: str, agg_tag: str, stats_counter: Dict[str, int]
) -> Tuple[str, int, int, str]:
    """
    Universal compliant aggregator HTML/Next.js parser for:
    openprice.cc, jiayl.cc, boaile.com, aiprice.io, cardnav.online, roohome.cn, aifeeradar.com, getcheapai.com, grokcode.cn.
    Extracts __NEXT_DATA__ JSON first, then HTML tables, then structured offer cards.
    """
    if not check_robots(client, entry_url):
        return "blocked", 0, 0, "robots.txt 限制自动抓取，跳过并保留旧报价"

    r = client.get(entry_url, timeout=12.0)
    blk = is_blocked(r.status_code, r.text)
    if blk:
        return "blocked", 0, 0, blk
    if r.status_code != 200:
        return "failed", 0, 0, f"HTTP {r.status_code}"

    soup = BeautifulSoup(r.text, "lxml")
    extracted: List[Dict[str, Any]] = []

    # Strategy 1: Next.js __NEXT_DATA__ embedded JSON
    nd = soup.find("script", id="__NEXT_DATA__")
    if nd and nd.string:
        try:
            jdata = json.loads(nd.string)
            def _walk(node: Any, depth: int = 0) -> None:
                if depth > 10 or len(extracted) >= 500:
                    return
                if isinstance(node, dict):
                    title = node.get("title") or node.get("name") or node.get("productName") or node.get("sku_name")
                    p_raw = node.get("price_cny") or node.get("landed_price") or node.get("min_price") or node.get("price")
                    if isinstance(title, str) and len(title.strip()) >= 3 and p_raw is not None:
                        pval = _safe_float(p_raw)
                        if pval is not None:
                            cur = str(node.get("currency") or "CNY").upper()
                            shop = str(node.get("shop_name") or node.get("shop") or node.get("merchant") or node.get("channel") or f"{agg_tag}收录店")
                            u = pick_best_direct_url(node, DIRECT_URL_FIELDS, entry_url, base_url=entry_url, client=client)
                            stk_st, stk_qty = parse_stock_from_dict(node)
                            extracted.append({
                                "title": title.strip(), "price": pval, "cur": cur,
                                "shop": shop, "url": u, "stk_st": stk_st, "stk_qty": stk_qty,
                                "war": _extract_tags_str(node.get("tags"), node.get("warranty")),
                            })
                    for v in node.values():
                        _walk(v, depth + 1)
                elif isinstance(node, list):
                    for it in node[:450]:
                        _walk(it, depth + 1)
            _walk(jdata)
        except Exception:
            pass

    # Strategy 2: HTML tables
    if len(extracted) < 3:
        for tr in soup.find_all("tr"):
            if len(extracted) >= 500:
                break
            cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
            if len(cells) < 2:
                continue
            row_txt = " | ".join(cells)
            pc = parse_price_and_cur_text(row_txt, "CNY")
            if not pc:
                continue
            title = next((c for c in cells if len(c) >= 3 and not PRICE_WITH_CUR_RE.fullmatch(c)), cells[0])
            if len(title) < 3 or title.lower() in ("商品", "名称", "产品", "价格", "店铺", "product", "price"):
                continue
            a = tr.find("a", href=True)
            stk_st, stk_qty = parse_stock_strict_text(row_txt)
            # Often column 0 is shop name when column 1 is product title
            shop = cells[0] if (len(cells) >= 3 and cells[0] != title and len(cells[0]) <= 30) else f"{agg_tag}收录店"
            extracted.append({
                "title": title, "price": pc[0], "cur": pc[1], "shop": shop,
                "url": resolve_direct_url(a["href"], base_url=entry_url, client=client) if a else entry_url,
                "stk_st": stk_st, "stk_qty": stk_qty, "war": "",
            })

    # Strategy 3: Leaf product cards
    if len(extracted) < 3:
        seen_txt: Set[str] = set()
        for el in soup.find_all(["article", "li", "div"]):
            if len(extracted) >= 500:
                break
            if el.find(["article", "table"]):
                continue
            txt = el.get_text(" ", strip=True)
            if len(txt) < 10 or len(txt) > 320 or txt in seen_txt:
                continue
            pc = parse_price_and_cur_text(txt, "CNY")
            if not pc:
                continue
            h = el.find(["h1", "h2", "h3", "h4", "strong", "a"])
            title = (h.get_text(" ", strip=True) if h else txt.split("¥")[0].split("￥")[0]).strip()
            if len(title) < 3 or len(title) > 140:
                continue
            seen_txt.add(txt)
            a = el.find("a", href=True)
            stk_st, stk_qty = parse_stock_strict_text(txt)
            extracted.append({
                "title": title, "price": pc[0], "cur": pc[1], "shop": (lambda t: (re.search(r"(?:店铺|商家|源头|渠道|店名)[:：\s]*([\u4e00-\u9fffA-Za-z0-9_-]{2,24})", t).group(1) if re.search(r"(?:店铺|商家|源头|渠道|店名)[:：\s]*([\u4e00-\u9fffA-Za-z0-9_-]{2,24})", t) else f"{agg_tag}收录店"))(txt),
                "url": resolve_direct_url(a["href"], base_url=entry_url, client=client) if a else entry_url,
                "stk_st": stk_st, "stk_qty": stk_qty, "war": "",
            })

    ts_now = now_iso()
    upserted = 0
    for it in extracted:
        # Strict CNY filter: non-CNY offers from mixed sites like GetCheapAI are kept with supports_cny_actual=0 (hidden by default)
        oid, _, _ = upsert_dedup_aggregator_offer(
            conn, agg_tag=agg_tag, source_id=source_id,
            prod_info=canonicalize_product(it["title"]),
            shop_name=it["shop"], shop_url=it["url"], platform_note=agg_tag,
            title_original=it["title"], price_val=it["price"], currency=it["cur"],
            stock_status=it["stk_st"], stock_qty=it["stk_qty"], warranty=it["war"],
            buy_url=it["url"], extra_fee="", checked_at=ts_now, stats_counter=stats_counter,
        )
        if oid:
            upserted += 1

    note = f"{agg_tag} 抓取 {len(extracted)} 条，去重入库/合并 {upserted} 条" if extracted else f"{agg_tag} 页面可达(HTTP 200)，但前端动态渲染未解析到静态价格，已保留旧报价"
    return ("success" if upserted > 0 else "partial"), len(extracted), upserted, note


def match_existing_offers_in_html(html: str, existing_offers: List[Dict[str, Any]]) -> List[Tuple[Dict[str, Any], float, str]]:
    soup = BeautifulSoup(html, "lxml")
    lines = [ln.strip() for ln in soup.get_text("\n", strip=True).splitlines() if ln.strip()]
    matched: List[Tuple[Dict[str, Any], float, str]] = []
    for off in existing_offers:
        key_part = off["title_original"].split("｜")[0].strip()
        if len(key_part) < 4:
            continue
        for idx, ln in enumerate(lines):
            if key_part.lower() in ln.lower():
                window = " ".join(lines[max(0, idx - 1): min(len(lines), idx + 3)])
                pc = parse_price_and_cur_text(window, "CNY")
                if pc and pc[1] == "CNY":
                    stk_st, _ = parse_stock_strict_text(window)
                    matched.append((off, pc[0], stk_st))
                    break
    return matched



# ============================================================
# V8.0 PLAYWRIGHT DYNAMIC RENDERING & XHR/JSON INTERCEPTOR
# ============================================================
PLAYWRIGHT_CANDIDATE_SLUGS = {
    "aiprice_club", "aiprice_terminal", "aibijia_top", "aibijia_vip",
    "biwu_ai", "aisou_store", "monstergoai", "jiayl", "boaile",
    "aiprice_io", "openprice_cc", "airadar_vip", "cardnav", "roohome",
    "daichongbijia", "aifeeradar", "grokcode",
    "aidingyue", "quanqusou", "aibijia_org", "priceai_io",
    "pk_upsui", "aihuiyuan_club", "nine_aib", "aipricegood",
    "aipricedb", "pickaiplan", "ai_pricememo_web",
}


def _extract_offers_from_json_payload(
    payload: Any, entry_url: str, agg_tag: str, out: List[Dict[str, Any]], max_items: int = 600
) -> None:
    """Recursively scans intercepted XHR/fetch JSON payloads for real shop offers."""
    def _walk(node: Any, depth: int = 0) -> None:
        if depth > 9 or len(out) >= max_items:
            return
        if isinstance(node, dict):
            title = (
                node.get("title") or node.get("name") or node.get("productName")
                or node.get("product_name") or node.get("sku_name") or node.get("goods_name")
                or node.get("item_name")
            )
            p_raw = (
                node.get("landed_price") if node.get("landed_price") is not None else
                node.get("price_cny") if node.get("price_cny") is not None else
                node.get("final_price") if node.get("final_price") is not None else
                node.get("min_price") if node.get("min_price") is not None else
                node.get("price") if node.get("price") is not None else
                node.get("rmb")
            )
            if isinstance(title, str) and len(title.strip()) >= 2 and p_raw is not None:
                pval = _safe_float(p_raw)
                if pval is not None and 0.01 <= pval <= 50000:
                    cur = str(node.get("currency") or "CNY").upper()
                    shop_obj = node.get("shop") if isinstance(node.get("shop"), dict) else {}
                    shop = str(
                        node.get("shop_name") or node.get("shopName") or shop_obj.get("name")
                        or (node.get("shop") if isinstance(node.get("shop"), str) else "")
                        or node.get("merchant") or node.get("merchant_name")
                        or node.get("store_name") or node.get("channel")
                        or f"{agg_tag}收录店"
                    ).strip()
                    merged_for_url = {**shop_obj, **node}
                    u = pick_best_direct_url(merged_for_url, DIRECT_URL_FIELDS, entry_url, base_url=entry_url, client=None)
                    stk_st, stk_qty = parse_stock_from_dict(node)
                    out.append({
                        "title": title.strip(),
                        "price": pval,
                        "cur": cur,
                        "shop": shop or f"{agg_tag}收录店",
                        "url": u,
                        "stk_st": stk_st,
                        "stk_qty": stk_qty,
                        "war": _extract_tags_str(node.get("tags"), node.get("warranty") or node.get("guarantee")),
                    })
            for v in node.values():
                _walk(v, depth + 1)
        elif isinstance(node, list):
            for it in node[:500]:
                _walk(it, depth + 1)

    _walk(payload)


def _extract_offers_from_rendered_html(
    html_text: str, entry_url: str, agg_tag: str, max_items: int = 600
) -> List[Dict[str, Any]]:
    """Extracts offers from Playwright-rendered DOM (tables + structured cards)."""
    soup = BeautifulSoup(html_text, "lxml")
    extracted: List[Dict[str, Any]] = []

    for tr in soup.find_all("tr"):
        if len(extracted) >= max_items:
            break
        cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
        if len(cells) < 2:
            continue
        row_txt = " | ".join(cells)
        pc = parse_price_and_cur_text(row_txt, "CNY")
        if not pc:
            continue
        title = next((c for c in cells if len(c) >= 3 and not PRICE_WITH_CUR_RE.fullmatch(c)), cells[0])
        if len(title) < 3 or title.lower() in ("商品", "名称", "产品", "价格", "店铺", "product", "price"):
            continue
        a = tr.find("a", href=True)
        stk_st, stk_qty = parse_stock_strict_text(row_txt)
        shop = cells[0] if (len(cells) >= 3 and cells[0] != title and 2 <= len(cells[0]) <= 30) else f"{agg_tag}收录店"
        extracted.append({
            "title": title, "price": pc[0], "cur": pc[1], "shop": shop,
            "url": resolve_direct_url(a["href"], base_url=entry_url, client=None) if a else entry_url,
            "stk_st": stk_st, "stk_qty": stk_qty, "war": "",
        })

    if len(extracted) < 5:
        seen_txt: Set[str] = set()
        for el in soup.find_all(["article", "li", "div"]):
            if len(extracted) >= max_items:
                break
            if el.find(["article", "table"]):
                continue
            txt = el.get_text(" ", strip=True)
            if len(txt) < 10 or len(txt) > 340 or txt in seen_txt:
                continue
            pc = parse_price_and_cur_text(txt, "CNY")
            if not pc:
                continue
            h = el.find(["h1", "h2", "h3", "h4", "strong", "a"])
            title = (h.get_text(" ", strip=True) if h else txt.split("¥")[0].split("￥")[0]).strip()
            if len(title) < 3 or len(title) > 140:
                continue
            seen_txt.add(txt)
            a = el.find("a", href=True)
            stk_st, stk_qty = parse_stock_strict_text(txt)
            m_shop = re.search(r"(?:店铺|商家|源头|渠道|店名)[:：\s]*([\u4e00-\u9fffA-Za-z0-9_-]{2,24})", txt)
            shop = m_shop.group(1) if m_shop else f"{agg_tag}收录店"
            extracted.append({
                "title": title, "price": pc[0], "cur": pc[1], "shop": shop,
                "url": resolve_direct_url(a["href"], base_url=entry_url, client=None) if a else entry_url,
                "stk_st": stk_st, "stk_qty": stk_qty, "war": "",
            })
    return extracted


def _ingest_with_playwright(
    conn: sqlite3.Connection,
    browser: Any,
    source_id: int,
    entry_url: str,
    agg_tag: str,
    stats_counter: Dict[str, int],
) -> Tuple[str, int, int, str]:
    """
    V8.0 Compliant Playwright Headless Renderer:
    - Intercepts XHR/fetch JSON responses from SPA aggregators (e.g. aiprice.club, aiprice.top, aibijia.top, biwu.ai)
    - Falls back to rendered DOM extraction after gentle scroll
    - Strictly respects Cloudflare/captcha protection (never bypasses; skips & preserves old offers)
    """
    extracted: List[Dict[str, Any]] = []
    xhr_hits = 0
    ctx = None
    try:
        ctx = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
            locale="zh-CN",
            viewport={"width": 1366, "height": 900},
        )
        page = ctx.new_page()

        def _on_response(resp: Any) -> None:
            nonlocal xhr_hits
            try:
                if resp.status != 200:
                    return
                ctype = (resp.headers.get("content-type") or "").lower()
                if "json" not in ctype and not resp.url.lower().endswith(".json"):
                    return
                if len(extracted) >= 600:
                    return
                data = resp.json()
                before = len(extracted)
                _extract_offers_from_json_payload(data, entry_url, agg_tag, extracted, max_items=600)
                if len(extracted) > before:
                    xhr_hits += 1
            except Exception:
                pass

        page.on("response", _on_response)
        resp = page.goto(entry_url, wait_until="domcontentloaded", timeout=22000)
        page.wait_for_timeout(3500)

        # Gentle scroll twice to trigger lazy-loaded product lists
        for _ in range(2):
            page.evaluate("window.scrollBy(0, document.body.scrollHeight * 0.6)")
            page.wait_for_timeout(1200)

        rendered_html = page.content()
        status_code = resp.status if resp else 200
        blk = is_blocked(status_code, rendered_html)
        if blk:
            return "blocked", 0, 0, f"[Playwright] {blk}"

        if len(extracted) < 10:
            dom_items = _extract_offers_from_rendered_html(rendered_html, entry_url, agg_tag, max_items=600)
            extracted.extend(dom_items)
    except Exception as exc:
        return "partial", 0, 0, f"[Playwright] 渲染超时或受限({str(exc)[:120]})，已保留旧报价"
    finally:
        if ctx is not None:
            try:
                ctx.close()
            except Exception:
                pass

    ts_now = now_iso()
    upserted = 0
    for it in extracted[:600]:
        oid, _, _ = upsert_dedup_aggregator_offer(
            conn,
            agg_tag=agg_tag,
            source_id=source_id,
            prod_info=canonicalize_product(it["title"]),
            shop_name=it["shop"],
            shop_url=it["url"],
            platform_note=agg_tag,
            title_original=it["title"],
            price_val=it["price"],
            currency=it["cur"],
            stock_status=it["stk_st"],
            stock_qty=it["stk_qty"],
            warranty=it["war"],
            buy_url=it["url"],
            extra_fee="动态渲染核验" if xhr_hits == 0 else "XHR接口核验",
            checked_at=ts_now,
            stats_counter=stats_counter,
        )
        if oid:
            upserted += 1

    note = (
        f"[Playwright] {agg_tag} 截获 {xhr_hits} 个JSON接口，提取 {len(extracted)} 条，入库/合并 {upserted} 条"
        if upserted > 0
        else f"[Playwright] {agg_tag} 页面已渲染但未解析到公开价格，已保留旧报价"
    )
    return ("success" if upserted > 0 else "partial"), len(extracted), upserted, note


def migrate_misclassified_sms_and_dead_sources(conn: sqlite3.Connection) -> int:
    """One-time safe cleanup: disable dead store.acccai.com & re-route misclassified SMS/OTP offers into G_SMS_VERIFY."""
    conn.execute("UPDATE suppliers SET is_enabled = 0 WHERE slug = 'acccai_store'")
    conn.execute("UPDATE sources SET is_enabled = 0 WHERE supplier_id IN (SELECT id FROM suppliers WHERE slug = 'acccai_store')")

    rows = conn.execute(
        """SELECT o.id, o.title_original, p.category_code
           FROM offers o
           JOIN products p ON p.id = o.product_id
           WHERE p.category_code != 'G_SMS_VERIFY'"""
    ).fetchall()
    fixed = 0
    for r in rows:
        t = (r["title_original"] or "").lower()
        if re.search(r"接码|短信验证|临时号码|虚拟手机号|\botp\b|\bsms\b|代收短信", t) and not re.search(r"阿里云|企业短信", t):
            pinfo = canonicalize_product(r["title_original"])
            new_pid = upsert_canonical_product(conn, pinfo)
            conn.execute("UPDATE offers SET product_id = ? WHERE id = ?", (new_pid, r["id"]))
            fixed += 1
    return fixed


def run_cloud_refresh(job_type: str = "scheduled_price", trigger_source: str = "github_actions_cron", db_path: Optional[Path] = None) -> Dict[str, Any]:
    init_and_seed_db(db_path)
    conn = get_conn(db_path)
    started = now_iso()
    stats_counter = {"dedup_merged": 0}

    try:
        ensure_all_aggregators(conn)
        migrated_sms = migrate_misclassified_sms_and_dead_sources(conn)
        conn.commit()

        # Migrate any old V2.0 prefixed AGG_SHUITA_ / AGG_AIP_ / AGG_PAI_ duplicates if present from prior runs
        sources = conn.execute(
            """SELECT src.*, sup.slug AS supplier_slug, sup.name AS supplier_name,
                      sup.cny_payment_methods, sup.supports_cny_actual
               FROM sources src
               JOIN suppliers sup ON sup.id = src.supplier_id
               WHERE src.is_enabled = 1 AND sup.is_enabled = 1
                 AND src.fetch_method != 'manual_verify'
               ORDER BY CASE src.fetch_method WHEN 'http_json' THEN 0 ELSE 1 END, src.id ASC"""
        ).fetchall()

        job_cur = conn.execute(
            "INSERT INTO refresh_jobs (job_type, trigger_source, started_at, status, total_sources) VALUES (?, ?, ?, 'running', ?)",
            (job_type, trigger_source, started, len(sources)),
        )
        job_id = job_cur.lastrowid
        conn.commit()

        agg_by_slug = {a["slug"]: a for a in AGGREGATOR_REGISTRY + INDEPENDENT_RMB_STORES}
        success_cnt = 0
        failed_cnt = 0
        total_fetched = 0
        total_upserted = 0

        pw_cm = None
        pw_browser = None
        use_pw = os.environ.get("RADAR_ENABLE_PLAYWRIGHT", "1") != "0"
        if use_pw:
            try:
                from playwright.sync_api import sync_playwright
                pw_cm = sync_playwright().start()
                pw_browser = pw_cm.chromium.launch(headless=True, args=["--no-sandbox", "--disable-dev-shm-usage"])
            except Exception:
                pw_browser = None

        try:
          with httpx.Client(
            headers={"User-Agent": USER_AGENT, "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"},
            timeout=13.0,
            follow_redirects=True,
          ) as client:
            for src in sources:
                s_start = now_iso()
                t0 = time.monotonic()
                slug = src["supplier_slug"]

                try:
                    if slug in agg_by_slug:
                        ag = agg_by_slug[slug]
                        adp = ag["adapter"]
                        if adp == "shuita":
                            st, fcnt, ucnt, note = _ingest_shuita(conn, client, src["id"], stats_counter)
                        elif adp == "aiapiprice":
                            st, fcnt, ucnt, note = _ingest_aiapiprice(conn, client, src["id"], stats_counter)
                        elif adp == "opendata_plans":
                            st, fcnt, ucnt, note = _ingest_opendata_plans(conn, client, src["id"], src["source_url"], ag["short_tag"], stats_counter)
                        elif adp == "github_radar":
                            st, fcnt, ucnt, note = _ingest_github_radar(conn, client, src["id"], src["source_url"], stats_counter)
                        elif adp == "aiprice_club_hybrid":
                            st, fcnt, ucnt, note = _ingest_opendata_plans(conn, client, src["id"], "https://aiprice.club/open-data", ag["short_tag"], stats_counter)
                            if ucnt < 8:
                                st2, f2, u2, n2 = _ingest_generic_aggregator_html(conn, client, src["id"], src["source_url"], ag["short_tag"], stats_counter)
                                if u2 > ucnt:
                                    st, fcnt, ucnt, note = st2, f2, u2, n2
                            if ucnt < 8 and pw_browser is not None:
                                st3, f3, u3, n3 = _ingest_with_playwright(conn, pw_browser, src["id"], src["source_url"], ag["short_tag"], stats_counter)
                                if u3 >= ucnt:
                                    st, fcnt, ucnt, note = st3, f3, u3, n3
                        else:
                            st, fcnt, ucnt, note = _ingest_generic_aggregator_html(conn, client, src["id"], src["source_url"], ag["short_tag"], stats_counter)
                            if ucnt < 8 and pw_browser is not None and slug in PLAYWRIGHT_CANDIDATE_SLUGS:
                                st3, f3, u3, n3 = _ingest_with_playwright(conn, pw_browser, src["id"], src["source_url"], ag["short_tag"], stats_counter)
                                if u3 > ucnt or (ucnt == 0 and st3 != "failed"):
                                    st, fcnt, ucnt, note = st3, f3, u3, n3
                    else:
                        # Direct verified suppliers
                        if not check_robots(client, src["source_url"]):
                            st, fcnt, ucnt, note = "blocked", 0, 0, "robots.txt 限制自动抓取，保留旧报价"
                        else:
                            resp = client.get(src["source_url"])
                            blk = is_blocked(resp.status_code, resp.text)
                            if blk:
                                st, fcnt, ucnt, note = "blocked", 0, 0, blk
                            elif resp.status_code != 200:
                                st, fcnt, ucnt, note = "failed", 0, 0, f"HTTP {resp.status_code}，保留旧报价"
                            else:
                                existing = [dict(r) for r in conn.execute("SELECT * FROM offers WHERE source_id = ?", (src["id"],)).fetchall()]
                                matched = match_existing_offers_in_html(resp.text, existing)
                                ucnt = 0
                                ts_now = now_iso()
                                for off, new_p, new_stk in matched:
                                    oid = upsert_verified_offer(
                                        conn,
                                        product_id=off["product_id"], supplier_id=off["supplier_id"],
                                        source_id=off["source_id"], title_original=off["title_original"],
                                        spec_hint=off["title_original"], display_price=new_p,
                                        currency=off["currency"], supports_cny_actual=off["supports_cny_actual"],
                                        cny_payment_methods=off["cny_payment_methods"],
                                        stock_status=new_stk if new_stk != "unknown" else off["stock_status"],
                                        stock_qty=off["stock_qty"], warranty_policy=off["warranty_policy"],
                                        source_url=off["source_url"], data_status="最近采集",
                                        fee_note=off["fee_note"], checked_at=ts_now, offer_key_override=off["offer_key"],
                                    )
                                    if oid:
                                        ucnt += 1
                                st = "success" if ucnt > 0 or not existing else "partial"
                                fcnt = len(matched)
                                note = "" if ucnt > 0 else "直营页访问正常(HTTP 200)，已保留已核实报价"

                    dur_ms = int((time.monotonic() - t0) * 1000)
                    ts_done = now_iso()
                    total_fetched += fcnt
                    if st in ("success", "partial"):
                        conn.execute(
                            "UPDATE sources SET health_status = 'healthy', last_checked_at = ?, last_success_at = ?, last_error = '' WHERE id = ?",
                            (ts_done, ts_done, src["id"]),
                        )
                        conn.execute("UPDATE suppliers SET last_visited_at = ? WHERE id = ?", (ts_done, src["supplier_id"]))
                        success_cnt += 1
                        total_upserted += ucnt
                    else:
                        mark_source_failure_preserve_offers(conn, src["id"], note)
                        failed_cnt += 1

                    conn.execute(
                        "INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (job_id, src["id"], s_start, ts_done, st, fcnt, ucnt, dur_ms, note[:400]),
                    )
                    conn.commit()
                except Exception as exc:
                    dur_ms = int((time.monotonic() - t0) * 1000)
                    reason = f"采集异常({exc})，已保留旧报价"
                    mark_source_failure_preserve_offers(conn, src["id"], reason)
                    conn.execute(
                        "INSERT INTO refresh_logs (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason) VALUES (?, ?, ?, ?, 'failed', 0, 0, ?, ?)",
                        (job_id, src["id"], s_start, now_iso(), dur_ms, reason[:400]),
                    )
                    conn.commit()
                    failed_cnt += 1

                time.sleep(0.25)

        finally:
            if pw_browser is not None:
                try:
                    pw_browser.close()
                except Exception:
                    pass
            if pw_cm is not None:
                try:
                    pw_cm.stop()
                except Exception:
                    pass

        # Post-ingest cross-source direct shop URL backfill (upgrade aggregator links -> direct merchant links)
        backfilled_direct = backfill_direct_shop_urls(conn)
        conn.commit()

        conn.execute(
            """UPDATE offers SET data_status = '已过期'
               WHERE data_status IN ('最新已核实', '最近采集')
                 AND (julianday('now', 'localtime') - julianday(last_checked_at)) > 7.0"""
        )
        conn.execute(
            """DELETE FROM offers
               WHERE data_status = '已过期'
                 AND (julianday('now', 'localtime') - julianday(last_checked_at)) > 14.0"""
        )

        final_status = "success" if failed_cnt == 0 else ("partial" if success_cnt > 0 else "failed")
        total_shops = conn.execute("SELECT COUNT(*) FROM suppliers WHERE supports_cny_actual = 1").fetchone()[0]
        total_prods = conn.execute("SELECT COUNT(*) FROM products").fetchone()[0]
        total_cny = conn.execute("SELECT COUNT(*) FROM offers WHERE supports_cny_actual = 1").fetchone()[0]
        multi_verified = conn.execute("SELECT COUNT(*) FROM offers WHERE fee_note LIKE '多源去重核验(%'").fetchone()[0]
        dedup_cnt = stats_counter["dedup_merged"]
        direct_cnt = sum(1 for r in conn.execute("SELECT source_url FROM offers WHERE supports_cny_actual = 1").fetchall() if not is_aggregator_url(r["source_url"]))
        summary = (
            f"32大比价站+44家独立/直营源全网同步：原始扫描 {total_fetched} 条 → 跨站去重合并 {dedup_cnt} 条"
            f"（{multi_verified} 条多站交叉核验）→ 全库 {total_prods} 规格 / {total_shops} 店铺 / {total_cny} 报价"
            f"（可直达店铺链接 {direct_cnt} 条，跨源补全直链 {backfilled_direct} 条）"
        )
        conn.execute(
            "UPDATE refresh_jobs SET finished_at = ?, status = ?, success_count = ?, failed_count = ?, updated_offers = ?, summary = ? WHERE id = ?",
            (now_iso(), final_status, success_cnt, failed_cnt, total_upserted, summary[:500], job_id),
        )
        conn.commit()
        return {
            "job_id": job_id, "status": final_status, "success": success_cnt, "failed": failed_cnt,
            "fetched": total_fetched, "dedup_merged": dedup_cnt, "multi_verified": multi_verified,
            "total_products": total_prods, "total_shops": total_shops, "total_cny_offers": total_cny,
            "summary": summary,
        }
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
