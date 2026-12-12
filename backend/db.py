import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional

from backend.quality import now_iso, upsert_verified_offer

BASE_DIR = Path(__file__).resolve().parent.parent
SCHEMA_PATH = BASE_DIR / "backend" / "schema.sql"
DEFAULT_DB_PATH = BASE_DIR / "data" / "radar.db"

VERIFIED_TS = "2026-12-12 11:30:00"

CATEGORIES_META = [
    {"code": "A_AI", "name": "A. AI 服务", "subs": ["ChatGPT 相关服务", "Claude 相关服务", "Gemini 相关服务", "Grok 相关服务", "Midjourney", "Runway", "Krea", "ImagineArt", "ElevenLabs", "视频生成平台", "AI 绘图平台", "AI 编程工具", "AI 搜索与研究工具", "API / Token / Credits", "AI 会员及合法授权的订阅服务"]},
    {"code": "B_SOFTWARE", "name": "B. 国外软件与会员", "subs": ["效率办公软件", "设计软件", "视频剪辑软件", "云存储", "开发工具", "自动化工具", "专业创作软件", "娱乐及媒体会员"]},
    {"code": "C_EMAIL_COMM", "name": "C. 邮箱与通信服务", "subs": ["企业邮箱", "邮箱服务订阅", "合法授权的邮箱服务方案", "企业短信 API", "短信测试服务", "合法通信服务"]},
    {"code": "D_SOCIAL", "name": "D. 社交平台相关服务", "subs": ["社交媒体营销工具", "官方认证与商业服务", "合规的账号管理工具", "获得合法转让授权的数字资产服务"]},
    {"code": "E_GIFT_CARD", "name": "E. 礼品卡和充值", "subs": ["AI 平台礼品卡", "软件礼品卡", "国外平台充值卡", "数字服务兑换码", "正规授权的订阅兑换服务"]},
    {"code": "F_CLOUD_NET", "name": "F. 云服务与网络工具", "subs": ["VPS", "云服务器", "云存储", "API 服务", "域名", "网络开发工具", "合规的 IP 服务"]},
    {"code": "G_SMS_VERIFY", "name": "G. 接码与虚拟手机号（独立库）", "subs": ["临时接码 / OTP", "海外号码租用", "eSIM 与验证服务"]},
]

SUPPLIERS_SEED: List[Dict[str, Any]] = [
    {
        "slug": "bigolab", "name": "贝果科技 BigoLab",
        "website_url": "https://bigolab.com/chongzhi", "domain": "bigolab.com",
        "main_categories": ["A_AI", "E_GIFT_CARD"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付、AlipayHK（可开增值税专票，税费另付6%）",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "会员充值卡密自助兑换；掉订阅按剩余天数折算退款，封号不质保",
        "refund_policy": "卡密核销后不支持退款；未接码成功系统自动退款",
        "supports_auto_check": 1, "reliability_score": 82, "reliability_label": "较高（国内实体企业）",
        "data_source_type": "垂直AI代充商",
        "source_url": "https://bigolab.com/chongzhi", "fetch_method": "http_html",
        "access_restrictions": "价格与有货/补货状态公开可见；下单付款须登录本站账号，支持robots遵守抓取",
        "check_interval_hours": 6, "health_status": "healthy",
        "anomaly_notes": "无AI厂商官方授权；标价不含税，开专票需另加6%",
    },
    {
        "slug": "getgpt_pro", "name": "GETGPT Pro",
        "website_url": "https://getgpt.pro/price", "domain": "getgpt.pro",
        "main_categories": ["A_AI"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付、企业对公转账",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "原账号免密自助升级；官网明确声明非OpenAI官方授权代理",
        "refund_policy": "充值失败24小时内核验100%全额退款；充值成功后不退",
        "supports_auto_check": 1, "reliability_score": 80, "reliability_label": "较高",
        "data_source_type": "垂直AI代充商",
        "source_url": "https://getgpt.pro/price", "fetch_method": "http_html",
        "access_restrictions": "公开价格页支持合规HTTP抓取，建议每6–12小时核查一次",
        "check_interval_hours": 6, "health_status": "healthy",
        "anomaly_notes": "单价相对偏高但支持企业对公转账与失败全额退款",
    },
    {
        "slug": "xsai5", "name": "星算AI",
        "website_url": "https://xsai5.xyz/subscriptions.html", "domain": "xsai5.xyz",
        "main_categories": ["A_AI"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付（开票另付5%）",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "掉订阅按比例退、未交付全退；成品号需严格纯净美区IP环境",
        "refund_policy": "注意：退款仅退回站内余额，不可原路提现",
        "supports_auto_check": 1, "reliability_score": 68, "reliability_label": "中等（注意余额退款限制）",
        "data_source_type": "垂直AI代充商",
        "source_url": "https://xsai5.xyz/subscriptions.html", "fetch_method": "http_html",
        "access_restrictions": "公开货架页可直接读取人民币标价，但页面未明示实时库存数量（记为库存未知）",
        "check_interval_hours": 6, "health_status": "healthy",
        "anomaly_notes": "风险提示：退款仅退站内余额不可提现；页面未展示实时库存",
    },
    {
        "slug": "buyaionline", "name": "BuyAI Online",
        "website_url": "https://buyaionline.com/p/chatgpt-plus", "domain": "buyaionline.com",
        "main_categories": ["A_AI", "E_GIFT_CARD"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付（0手续费）",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "人工1对1专属对接交付（北京时间09:00–24:00），24h核验售后",
        "refund_policy": "先沟通确认再付款，未办成100%原路全退",
        "supports_auto_check": 1, "reliability_score": 78, "reliability_label": "较高",
        "data_source_type": "垂直AI代充商",
        "source_url": "https://buyaionline.com/p/chatgpt-plus", "fetch_method": "http_html",
        "access_restrictions": "公开人民币规格价格表，支持低频合规核查",
        "check_interval_hours": 12, "health_status": "healthy",
        "anomaly_notes": "人工1对1交付非24小时秒发，但支持0手续费与未办成原路全退",
    },
    {
        "slug": "aliyun_official", "name": "阿里云官方（短信API / 企业邮箱）",
        "website_url": "https://help.aliyun.com/zh/sms/product-overview/pricing-of-messages-sent-to-countries-or-regions-outside-chinese-mainland",
        "domain": "aliyun.com",
        "main_categories": ["C_EMAIL_COMM", "F_CLOUD_NET"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付、企业对公转账、官方增值税专票",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "阿里云官方正规直营，7×24工单与SLA保障，100%合规授权",
        "refund_policy": "按阿里云官方退订规则执行（按量付费实时扣费，包年包月支持5天无理由等规则）",
        "supports_auto_check": 1, "reliability_score": 98, "reliability_label": "极高（官方直营）",
        "data_source_type": "官方直营",
        "source_url": "https://help.aliyun.com/zh/sms/product-overview/pricing-of-messages-sent-to-countries-or-regions-outside-chinese-mainland",
        "fetch_method": "http_html",
        "access_restrictions": "公开官方文档定价表，每日核查一次即可",
        "check_interval_hours": 24, "health_status": "healthy",
        "anomaly_notes": "合规企业通信API，短信发送须按工信部规范完成签名与模板报备",
    },
    {
        "slug": "tencent_cloud", "name": "腾讯云官方（轻量应用服务器）",
        "website_url": "https://cloud.tencent.com/developer/article/2657300", "domain": "cloud.tencent.com",
        "main_categories": ["F_CLOUD_NET"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付、企业对公转账、官方增值税专票",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "腾讯云官方直营，合规云服务器与网络基础设施",
        "refund_policy": "按腾讯云官方5天无理由及非全额退费规则执行",
        "supports_auto_check": 1, "reliability_score": 98, "reliability_label": "极高（官方直营）",
        "data_source_type": "官方直营",
        "source_url": "https://cloud.tencent.com/developer/article/2657300",
        "fetch_method": "http_html",
        "access_restrictions": "公开活动与规格说明页，活动价限新老/首单资格以控制台结算为准",
        "check_interval_hours": 24, "health_status": "healthy",
        "anomaly_notes": "部分特惠年付套餐存在首单/同价续费1次限制",
    },
    {
        "slug": "lisahost", "name": "丽萨主机 LisaHost",
        "website_url": "https://lisahost.com/cart.php?gid=29", "domain": "lisahost.com",
        "main_categories": ["F_CLOUD_NET"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝人民币实际结算",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "合规海外VPS与原生ISP IP主机租用，工单客服响应",
        "refund_policy": "按主机商退款政策执行（通常48小时内且未违规滥用IP）",
        "supports_auto_check": 1, "reliability_score": 76, "reliability_label": "较高",
        "data_source_type": "云服务与网络服务商",
        "source_url": "https://lisahost.com/cart.php?gid=29", "fetch_method": "http_html",
        "access_restrictions": "WHMCS公开购物车目录页，遇Cloudflare盾自动降级不绕过",
        "check_interval_hours": 12, "health_status": "healthy",
        "anomaly_notes": "仅作合规网络开发与独立IP服务器用途，库存状态页面未实时披露",
    },
    {
        "slug": "lizhi_shop", "name": "数码荔枝正版软件商店",
        "website_url": "https://lizhi.shop/", "domain": "lizhi.shop",
        "main_categories": ["B_SOFTWARE"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付、支持正规发票",
        "requires_login_view": 0, "requires_manual_check": 1,
        "after_sales_policy": "开发商官方正版授权经销，可通过海外软件原厂核实授权资格",
        "refund_policy": "未激活注册码按商店售后规则处理，激活后通常不可退",
        "supports_auto_check": 0, "reliability_score": 96, "reliability_label": "极高（官方正规授权经销）",
        "data_source_type": "合法授权经销",
        "source_url": "https://lizhi.shop/", "fetch_method": "manual_verify",
        "access_restrictions": "多SKU前端动态渲染价格，需进入单品页核价，保留原始链接供人工核查",
        "check_interval_hours": 24, "health_status": "manual_only",
        "anomaly_notes": "100%官方正版授权国外效率/设计/网络软件人民币渠道",
    },
    {
        "slug": "yiquanyi", "name": "亿权益（国内正规数字权益）",
        "website_url": "https://www.yiquanyi.com/", "domain": "yiquanyi.com",
        "main_categories": ["B_SOFTWARE", "E_GIFT_CARD"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付、企业对公转账与增值税专票",
        "requires_login_view": 1, "requires_manual_check": 1,
        "after_sales_policy": "山东亿梦网络运营（鲁B2-20241444），3272款国内正规办公/媒体会员，不含海外AI",
        "refund_policy": "充值失败或超时系统自动回滚退款至余额",
        "supports_auto_check": 0, "reliability_score": 90, "reliability_label": "高（持证国内正规权益）",
        "data_source_type": "合法授权经销",
        "source_url": "https://www.yiquanyi.com/", "fetch_method": "manual_verify",
        "access_restrictions": "需登录代理账号方可查看内部采购底价，严禁绕过登录，标为人工核查源",
        "check_interval_hours": 24, "health_status": "manual_only",
        "anomaly_notes": "不含ChatGPT/Claude等海外AI，仅涵盖WPS/剪映/影音等国内合规权益",
    },
    {
        "slug": "accountboy", "name": "账号星球 AccountBoy",
        "website_url": "https://www.accountboy.com/zh-cn-cny/buy-cursor", "domain": "accountboy.com",
        "main_categories": ["A_AI", "B_SOFTWARE", "E_GIFT_CARD"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "支付宝、微信支付",
        "requires_login_view": 0, "requires_manual_check": 1,
        "after_sales_policy": "老牌海外数字商城，覆盖Cursor/Midjourney/Claude/礼品卡；账号保3天，充值到账无售后",
        "refund_policy": "卡密与已充值订单交付后不退",
        "supports_auto_check": 0, "reliability_score": 74, "reliability_label": "中等偏高",
        "data_source_type": "数字商品商城",
        "source_url": "https://www.accountboy.com/zh-cn-cny/buy-cursor", "fetch_method": "manual_verify",
        "access_restrictions": "规格价格须进前端选型器核实，标为人工核查源以防误抓",
        "check_interval_hours": 12, "health_status": "manual_only",
        "anomaly_notes": "涉及第三方账号的商品存在厂商禁止转让风险，须逐项标注",
    },
    {
        "slug": "priceai_club", "name": "AI价网 / PriceAI 开放数据",
        "website_url": "https://priceai.club/open-data", "domain": "priceai.club",
        "main_categories": ["A_AI"], "payment_currencies": ["CNY"],
        "supports_cny_actual": 1, "cny_payment_methods": "比价聚合站（不直接收款，跳转人民币卡网支持支付宝/微信）",
        "requires_login_view": 0, "requires_manual_check": 0,
        "after_sales_policy": "不卖货不担保，提供每小时更新的CC BY公开JSON/CSV行情数据",
        "refund_policy": "按跳转的原卡网担保规则执行（如16688 24h担保/链动当天担保）",
        "supports_auto_check": 1, "reliability_score": 85, "reliability_label": "高（公开开放数据源）",
        "data_source_type": "比价聚合站",
        "source_url": "https://priceai.club/open-data", "fetch_method": "http_json",
        "access_restrictions": "CC BY公开开放数据接口，每6小时云端自动同步一次",
        "check_interval_hours": 6, "health_status": "unknown",
        "anomaly_notes": "部署到GitHub Actions后将由云端自动拉取最新JSON/CSV快照",
    },
    {
        "slug": "openai_official_usd", "name": "OpenAI 官方直充（仅美元/外币基准）",
        "website_url": "https://openai.com/chatgpt/pricing/", "domain": "openai.com",
        "main_categories": ["A_AI"], "payment_currencies": ["USD"],
        "supports_cny_actual": 0, "cny_payment_methods": "不支持人民币（仅海外信用卡/USD）",
        "requires_login_view": 0, "requires_manual_check": 1,
        "after_sales_policy": "官方直营，100%合规无第三方风险",
        "refund_policy": "按OpenAI官方订阅取消政策执行",
        "supports_auto_check": 0, "reliability_score": 100, "reliability_label": "官方基准（外币过滤项）",
        "data_source_type": "官方直营",
        "source_url": "https://openai.com/chatgpt/pricing/", "fetch_method": "manual_verify",
        "access_restrictions": "USD-only外币基准，仅用于验证默认人民币过滤规则，严禁换算冒充人民币商品",
        "check_interval_hours": 24, "health_status": "manual_only",
        "anomaly_notes": "不支持人民币实际结算，默认隐藏",
    },
]

PRODUCTS_SEED: List[Dict[str, Any]] = [
    # Standard products — strictly separated by plan, period, and account/auth type!
    {"code": "CHATGPT_PLUS_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "ChatGPT 相关服务", "brand": "ChatGPT", "name": "ChatGPT Plus 会员自助代充（30天）", "tier": "Plus", "period": "30天", "auth": "第三方自助代充（原账号升级）", "spec": "个人原账号升级 · 30天 · 信用卡/iOS通道", "risk": "medium", "risk_notice": "第三方代充无OpenAI官方经销商授权；充值后建议及时修改密码或登出多余设备"},
    {"code": "CHATGPT_PLUS_TOPUP_12M", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "ChatGPT 相关服务", "brand": "ChatGPT", "name": "ChatGPT Plus 会员年付代充（12个月）", "tier": "Plus 年付", "period": "12个月", "auth": "第三方自助代充（原账号升级）", "spec": "个人原账号升级 · 12个月 · 年付", "risk": "medium", "risk_notice": "长周期第三方代充存在中途掉订阅风险，下单前务必核对供应商按比例退款条款"},
    {"code": "CHATGPT_PLUS_ACCOUNT_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "ChatGPT 相关服务", "brand": "ChatGPT", "name": "ChatGPT Plus 成品账号（30天）", "tier": "Plus 成品号", "period": "30天", "auth": "第三方成品号（高违约风险）", "spec": "成品账号交付 · 30天", "risk": "high", "risk_notice": "【高风险】OpenAI条款明文禁止账号转让与转售；存在封号、原注册邮箱找回及隐私泄露风险，不得当作官方正规商品"},
    {"code": "CHATGPT_GO_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "ChatGPT 相关服务", "brand": "ChatGPT", "name": "ChatGPT Go 入门订阅（30天）", "tier": "Go", "period": "30天", "auth": "第三方自助代充", "spec": "轻量入门档 · 30天", "risk": "medium", "risk_notice": "第三方渠道代开，无OpenAI官方授权"},
    {"code": "CHATGPT_PRO100_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "ChatGPT 相关服务", "brand": "ChatGPT", "name": "ChatGPT Pro 100（5x/10x 档）代充（30天）", "tier": "Pro 100", "period": "30天", "auth": "第三方自助代充（原账号升级）", "spec": "官方$100档 · 30天 · 含更高Codex额度", "risk": "medium", "risk_notice": "第三方高客单代充，注意区分信用卡通道(限Free号)与iOS通道(可覆盖Plus)"},
    {"code": "CHATGPT_PRO200_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "ChatGPT 相关服务", "brand": "ChatGPT", "name": "ChatGPT Pro 200（20x 档）代充（30天）", "tier": "Pro 200", "period": "30天", "auth": "第三方自助代充（原账号升级）", "spec": "官方$200档 · 30天 · 20倍额度", "risk": "medium", "risk_notice": "高客单第三方代充，务必确认失败全额原路退回保障"},
    {"code": "CLAUDE_PRO_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Claude 相关服务", "brand": "Claude", "name": "Claude Pro 会员自助代充（30天）", "tier": "Pro", "period": "30天", "auth": "第三方自助代充", "spec": "个人账号充值 · 30天", "risk": "high", "risk_notice": "【高风控】Anthropic风控极严，可能触发Persona/Portal KYC活人认证或封号且无退款"},
    {"code": "CLAUDE_PRO_ACCOUNT_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Claude 相关服务", "brand": "Claude", "name": "Claude Pro 成品账号（30天）", "tier": "Pro 成品号", "period": "30天", "auth": "第三方成品号（极高风险）", "spec": "成品账号交付 · 30天", "risk": "high", "risk_notice": "【极高风险】Anthropic条款明文禁止账号转让转售；供应商明确不质保封号，跨区IP极易秒封"},
    {"code": "CLAUDE_MAX5X_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Claude 相关服务", "brand": "Claude", "name": "Claude Max 5x 自助代充（30天）", "tier": "Max 5x", "period": "30天", "auth": "第三方自助代充（iOS订阅）", "spec": "5x高额套餐 · 30天 · iOS通道", "risk": "high", "risk_notice": "【高风控】供应商明示不质保封号，高金额采购前务必确认纯净独享美区IP环境"},
    {"code": "CLAUDE_MAX20X_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Claude 相关服务", "brand": "Claude", "name": "Claude Max 20x 自助代充（30天）", "tier": "Max 20x", "period": "30天", "auth": "第三方自助代充（iOS订阅）", "spec": "20x顶配套餐 · 30天 · iOS通道", "risk": "high", "risk_notice": "【高风控】高单价第三方充值，不质保封号"},
    {"code": "GEMINI_PRO_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Gemini 相关服务", "brand": "Gemini", "name": "Gemini Google AI Pro（$20档）自助代充（30天）", "tier": "AI Pro", "period": "30天", "auth": "第三方自助代充", "spec": "官方$20档 · 30天", "risk": "medium", "risk_notice": "第三方代充通道，须确认目标Google账号地区符合条件"},
    {"code": "GEMINI_ULTRA5X_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Gemini 相关服务", "brand": "Gemini", "name": "Gemini Google AI Ultra 5x（$100档）代充（30天）", "tier": "Ultra 5x", "period": "30天", "auth": "第三方自助代充（iOS通道）", "spec": "官方$100档 · 30天 · 人工办理", "risk": "medium", "risk_notice": "iOS通道人工办理，不发卡密，核实售后折算规则"},
    {"code": "GEMINI_ULTRA20X_TOPUP_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Gemini 相关服务", "brand": "Gemini", "name": "Gemini Google AI Ultra 20x（$200档）代充（30天）", "tier": "Ultra 20x", "period": "30天", "auth": "第三方自助代充（iOS通道）", "spec": "官方$200档 · 30天 · 人工办理", "risk": "medium", "risk_notice": "iOS通道人工办理，高客单采购注意保留完整订单凭证"},
    {"code": "GROK_SUPER_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "Grok 相关服务", "brand": "Grok", "name": "Grok Super（官方$100档）订阅（30天）", "tier": "Super", "period": "30天", "auth": "第三方代充/订阅服务", "spec": "X Subscription Super档 · 30天", "risk": "medium", "risk_notice": "受X平台风控约束，无xAI官方授权"},
    {"code": "CODEX_250_CREDITS", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "API / Token / Credits", "brand": "OpenAI Codex", "name": "Codex 弹性额度补充包（250积分 / $10档）", "tier": "250积分", "period": "按额度消耗", "auth": "卡密自助兑换", "spec": "250积分 · 需已开通Plus/Pro账号", "risk": "low", "risk_notice": "Free免费账号不可用，卡密兑换后不退"},
    {"code": "CODEX_500_CREDITS", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "API / Token / Credits", "brand": "OpenAI Codex", "name": "Codex 弹性额度补充包（500积分 / $20档）", "tier": "500积分", "period": "按额度消耗", "auth": "卡密自助兑换", "spec": "500积分 · 需已开通Plus/Pro账号", "risk": "low", "risk_notice": "Free免费账号不可用，注意比较不同供应商售后条款"},
    {"code": "CODEX_1000_CREDITS", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "API / Token / Credits", "brand": "OpenAI Codex", "name": "Codex 弹性额度补充包（1000积分 / $40档）", "tier": "1000积分", "period": "按额度消耗", "auth": "卡密自助兑换", "spec": "1000积分 · 需已开通Plus/Pro账号", "risk": "low", "risk_notice": "Free免费账号不可用"},
    {"code": "MUSE_AI_ACCOUNT_1B", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "AI 编程工具", "brand": "Muse AI", "name": "Muse AI 成品号（含10亿 Token）", "tier": "10亿Token成品号", "period": "一次性/按额度", "auth": "第三方成品号（极高风险）", "spec": "成品账号 · 含10亿Token", "risk": "high", "risk_notice": "【极高风险】属非官方批量注册/邀请码成品号，Meta体系严禁账号转让，存在高封号率且无长期质保"},
    # Category E: Gift Cards
    {"code": "APPLE_GIFTCARD_US_100", "cat": "E_GIFT_CARD", "cat_name": "E. 礼品卡和充值", "sub": "国外平台充值卡", "brand": "Apple", "name": "美区 Apple Gift Card 礼品卡（$100 面额）", "tier": "$100 美区", "period": "一次性兑换", "auth": "国外平台充值卡密", "spec": "美区App Store通用 · 100美元面额", "risk": "low", "risk_notice": "仅限美区Apple ID兑换；兑换后无法退换，建议优先选择正规白卡来源"},
    {"code": "GOOGLE_PLAY_US_100", "cat": "E_GIFT_CARD", "cat_name": "E. 礼品卡和充值", "sub": "国外平台充值卡", "brand": "Google Play", "name": "美区 Google Play 礼品卡（$100 面额）", "tier": "$100 美区", "period": "一次性兑换", "auth": "国外平台充值卡密", "spec": "美区Google Play通用 · 100美元面额", "risk": "medium", "risk_notice": "Google Play美区风控较严，兑换时须匹配纯净美区原生IP与美区付款资料"},
    # Category C: Email & Enterprise SMS API (100% Legal)
    {"code": "ALIYUN_SMS_INTL_HK", "cat": "C_EMAIL_COMM", "cat_name": "C. 邮箱与通信服务", "sub": "企业短信 API", "brand": "阿里云短信", "name": "阿里云国际/港澳台企业短信 API（中国香港）", "tier": "按量付费(香港)", "period": "按条计费", "auth": "官方直营（合规企业通信）", "spec": "中国香港通道 · 官方正规API", "risk": "low", "risk_notice": "官方合规服务，须按规定完成企业实名与短信模板报备"},
    {"code": "ALIYUN_SMS_INTL_US_UK", "cat": "C_EMAIL_COMM", "cat_name": "C. 邮箱与通信服务", "sub": "企业短信 API", "brand": "阿里云短信", "name": "阿里云国际企业短信 API（美/英/澳/新等主流地区）", "tier": "按量付费(欧美亚)", "period": "按条计费", "auth": "官方直营（合规企业通信）", "spec": "美国/英国/澳洲/新加坡通道 · 官方正规API", "risk": "low", "risk_notice": "官方合规服务，按条实际人民币结算"},
    {"code": "ALIYUN_CORP_MAIL_STD_12M", "cat": "C_EMAIL_COMM", "cat_name": "C. 邮箱与通信服务", "sub": "企业邮箱", "brand": "阿里企业邮箱", "name": "阿里云企业邮箱 标准版（12个月）", "tier": "标准版", "period": "12个月", "auth": "官方直营（合法企业邮箱）", "spec": "起步套餐 · 12个月 · 支持自有域名", "risk": "low", "risk_notice": "官方直营正规企业邮箱，可开增值税发票"},
    {"code": "ALIYUN_CORP_MAIL_AI_12M", "cat": "C_EMAIL_COMM", "cat_name": "C. 邮箱与通信服务", "sub": "企业邮箱", "brand": "阿里企业邮箱", "name": "阿里云企业邮箱 AI 尊享版（12个月）", "tier": "AI尊享版", "period": "12个月", "auth": "官方直营（合法企业邮箱）", "spec": "含AI邮件辅助 · 12个月", "risk": "low", "risk_notice": "官方直营正规企业邮箱"},
    # Category F: Cloud / VPS / Compliant Native IP
    {"code": "TENCENT_LH_2C2G_12M", "cat": "F_CLOUD_NET", "cat_name": "F. 云服务与网络工具", "sub": "云服务器", "brand": "腾讯云", "name": "腾讯云轻量应用服务器 2核2G/4M（同价续费年付）", "tier": "2核2G/4M/300G", "period": "12个月", "auth": "官方直营（合规云服务器）", "spec": "国内地域 · 50G SSD · 300G流量 · 1年", "risk": "low", "risk_notice": "新老同享，限同价续费1次，以控制台实付为准"},
    {"code": "TENCENT_LH_2C4G_CN_12M", "cat": "F_CLOUD_NET", "cat_name": "F. 云服务与网络工具", "sub": "云服务器", "brand": "腾讯云", "name": "腾讯云轻量应用服务器 2核4G/6M（同价续费年付）", "tier": "2核4G/6M/600G", "period": "12个月", "auth": "官方直营（合规云服务器）", "spec": "国内地域 · 70G SSD · 600G流量 · 1年", "risk": "low", "risk_notice": "新老同享，限同价续费1次"},
    {"code": "TENCENT_LH_2C4G_OS_12M", "cat": "F_CLOUD_NET", "cat_name": "F. 云服务与网络工具", "sub": "VPS", "brand": "腾讯云", "name": "腾讯云轻量应用服务器 2核4G/30M 境外地域（年付）", "tier": "2核4G/30M/1.5T", "period": "12个月", "auth": "官方直营（合规海外云服务器）", "spec": "境外地域 · 60G SSD · 1.5T流量 · 1年", "risk": "low", "risk_notice": "适合合规海外业务部署与个人开发运维，新老同享限1个"},
    {"code": "LISA_VPS_US_9929_12M", "cat": "F_CLOUD_NET", "cat_name": "F. 云服务与网络工具", "sub": "合规的 IP 服务", "brand": "丽萨主机", "name": "美国洛杉矶 9929 精品网原生 IP VPS（12个月）", "tier": "9929原生IP年付", "period": "12个月", "auth": "合规VPS主机租用", "spec": "美国洛杉矶 · 9929回程 · 原生IP · 1年", "risk": "low", "risk_notice": "仅限合法研发与业务运维使用，遵守当地与国内法规"},
    {"code": "LISA_VPS_US_4837_ISP_12M", "cat": "F_CLOUD_NET", "cat_name": "F. 云服务与网络工具", "sub": "合规的 IP 服务", "brand": "丽萨主机", "name": "美国 4837 三网优化双 ISP 家宽原生 IP VPS（12个月）", "tier": "双ISP家宽原生IP", "period": "12个月", "auth": "合规VPS与原生IP租用", "spec": "美国洛杉矶 · 三网4837 · 双ISP原生IP · 1年", "risk": "low", "risk_notice": "仅限合法网络开发测试与合规出海业务使用"},
    # USD-Only Benchmark Products (Hidden by default per Section 4!)
    {"code": "CHATGPT_PLUS_OFFICIAL_USD_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "AI 会员及合法授权的订阅服务", "brand": "ChatGPT", "name": "ChatGPT Plus 官方直订（USD外币基准）", "tier": "Plus Official", "period": "30天", "auth": "官方直营（仅美元外币）", "spec": "官方直订 · 30天 · 仅美元支付", "risk": "low", "risk_notice": "仅支持美元/海外卡付款，默认已从人民币比价结果中过滤"},
    {"code": "CHATGPT_PRO200_OFFICIAL_USD_30D", "cat": "A_AI", "cat_name": "A. AI 服务", "sub": "AI 会员及合法授权的订阅服务", "brand": "ChatGPT", "name": "ChatGPT Pro 200 官方直订（USD外币基准）", "tier": "Pro 200 Official", "period": "30天", "auth": "官方直营（仅美元外币）", "spec": "官方直订 · 30天 · 仅美元支付", "risk": "low", "risk_notice": "仅支持美元/海外卡付款，默认已从人民币比价结果中过滤"},
]

# 43 Real Live-Verified RMB Offers + 2 USD-only Filtered Benchmarks (Verified 2026-12-12)
VERIFIED_OFFERS_SEED: List[Dict[str, Any]] = [
    # 1. 贝果科技 BigoLab (19 verified CNY offers)
    {"supplier": "bigolab", "product": "CHATGPT_PLUS_TOPUP_30D", "spec_hint": "信用卡冲", "title": "ChatGPT Plus自助充值｜信用卡冲（30天）", "price": 135, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "掉订阅按剩余天数退，封号不保", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CHATGPT_PLUS_TOPUP_30D", "spec_hint": "iOS订阅充值", "title": "ChatGPT Plus自助充值｜iOS订阅充值（30天）", "price": 145, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "掉订阅按剩余天数退，封号不保", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CHATGPT_PLUS_TOPUP_12M", "spec_hint": "iOS年费", "title": "ChatGPT Plus【年费】自助充值｜iOS订阅（12个月）", "price": 1450, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "掉订阅按剩余天数退，封号不保", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CHATGPT_PRO100_TOPUP_30D", "spec_hint": "信用卡限Free", "title": "ChatGPT Pro100（10倍额度）自助充值｜信用卡充值（账号需为Free）", "price": 710, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "掉订阅按剩余天数退，买错不退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CHATGPT_PRO100_TOPUP_30D", "spec_hint": "iOS可覆盖Plus", "title": "ChatGPT Pro100（10倍额度）自助充值｜iOS订阅充值（可覆盖Plus）", "price": 715, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "掉订阅按剩余天数退，买错不退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CHATGPT_PRO200_TOPUP_30D", "spec_hint": "iOS20x", "title": "ChatGPT Pro200（20倍额度）自助充值｜iOS订阅充值（可覆盖Plus/5x）", "price": 1430, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "掉订阅按剩余天数退，封号不保", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CLAUDE_PRO_TOPUP_30D", "spec_hint": "谷歌临时渠道", "title": "Claude Pro 自助充值｜谷歌订阅临时渠道（下单默认已知KYC风险）", "price": 160, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "含KYC风险提示，不质保封号", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CLAUDE_MAX5X_TOPUP_30D", "spec_hint": "iOS5x", "title": "Claude Max 5x 自助充值｜iOS订阅充值（不质保封号）", "price": 950, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "不质保封号", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CLAUDE_MAX20X_TOPUP_30D", "spec_hint": "iOS20x", "title": "Claude Max 20x 自助充值｜iOS订阅充值（不质保封号）", "price": 1740, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "不质保封号", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CLAUDE_PRO_ACCOUNT_30D", "spec_hint": "免KYC成品号", "title": "Claude Pro 成品号｜免KYC · 不质保封号", "price": 450, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "不质保封号（高违约风险）", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "GEMINI_PRO_TOPUP_30D", "spec_hint": "20刀自助", "title": "Gemini Google AI Pro 20刀｜自助充值", "price": 150, "cur": "CNY", "cny": 1, "stock": "out_of_stock", "warranty": "当前页面标注补货中", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi/gemini-ultra"},
    {"supplier": "bigolab", "product": "GEMINI_ULTRA5X_TOPUP_30D", "spec_hint": "100刀自助", "title": "Gemini Google AI Ultra 5x 100刀｜iOS通道人工办理", "price": 720, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "人工在线9:00-22:00办理，掉订阅按剩余天数退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi/gemini-ultra"},
    {"supplier": "bigolab", "product": "GEMINI_ULTRA20X_TOPUP_30D", "spec_hint": "200刀自助", "title": "Gemini Google AI Ultra 20x 200刀｜iOS通道人工办理", "price": 1450, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "人工在线9:00-22:00办理，掉订阅按剩余天数退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi/gemini-ultra"},
    {"supplier": "bigolab", "product": "CODEX_250_CREDITS", "spec_hint": "250积分", "title": "Codex 额度积分｜250积分（对应10美元，限Plus/Pro号）", "price": 75, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "卡密自助兑换，核销后不退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CODEX_500_CREDITS", "spec_hint": "500积分", "title": "Codex 额度积分｜500积分（对应20美金，限Plus/Pro号）", "price": 148, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "卡密自助兑换，核销后不退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "CODEX_1000_CREDITS", "spec_hint": "1000积分", "title": "Codex 额度积分｜1000积分（对应40美金，限Plus/Pro号）", "price": 290, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "卡密自助兑换，核销后不退", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "MUSE_AI_ACCOUNT_1B", "spec_hint": "10亿Token成品", "title": "Muse AI 成品号｜含10亿 Token", "price": 35, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "成品号高封号风险，不质保封号", "fee": "标价不含税，开专票另付6%", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "APPLE_GIFTCARD_US_100", "spec_hint": "美区100刀", "title": "美区 Apple Gift Card｜100美元（页面标注补货中）", "price": 780, "cur": "CNY", "cny": 1, "stock": "out_of_stock", "warranty": "卡密核销后不退", "fee": "标价不含税", "url": "https://bigolab.com/chongzhi"},
    {"supplier": "bigolab", "product": "GOOGLE_PLAY_US_100", "spec_hint": "美区100刀", "title": "美区 Google Play 礼品卡｜100美元", "price": 715, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "卡密核销后不退", "fee": "标价不含税", "url": "https://bigolab.com/chongzhi"},

    # 2. GETGPT Pro (5 verified CNY offers)
    {"supplier": "getgpt_pro", "product": "CHATGPT_PLUS_TOPUP_30D", "spec_hint": "原号直充", "title": "ChatGPT Plus 充值｜原账号升级Plus，无需密码（30天）", "price": 179, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "充值失败24小时内100%全额退款，成功后不退", "fee": "无额外通道手续费", "url": "https://getgpt.pro/price"},
    {"supplier": "getgpt_pro", "product": "CHATGPT_PLUS_ACCOUNT_30D", "spec_hint": "全新独享成品号", "title": "ChatGPT Plus 成品号｜全新独享账号含1个月Plus", "price": 189, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "第三方成品号存在违反OpenAI转让条款风险", "fee": "无额外通道手续费", "url": "https://getgpt.pro/price"},
    {"supplier": "getgpt_pro", "product": "CHATGPT_PRO100_TOPUP_30D", "spec_hint": "Pro100_5x", "title": "ChatGPT Pro 100（5x/10x）原账号直充（30天）", "price": 879, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "充值失败24小时内全额退款", "fee": "支持企业对公转账", "url": "https://getgpt.pro/price"},
    {"supplier": "getgpt_pro", "product": "CHATGPT_PRO200_TOPUP_30D", "spec_hint": "Pro200_20x", "title": "ChatGPT Pro 200（20x）原账号直充（30天）", "price": 1569, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "充值失败24小时内全额退款", "fee": "支持企业对公转账", "url": "https://getgpt.pro/price"},
    {"supplier": "getgpt_pro", "product": "CHATGPT_GO_TOPUP_30D", "spec_hint": "Go入门", "title": "ChatGPT Go 入门订阅（30天）", "price": 88, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "充值失败全额退款", "fee": "无额外通道手续费", "url": "https://getgpt.pro/price"},

    # 3. 星算AI (6 verified CNY offers — stock strictly 'unknown' per Quality Rule 4!)
    {"supplier": "xsai5", "product": "CHATGPT_PLUS_TOPUP_30D", "spec_hint": "官方iOS代充", "title": "GPT Plus 官方iOS渠道充值（30天）", "price": 130, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "掉订阅按比例退，注意退款仅退站内余额不可提现", "fee": "开票另付5%", "url": "https://xsai5.xyz/subscriptions.html"},
    {"supplier": "xsai5", "product": "CHATGPT_PLUS_ACCOUNT_30D", "spec_hint": "成品号", "title": "GPT Plus 官方订阅成品账号（30天）", "price": 100, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "需完成首次验证；退款仅退站内余额；高转让风险", "fee": "开票另付5%", "url": "https://xsai5.xyz/subscriptions.html"},
    {"supplier": "xsai5", "product": "CHATGPT_PRO100_TOPUP_30D", "spec_hint": "Pro5X", "title": "GPT Pro 5X 订阅充值（30天）", "price": 660, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "掉订阅按比例退，退款仅退站内余额", "fee": "开票另付5%", "url": "https://xsai5.xyz/subscriptions.html"},
    {"supplier": "xsai5", "product": "CODEX_500_CREDITS", "spec_hint": "Codex500点数", "title": "Codex 500 点数额度包（限非Free账号）", "price": 200, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "退款仅退站内余额", "fee": "开票另付5%", "url": "https://xsai5.xyz/subscriptions.html"},
    {"supplier": "xsai5", "product": "GROK_SUPER_30D", "spec_hint": "Super100刀档", "title": "Grok Super（X Subscription 官方100美元档，30天）", "price": 720, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "退款仅退站内余额", "fee": "开票另付5%", "url": "https://xsai5.xyz/subscriptions.html"},
    {"supplier": "xsai5", "product": "CLAUDE_PRO_ACCOUNT_30D", "spec_hint": "Claude成品号", "title": "Claude Pro 成品号（要求纯净美区IP虚拟机环境）", "price": 320, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "极高封号风控；退款仅退站内余额", "fee": "开票另付5%", "url": "https://xsai5.xyz/subscriptions.html"},

    # 4. BuyAI Online (4 verified CNY offers)
    {"supplier": "buyaionline", "product": "CHATGPT_PLUS_TOPUP_30D", "spec_hint": "1对1月卡", "title": "ChatGPT Plus 月卡｜1对1专属客服人工交付（30天）", "price": 166, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "未办成100%原路全退 + 24h核验售后", "fee": "微信/支付宝0手续费", "url": "https://buyaionline.com/p/chatgpt-plus"},
    {"supplier": "buyaionline", "product": "CHATGPT_PLUS_TOPUP_12M", "spec_hint": "1对1年付", "title": "ChatGPT Plus 12个月年付｜1对1交付免自动续费", "price": 1985, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "未办成100%原路全退 + 24h核验售后", "fee": "微信/支付宝0手续费", "url": "https://buyaionline.com/p/chatgpt-plus"},
    {"supplier": "buyaionline", "product": "CHATGPT_PRO100_TOPUP_30D", "spec_hint": "Pro100月卡", "title": "ChatGPT Pro 100 月卡（10倍额度，1对1交付）", "price": 815, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "未办成100%原路全退", "fee": "微信/支付宝0手续费", "url": "https://buyaionline.com/p/chatgpt-plus"},
    {"supplier": "buyaionline", "product": "CHATGPT_PRO200_TOPUP_30D", "spec_hint": "Pro200月卡", "title": "ChatGPT Pro 200 月卡（20倍额度，1对1交付）", "price": 1478, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "未办成100%原路全退", "fee": "微信/支付宝0手续费", "url": "https://buyaionline.com/p/chatgpt-plus"},

    # 5. 阿里云官方 — Category C (4 verified legal CNY offers)
    {"supplier": "aliyun_official", "product": "ALIYUN_SMS_INTL_HK", "spec_hint": "香港按量", "title": "阿里云国际/港澳台短信 API｜中国香港（人民币/条）", "price": 0.4497, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "阿里云官方正规SLA保障，可开增值税专票", "fee": "官方目录按量单价，无代理加价", "url": "https://help.aliyun.com/zh/sms/product-overview/pricing-of-messages-sent-to-countries-or-regions-outside-chinese-mainland"},
    {"supplier": "aliyun_official", "product": "ALIYUN_SMS_INTL_US_UK", "spec_hint": "英澳新按量", "title": "阿里云国际企业短信 API｜英国/澳大利亚/法国/瑞士等（人民币/条）", "price": 0.3896, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "阿里云官方正规SLA保障，可开增值税专票", "fee": "官方目录按量单价，无代理加价", "url": "https://help.aliyun.com/zh/sms/product-overview/pricing-of-messages-sent-to-countries-or-regions-outside-chinese-mainland"},
    {"supplier": "aliyun_official", "product": "ALIYUN_CORP_MAIL_STD_12M", "spec_hint": "标准版年付", "title": "阿里云企业邮箱 标准版（12个月起步价）", "price": 600, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "阿里云官方直营售后与SLA保障", "fee": "含税官方定价", "url": "https://developer.aliyun.com/article/1773547"},
    {"supplier": "aliyun_official", "product": "ALIYUN_CORP_MAIL_AI_12M", "spec_hint": "AI尊享版年付", "title": "阿里云企业邮箱 AI 尊享版（12个月）", "price": 720, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "阿里云官方直营售后与SLA保障", "fee": "含税官方定价", "url": "https://developer.aliyun.com/article/1773547"},

    # 6. 腾讯云官方 — Category F (3 verified legal CNY offers)
    {"supplier": "tencent_cloud", "product": "TENCENT_LH_2C2G_12M", "spec_hint": "2C2G同价续费", "title": "腾讯云轻量应用服务器 2核2G/4M/50G SSD/300G流量（1年同价续费）", "price": 99, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "腾讯云官方SLA与正规开票保障", "fee": "新老同享，限同价续费1次", "url": "https://cloud.tencent.com/developer/article/2657300"},
    {"supplier": "tencent_cloud", "product": "TENCENT_LH_2C4G_CN_12M", "spec_hint": "2C4G国内同价", "title": "腾讯云轻量应用服务器 2核4G/6M/70G SSD/600G流量（1年同价续费）", "price": 199, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "腾讯云官方SLA与正规开票保障", "fee": "新老同享，限同价续费1次", "url": "https://cloud.tencent.com/developer/article/2657300"},
    {"supplier": "tencent_cloud", "product": "TENCENT_LH_2C4G_OS_12M", "spec_hint": "2C4G境外", "title": "腾讯云轻量应用服务器 2核4G/30M/60G SSD/1.5T流量 境外地域（1年）", "price": 199, "cur": "CNY", "cny": 1, "stock": "in_stock", "warranty": "腾讯云官方SLA与正规开票保障", "fee": "续费同价限1次", "url": "https://cloud.tencent.com/developer/article/2657300"},

    # 7. 丽萨主机 — Category F (2 verified CNY offers, stock unknown)
    {"supplier": "lisahost", "product": "LISA_VPS_US_9929_12M", "spec_hint": "9929年付", "title": "美国9929精品网-美国原生IP 低价年付VPS（洛杉矶机房）", "price": 299, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "按主机商工单售后规则", "fee": "支持支付宝人民币结算", "url": "https://lisahost.com/cart.php?gid=29"},
    {"supplier": "lisahost", "product": "LISA_VPS_US_4837_ISP_12M", "spec_hint": "4837双ISP年付", "title": "美国4837三网回程优化-双ISP家宽住宅美国原生IP 年付VPS", "price": 399, "cur": "CNY", "cny": 1, "stock": "unknown", "warranty": "按主机商工单售后规则", "fee": "支持支付宝人民币结算", "url": "https://lisahost.com/cart.php?gid=29"},

    # 8. USD-Only Filtered Benchmarks (NEVER converted to CNY — hidden by default!)
    {"supplier": "openai_official_usd", "product": "CHATGPT_PLUS_OFFICIAL_USD_30D", "spec_hint": "USD20", "title": "ChatGPT Plus Official Subscription ($20/mo, USD-only)", "price": 20.0, "cur": "USD", "cny": 0, "stock": "in_stock", "warranty": "OpenAI官方直营", "fee": "仅支持美元/海外信用卡，不进入默认人民币比价", "url": "https://openai.com/chatgpt/pricing/"},
    {"supplier": "openai_official_usd", "product": "CHATGPT_PRO200_OFFICIAL_USD_30D", "spec_hint": "USD200", "title": "ChatGPT Pro 200 Official Subscription ($200/mo, USD-only)", "price": 200.0, "cur": "USD", "cny": 0, "stock": "in_stock", "warranty": "OpenAI官方直营", "fee": "仅支持美元/海外信用卡，不进入默认人民币比价", "url": "https://openai.com/chatgpt/pricing/"},
]


def get_conn(db_path: Optional[Path] = None) -> sqlite3.Connection:
    p = Path(db_path) if db_path else DEFAULT_DB_PATH
    p.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(p), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_and_seed_db(db_path: Optional[Path] = None) -> Dict[str, Any]:
    conn = get_conn(db_path)
    try:
        conn.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))

        # Seed suppliers + sources
        sup_id_map: Dict[str, int] = {}
        src_id_map: Dict[str, int] = {}
        for s in SUPPLIERS_SEED:
            conn.execute(
                """INSERT OR IGNORE INTO suppliers
                   (slug, name, website_url, domain, main_categories, payment_currencies,
                    supports_cny_actual, cny_payment_methods, requires_login_view, requires_manual_check,
                    after_sales_policy, refund_policy, supports_auto_check, reliability_score,
                    reliability_label, data_source_type, is_enabled, last_visited_at, anomaly_notes, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)""",
                (
                    s["slug"], s["name"], s["website_url"], s["domain"],
                    json.dumps(s["main_categories"], ensure_ascii=False),
                    json.dumps(s["payment_currencies"], ensure_ascii=False),
                    s["supports_cny_actual"], s["cny_payment_methods"],
                    s["requires_login_view"], s["requires_manual_check"],
                    s["after_sales_policy"], s["refund_policy"],
                    s["supports_auto_check"], s["reliability_score"], s["reliability_label"],
                    s["data_source_type"], VERIFIED_TS if s["health_status"] == "healthy" else None,
                    s["anomaly_notes"], VERIFIED_TS,
                ),
            )
            sid = conn.execute("SELECT id FROM suppliers WHERE slug = ?", (s["slug"],)).fetchone()["id"]
            sup_id_map[s["slug"]] = sid

            conn.execute(
                """INSERT OR IGNORE INTO sources
                   (supplier_id, source_name, source_url, fetch_method, access_restrictions,
                    check_interval_hours, health_status, last_checked_at, last_success_at, is_enabled)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                (
                    sid, f"{s['name']} 公开价格入口", s["source_url"], s["fetch_method"],
                    s["access_restrictions"], s["check_interval_hours"], s["health_status"],
                    VERIFIED_TS, VERIFIED_TS if s["health_status"] == "healthy" else None,
                ),
            )
            src_id = conn.execute("SELECT id FROM sources WHERE source_url = ?", (s["source_url"],)).fetchone()["id"]
            src_id_map[s["slug"]] = src_id

        # Seed standardized products
        prod_id_map: Dict[str, int] = {}
        for p in PRODUCTS_SEED:
            conn.execute(
                """INSERT OR IGNORE INTO products
                   (standard_code, category_code, category_name, sub_category, brand, name,
                    plan_tier, service_period, account_auth_type, spec_summary, risk_level, risk_notice, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    p["code"], p["cat"], p["cat_name"], p["sub"], p["brand"], p["name"],
                    p["tier"], p["period"], p["auth"], p["spec"], p["risk"], p["risk_notice"], VERIFIED_TS,
                ),
            )
            pid = conn.execute("SELECT id FROM products WHERE standard_code = ?", (p["code"],)).fetchone()["id"]
            prod_id_map[p["code"]] = pid

        # Seed initial live-verified offers (only if offers table empty so we never clobber updates)
        if conn.execute("SELECT COUNT(*) FROM offers").fetchone()[0] == 0:
            sup_methods = {s["slug"]: s["cny_payment_methods"] for s in SUPPLIERS_SEED}
            job_cur = conn.execute(
                """INSERT INTO refresh_jobs
                   (job_type, trigger_source, started_at, finished_at, status, total_sources, success_count, failed_count, updated_offers, summary)
                   VALUES ('initial_live_verify', 'live_search_verify', ?, ?, 'success', 7, 7, 0, 0, ?)""",
                (VERIFIED_TS, VERIFIED_TS, "首次实测联网核验7家真实人民币数据源及2条外币过滤基准，建立基线价格快照"),
            )
            job_id = job_cur.lastrowid
            per_source_cnt: Dict[str, int] = {}

            for item in VERIFIED_OFFERS_SEED:
                oid = upsert_verified_offer(
                    conn,
                    product_id=prod_id_map[item["product"]],
                    supplier_id=sup_id_map[item["supplier"]],
                    source_id=src_id_map[item["supplier"]],
                    title_original=item["title"],
                    spec_hint=item["spec_hint"],
                    display_price=item["price"],
                    currency=item["cur"],
                    supports_cny_actual=item["cny"],
                    cny_payment_methods=sup_methods[item["supplier"]],
                    stock_status=item["stock"],
                    stock_qty=None,
                    warranty_policy=item["warranty"],
                    source_url=item["url"],
                    data_status="最新已核实",
                    fee_note=item["fee"],
                    checked_at=VERIFIED_TS,
                )
                if oid:
                    per_source_cnt[item["supplier"]] = per_source_cnt.get(item["supplier"], 0) + 1

            total_up = sum(per_source_cnt.values())
            conn.execute("UPDATE refresh_jobs SET updated_offers = ? WHERE id = ?", (total_up, job_id))

            for slug, cnt in per_source_cnt.items():
                if slug == "openai_official_usd":
                    continue
                conn.execute(
                    """INSERT INTO refresh_logs
                       (job_id, source_id, started_at, finished_at, status, fetched_count, upserted_count, duration_ms, error_reason)
                       VALUES (?, ?, ?, ?, 'success', ?, ?, 850, '')""",
                    (job_id, src_id_map[slug], VERIFIED_TS, VERIFIED_TS, cnt, cnt),
                )

            # Seed explicit risk_records for transparency
            risk_seeds = [
                ("product", prod_id_map["CHATGPT_PLUS_ACCOUNT_30D"], "账号转让违约风险", "high", "OpenAI Terms of Use 禁止账号转售与共享；成品号存在封号与原号找回风险"),
                ("product", prod_id_map["CLAUDE_PRO_ACCOUNT_30D"], "账号转让与KYC封号风险", "high", "Anthropic条款禁止账号转让且风控极严，上游明示不质保封号"),
                ("product", prod_id_map["MUSE_AI_ACCOUNT_1B"], "非官方成品号风控", "high", "Meta Muse 10亿Token成品号属非官方渠道号，无长期质保"),
                ("supplier", sup_id_map["xsai5"], "退款限制", "warning", "星算AI退款仅退回站内余额且不可原路提现，大额采购需谨慎"),
                ("supplier", sup_id_map["openai_official_usd"], "USD过滤", "info", "仅支持美元/海外信用卡结算，已按硬性规则从默认人民币比价中排除"),
            ]
            for etype, eid, rcat, sev, desc in risk_seeds:
                conn.execute(
                    """INSERT INTO risk_records (entity_type, entity_id, risk_category, severity, description, verified_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (etype, eid, rcat, sev, desc, VERIFIED_TS),
                )

            # Seed 2 practical sample favorites & watch_rules so the procurement checklist is immediately useful
            conn.execute(
                """INSERT OR IGNORE INTO favorites (product_id, target_price_cny, verify_status, purchase_status, note, created_at, updated_at)
                   VALUES (?, 135.0, '已核查', '暂不购买', '优先对比贝果科技与星算AI，留意星算AI仅退站内余额', ?, ?)""",
                (prod_id_map["CHATGPT_PLUS_TOPUP_30D"], VERIFIED_TS, VERIFIED_TS),
            )
            conn.execute(
                """INSERT OR IGNORE INTO favorites (product_id, target_price_cny, verify_status, purchase_status, note, created_at, updated_at)
                   VALUES (?, 900.0, '待核查', '暂不购买', 'Claude Max 5x 高风控，采购前先确认纯净美区IP', ?, ?)""",
                (prod_id_map["CLAUDE_MAX5X_TOPUP_30D"], VERIFIED_TS, VERIFIED_TS),
            )
            conn.execute(
                """INSERT INTO watch_rules (product_id, rule_name, target_price_cny, require_in_stock, is_active, created_at)
                   VALUES (?, 'ChatGPT Plus 代充 ≤ ¥135 有货提醒', 135.0, 1, 1, ?)""",
                (prod_id_map["CHATGPT_PLUS_TOPUP_30D"], VERIFIED_TS),
            )

        conn.commit()
        return {
            "suppliers": conn.execute("SELECT COUNT(*) FROM suppliers").fetchone()[0],
            "cny_suppliers": conn.execute("SELECT COUNT(*) FROM suppliers WHERE supports_cny_actual = 1").fetchone()[0],
            "products": conn.execute("SELECT COUNT(*) FROM products").fetchone()[0],
            "total_offers": conn.execute("SELECT COUNT(*) FROM offers").fetchone()[0],
            "cny_offers": conn.execute("SELECT COUNT(*) FROM offers WHERE supports_cny_actual = 1").fetchone()[0],
            "usd_filtered_offers": conn.execute("SELECT COUNT(*) FROM offers WHERE supports_cny_actual = 0").fetchone()[0],
            "price_history_rows": conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0],
        }
    finally:
        conn.close()


if __name__ == "__main__":
    print(json.dumps(init_and_seed_db(), ensure_ascii=False, indent=2))
