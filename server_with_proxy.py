#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
台股線圖分析系統 - 本地伺服器與 API 代理
提供：
- 靜態檔案服務 (index.html)
- SQLite 資料庫 (stock_helper.db) 讀寫與缺口自動補齊
- Yahoo Finance / 證交所 / 櫃買中心 / 期交所 / FinMind 代理
"""

import csv
import gzip
import http.client
import http.server
import io
import json
import os
import re
import socket
import socketserver
import sqlite3
import ssl
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import webbrowser
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta

try:
    import brotli
except ImportError:
    brotli = None

DB_FILE = "stock_helper.db"
CANDIDATE_PORTS = [8000, 8080, 8888, 9000, 3000]
MARGIN_START_DATE = "2026-08-03"

# 附錄 A.1：搜尋用別名表（51 筆，依此順序比對）
STOCK_SEARCH_ALIASES = [
    ("台積電", "2330"),
    ("台積", "2330"),
    ("鴻海", "2317"),
    ("富士康", "2317"),
    ("聯發科", "2454"),
    ("發哥", "2454"),
    ("台塑", "1301"),
    ("台化", "1326"),
    ("國泰金", "2882"),
    ("富邦金", "2881"),
    ("中華電", "2412"),
    ("中華電信", "2412"),
    ("台達電", "2308"),
    ("廣達", "2382"),
    ("仁寶", "2324"),
    ("華碩", "2357"),
    ("宏碁", "2353"),
    ("聯電", "2303"),
    ("南亞科", "2408"),
    ("友達", "2409"),
    ("群創", "3481"),
    ("奇美", "3481"),
    ("日月光", "3711"),
    ("矽品", "2325"),
    ("大立光", "3008"),
    ("玉晶光", "3406"),
    ("可成", "2474"),
    ("和碩", "4938"),
    ("緯創", "3231"),
    ("英業達", "2356"),
    ("微星", "2377"),
    ("技嘉", "2376"),
    ("信邦", "3023"),
    ("聯詠", "3034"),
    ("晶豪科", "3006"),
    ("義隆", "2458"),
    ("聯強", "2347"),
    ("遠傳", "4904"),
    ("台灣大", "3045"),
    ("統一", "1216"),
    ("統一超", "2912"),
    ("全家", "5903"),
    ("寶成", "9904"),
    ("豐泰", "9910"),
    ("儒鴻", "1476"),
    ("聚陽", "1477"),
    ("長榮", "2603"),
    ("長榮海", "2603"),
    ("陽明", "2609"),
    ("陽明海", "2609"),
    ("萬海", "2615"),
]

# 附錄 A.2：代號→名稱表（69 筆）
STOCK_CODE_NAMES = {
    "2330": "台積電",
    "2317": "鴻海",
    "2454": "聯發科",
    "1301": "台塑",
    "1326": "台化",
    "2882": "國泰金",
    "2881": "富邦金",
    "2412": "中華電",
    "2308": "台達電",
    "2382": "廣達",
    "2324": "仁寶",
    "2357": "華碩",
    "2353": "宏碁",
    "2303": "聯電",
    "2408": "南亞科",
    "2409": "友達",
    "3481": "群創",
    "3711": "日月光",
    "2325": "矽品",
    "3008": "大立光",
    "3406": "玉晶光",
    "2474": "可成",
    "4938": "和碩",
    "3231": "緯創",
    "2356": "英業達",
    "2377": "微星",
    "2376": "技嘉",
    "3023": "信邦",
    "3034": "聯詠",
    "3006": "晶豪科",
    "2458": "義隆",
    "2347": "聯強",
    "4904": "遠傳",
    "3045": "台灣大",
    "1216": "統一",
    "2912": "統一超",
    "5903": "全家",
    "9904": "寶成",
    "9910": "豐泰",
    "1476": "儒鴻",
    "1477": "聚陽",
    "2603": "長榮",
    "2609": "陽明",
    "2615": "萬海",
    "1101": "台泥",
    "1102": "亞泥",
    "1201": "味全",
    "1210": "大成",
    "1227": "佳格",
    "1231": "聯華食",
    "1232": "大統益",
    "1402": "遠東新",
    "1414": "東和鋼",
    "1423": "潤泰材",
    "1440": "南紡",
    "1451": "年興",
    "1453": "大魯閣",
    "1504": "東陽",
    "1521": "大億",
    "1522": "堤維西",
    "1604": "聲寶",
    "1605": "華新",
    "1701": "中石化",
    "1702": "南僑",
    "1707": "葡萄王",
    "1714": "和桐",
    "1718": "中纖",
    "1722": "台肥",
    "1737": "臺鹽",
}

# 全域鎖與節流／快取狀態
GLOBAL_SYNC_LOCK = threading.Lock()
SCRIPT_LAST_RUN = {}      # key: (script_name, args_tuple) -> float timestamp
SCRIPT_LAST_ERROR = {}    # key: script_name -> str last error message
GAP_ATTEMPTS = {}         # key: (category, gap_first, gap_last) -> float timestamp
FMTQIK_CACHE = {}         # key: "YYYY-MM" -> {"data": {date: {value, close_price}}, "fetched_at": float}
FMTQIK_LOCK = threading.Lock()


def create_unverified_ssl():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def sanitize_ascii(text):
    if text is None:
        return ""
    s = str(text).replace("\r", " ").replace("\n", " ")
    return "".join(ch if 32 <= ord(ch) < 127 else "?" for ch in s)


def get_db_connection():
    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_database():
    conn = get_db_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS watchlist (
                code TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS indicators (
                date TEXT PRIMARY KEY,
                foreign_buy REAL,
                foreign_sell REAL,
                foreign_net REAL,
                trust_buy REAL,
                trust_sell REAL,
                trust_net REAL,
                dealer_buy REAL,
                dealer_sell REAL,
                dealer_net REAL,
                volume REAL,
                close_price REAL,
                futures REAL,
                retail REAL,
                timestamp TIMESTAMP
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS margin_stats (
                date TEXT PRIMARY KEY,
                keep_rate REAL,
                call_acc INTEGER,
                exe_acc INTEGER,
                timestamp TIMESTAMP
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS futures_data (
                date TEXT PRIMARY KEY,
                value REAL NOT NULL,
                change REAL,
                timestamp TIMESTAMP
            )
            """
        )
        conn.commit()
    finally:
        conn.close()
    print(f"[DB] 資料庫初始化完成: {DB_FILE}")


def get_latest_after_hours_date():
    """6.1 最近應有盤後資料日（本機時間 >= 15:30 用今天，否則昨天；週六日退至週五）"""
    now = datetime.now()
    if (now.hour, now.minute) >= (15, 30):
        d = now.date()
    else:
        d = now.date() - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d.strftime("%Y-%m-%d")


def parse_ymd(s):
    return datetime.strptime(s, "%Y-%m-%d").date()


def find_missing_weekdays(start_str, end_str, existing_dates):
    """6.1 從 start_str 走到 min(end_str, 最近應有盤後資料日)，回傳不在 existing_dates 的平日清單"""
    latest = get_latest_after_hours_date()
    eff_end_str = min(end_str, latest)
    if start_str > eff_end_str:
        return []
    cur = parse_ymd(start_str)
    end_d = parse_ymd(eff_end_str)
    missing = []
    while cur <= end_d:
        if cur.weekday() < 5:
            ds = cur.strftime("%Y-%m-%d")
            if ds not in existing_dates:
                missing.append(ds)
        cur += timedelta(days=1)
    return missing


def run_update_script(script_name, args=(), min_interval=60, env_overrides=None):
    """6.2 以目前 Python 直譯器執行子腳本，並依 (script_name, args) 節流；失敗時不鎖定節流"""
    key = (script_name, tuple(args))
    with GLOBAL_SYNC_LOCK:
        now = time.time()
        last = SCRIPT_LAST_RUN.get(key)
        if last is not None and (now - last) < min_interval:
            return False

        script_path = os.path.join(os.getcwd(), script_name)
        cmd = [sys.executable, script_path] + list(args)
        env = os.environ.copy()
        if env_overrides:
            for k, v in env_overrides.items():
                if v:
                    env[k] = v
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=60,
                env=env,
            )
            out_lines = proc.stdout.strip().splitlines() if proc.stdout else []
            last_line = out_lines[-1] if out_lines else ""
            if proc.returncode != 0:
                err_msg = last_line or (proc.stderr.strip().splitlines()[-1] if proc.stderr and proc.stderr.strip() else f"exit code {proc.returncode}")
                SCRIPT_LAST_ERROR[script_name] = err_msg
                print(f"[SCRIPT] {script_name} 結束碼 {proc.returncode}: {err_msg}")
                return False
            SCRIPT_LAST_RUN[key] = time.time()
            SCRIPT_LAST_ERROR.pop(script_name, None)
            if last_line:
                print(f"[SCRIPT] {script_name}: {last_line}")
            return True
        except Exception as e:
            SCRIPT_LAST_ERROR[script_name] = str(e)
            print(f"[SCRIPT] 執行 {script_name} 失敗: {e}")
            return False


def should_attempt_gap(category, gap_first, gap_last):
    """6.3 同一段缺口節流檢查（含最近應有盤後資料日：10 分鐘；舊範圍：無限）"""
    latest = get_latest_after_hours_date()
    includes_latest = gap_first <= latest <= gap_last
    min_interval = 600 if includes_latest else float("inf")
    key = (category, gap_first, gap_last)
    with GLOBAL_SYNC_LOCK:
        now = time.time()
        last = GAP_ATTEMPTS.get(key)
        if last is not None and (now - last) < min_interval:
            return False
        GAP_ATTEMPTS[key] = now
        return True


def table_exists(conn, table_name):
    cur = conn.cursor()
    cur.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,),
    )
    return cur.fetchone() is not None


def get_existing_dates_in_range(table_name, start_str, end_str, extra_where=""):
    conn = get_db_connection()
    try:
        if not table_exists(conn, table_name):
            return set()
        cur = conn.cursor()
        sql = f"SELECT date FROM {table_name} WHERE date >= ? AND date <= ?"
        if extra_where:
            sql += f" AND {extra_where}"
        cur.execute(sql, (start_str, end_str))
        return {r["date"] for r in cur.fetchall()}
    finally:
        conn.close()


def get_latest_table_date(table_name):
    conn = get_db_connection()
    try:
        if not table_exists(conn, table_name):
            return None
        cur = conn.cursor()
        cur.execute(f"SELECT MAX(date) AS max_d FROM {table_name}")
        row = cur.fetchone()
        return row["max_d"] if row else None
    finally:
        conn.close()


def fill_script_range_gaps(table_name, script_name, start_str, end_str, env_overrides=None):
    existing = get_existing_dates_in_range(table_name, start_str, end_str)
    missing = find_missing_weekdays(start_str, end_str, existing)
    if not missing:
        return
    gap_first, gap_last = missing[0], missing[-1]
    latest = get_latest_after_hours_date()
    includes_latest = gap_first <= latest <= gap_last
    min_interval = 600 if includes_latest else float("inf")
    run_update_script(script_name, (gap_first, gap_last), min_interval=min_interval, env_overrides=env_overrides)


def save_futures_records(items):
    """5.5 POST /api/futures_data 共用寫入與整表重算 change"""
    now_iso = datetime.now().isoformat()
    valid_rows = []
    for item in items:
        d_str = item.get("date")
        val = item.get("value")
        if not d_str or val is None:
            continue
        try:
            d_obj = parse_ymd(d_str)
        except ValueError:
            continue
        if d_obj.weekday() >= 5:
            continue
        try:
            f_val = float(val)
        except (TypeError, ValueError):
            continue
        valid_rows.append((d_str, f_val, now_iso))

    conn = get_db_connection()
    try:
        cur = conn.cursor()
        for d_str, f_val, ts in valid_rows:
            cur.execute(
                """
                INSERT INTO futures_data (date, value, timestamp)
                VALUES (?, ?, ?)
                ON CONFLICT(date) DO UPDATE SET
                    value = excluded.value,
                    timestamp = excluded.timestamp
                """,
                (d_str, f_val, ts),
            )

        # 整張表依日期重算 change（相隔 <= 10 個日曆天）
        cur.execute("SELECT date, value FROM futures_data ORDER BY date ASC")
        all_rows = cur.fetchall()
        updates = []
        prev_date = None
        prev_val = None
        for r in all_rows:
            cur_date = parse_ymd(r["date"])
            cur_val = r["value"]
            if prev_date is None:
                chg = None
            else:
                if (cur_date - prev_date).days <= 10:
                    chg = cur_val - prev_val
                else:
                    chg = None
            updates.append((chg, r["date"]))
            prev_date = cur_date
            prev_val = cur_val

        cur.executemany("UPDATE futures_data SET change = ? WHERE date = ?", updates)
        conn.commit()
    finally:
        conn.close()


def gap_fill_futures_from_finmind(start_str, end_str):
    existing = get_existing_dates_in_range("futures_data", start_str, end_str)
    missing = find_missing_weekdays(start_str, end_str, existing)
    if not missing:
        return
    gap_first, gap_last = missing[0], missing[-1]
    if not should_attempt_gap("futures", gap_first, gap_last):
        return

    query = {
        "dataset": "TaiwanFuturesInstitutionalInvestors",
        "data_id": "TX",
        "start_date": gap_first,
        "end_date": gap_last,
    }
    env_token = os.environ.get("FINMIND_TOKEN", "").strip()
    if env_token:
        query["token"] = env_token
    params = urllib.parse.urlencode(query)
    url = f"https://api.finmindtrade.com/api/v4/data?{params}"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        with urllib.request.urlopen(req, timeout=30, context=create_unverified_ssl()) as resp:
            payload = json.loads(resp.read().decode("utf-8", errors="replace"))
        if payload.get("status") != 200:
            return
        rows = payload.get("data") or []
    except Exception as e:
        print(f"[FUTURES] FinMind 備援補缺失敗: {e}")
        return

    by_date = {}
    for r in rows:
        inv = str(r.get("institutional_investors") or "")
        if "外資" not in inv:
            continue
        d_str = r.get("date")
        if not d_str or d_str in existing:
            continue
        long_oi = float(r.get("long_open_interest_balance_volume") or 0)
        short_oi = float(r.get("short_open_interest_balance_volume") or 0)
        by_date[d_str] = by_date.get(d_str, 0.0) + (long_oi - short_oi)

    if by_date:
        to_save = [{"date": d, "value": v} for d, v in sorted(by_date.items())]
        save_futures_records(to_save)


def fetch_fmtqik_month(ym_str, force_refresh=False):
    """5.3 FMTQIK 月報抓取與記憶體快取"""
    now = time.time()
    current_ym = datetime.now().strftime("%Y-%m")

    if not force_refresh:
        with FMTQIK_LOCK:
            cached = FMTQIK_CACHE.get(ym_str)
            if cached:
                if ym_str < current_ym:
                    return cached["data"]
                if ym_str == current_ym and (now - cached["fetched_at"]) < 600:
                    return cached["data"]

    yyyymm01 = ym_str.replace("-", "") + "01"
    url = f"https://www.twse.com.tw/rwd/zh/afterTrading/FMTQIK?response=json&date={yyyymm01}"
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": "https://www.twse.com.tw/",
        },
    )
    parsed = {}
    try:
        with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
            raw = resp.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            payload = json.loads(raw.decode("utf-8", errors="replace"))
        if payload.get("stat") == "OK" and isinstance(payload.get("data"), list):
            for row in payload["data"]:
                if len(row) < 5:
                    continue
                m = re.match(r"^\s*(\d+)/(\d+)/(\d+)\s*$", str(row[0]))
                if not m:
                    continue
                ad_year = int(m.group(1)) + 1911
                month = int(m.group(2))
                day = int(m.group(3))
                d_str = f"{ad_year:04d}-{month:02d}-{day:02d}"
                try:
                    vol_val = float(str(row[2]).replace(",", "").strip())
                    close_val = float(str(row[4]).replace(",", "").strip())
                except ValueError:
                    continue
                parsed[d_str] = {"value": vol_val, "close_price": close_val}
    except Exception as e:
        print(f"[FMTQIK] 抓取 {ym_str} 失敗: {e}")
        return {}

    if parsed:
        with FMTQIK_LOCK:
            FMTQIK_CACHE[ym_str] = {"data": parsed, "fetched_at": time.time()}
    return parsed


def gap_fill_margin(start_str, end_str):
    """5.4 證交所全市場信用交易統計補缺"""
    eff_start = max(start_str, MARGIN_START_DATE)
    if eff_start > end_str:
        return

    existing = get_existing_dates_in_range("margin_stats", eff_start, end_str)
    missing = find_missing_weekdays(eff_start, end_str, existing)
    if not missing:
        return

    gap_first, gap_last = missing[0], missing[-1]
    if not should_attempt_gap("margin", gap_first, gap_last):
        return

    collected = {}
    query_d = parse_ymd(gap_last)

    for _ in range(10):
        q_str = query_d.strftime("%Y%m%d")
        url = (
            f"https://www.twse.com.tw/rwd/zh/marginTrading/BFIJ3U_TREND"
            f"?response=json&date={q_str}&days=60"
        )
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
                "Referer": "https://www.twse.com.tw/",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
                raw = resp.read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                payload = json.loads(raw.decode("utf-8", errors="replace"))
        except Exception as e:
            print(f"[MARGIN] BFIJ3U_TREND 請求失敗 ({q_str}): {e}")
            break

        if payload.get("stat") != "OK":
            break
        data = payload.get("data")
        if not isinstance(data, list) or not data:
            break

        first_raw_date = None
        for idx, item in enumerate(data):
            d_raw = str(item.get("date") or "").strip()
            if len(d_raw) != 8 or not d_raw.isdigit():
                continue
            d_fmt = f"{d_raw[:4]}-{d_raw[4:6]}-{d_raw[6:8]}"
            if idx == 0:
                first_raw_date = d_fmt
            if gap_first <= d_fmt <= gap_last and d_fmt not in existing:
                try:
                    keep_rate = float(str(item.get("keepRate")).replace(",", ""))
                    call_acc = int(float(str(item.get("belowAccNum")).replace(",", "")))
                    exe_acc = int(float(str(item.get("exeAccNum")).replace(",", "")))
                    collected[d_fmt] = (keep_rate, call_acc, exe_acc)
                except (TypeError, ValueError):
                    continue

        if not first_raw_date or first_raw_date <= gap_first or first_raw_date <= MARGIN_START_DATE:
            break
        query_d = parse_ymd(first_raw_date) - timedelta(days=1)

    if collected:
        now_iso = datetime.now().isoformat()
        conn = get_db_connection()
        try:
            cur = conn.cursor()
            cur.executemany(
                """
                INSERT OR REPLACE INTO margin_stats
                    (date, keep_rate, call_acc, exe_acc, timestamp)
                VALUES (?, ?, ?, ?, ?)
                """,
                [(d, v[0], v[1], v[2], now_iso) for d, v in sorted(collected.items())],
            )
            conn.commit()
        finally:
            conn.close()


def fetch_tpex_otc_list():
    """取得櫃買中心當月上櫃股票清單 (預設憑證驗證)"""
    now = datetime.now()
    roc_year = now.year - 1911
    url = (
        f"https://www.tpex.org.tw/web/stock/aftertrading/otc_quotes_no1430/"
        f"stk_wn1430_result.php?l=zh-tw&se=EW&d={roc_year}/{now.month:02d}&s=0,asc,0"
    )
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": "https://www.tpex.org.tw/",
        },
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        payload = json.loads(raw.decode("utf-8", errors="replace"))
    if isinstance(payload.get("aaData"), list):
        return payload["aaData"]
    tables = payload.get("tables")
    if isinstance(tables, list) and tables and isinstance(tables[0].get("data"), list):
        return tables[0]["data"]
    return []


def fetch_twse_all_list():
    """取得證交所全上市股票清單（同時支援 JSON 與 CSV，關閉憑證驗證）"""
    url = "https://www.twse.com.tw/exchangeReport/STOCK_DAY_ALL?response=json"
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": "https://www.twse.com.tw/",
        },
    )
    with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
        raw = resp.read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
    text = raw.decode("utf-8-sig", errors="replace")
    try:
        payload = json.loads(text)
        if isinstance(payload, dict) and isinstance(payload.get("data"), list):
            rows = []
            for r in payload["data"]:
                if len(r) >= 2:
                    c = str(r[0]).strip()
                    n = str(r[1]).strip()
                    if c:
                        rows.append((c, n))
            return rows
    except json.JSONDecodeError:
        pass

    rows = []
    reader = csv.reader(io.StringIO(text))
    header_skipped = False
    for r in reader:
        if not header_skipped:
            header_skipped = True
            continue
        if len(r) >= 3:
            c = str(r[1]).strip()
            n = str(r[2]).strip()
            if c:
                rows.append((c, n))
    return rows


def parse_amount(val):
    if val is None:
        return 0.0
    s = str(val).replace(",", "").strip()
    if not s or s == "-":
        return 0.0
    return float(s)


class ProxyHTTPRequestHandler(http.server.SimpleHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        # 2.3 關閉預設的每筆請求存取日誌
        pass

    def end_headers(self):
        # 2.3 所有回應統一在此加一次 Access-Control-Allow-Origin
        self.send_header("Access-Control-Allow-Origin", "*")
        path_only = urllib.parse.urlsplit(self.path).path
        if not path_only.startswith("/api/"):
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def send_error(self, code, message=None, explain=None):
        safe_msg = sanitize_ascii(message) if message is not None else None
        super().send_error(code, safe_msg, explain)

    def send_json(self, obj, status=200, extra_headers=None):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def send_bytes(self, body, content_type, status=200, extra_headers=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-FinMind-Token")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        # 3.1 嚴格依照路由順序比對
        if path == "/api/watchlist":
            self.handle_get_watchlist()
        elif path == "/api/indicators":
            self.handle_get_indicators(qs)
        elif path == "/api/institutional":
            self.handle_get_institutional(qs)
        elif path == "/api/retail_ratio":
            self.handle_get_retail_ratio(qs)
        elif path == "/api/mtx_total_oi":
            self.handle_get_mtx_total_oi(qs)
        elif path == "/api/futures_data":
            self.handle_get_futures_data(qs)
        elif path.startswith("/api/searchstock/"):
            self.handle_search_stock(path[len("/api/searchstock/"):])
        elif path.startswith("/api/stockname/"):
            self.handle_stock_name(path[len("/api/stockname/"):])
        elif path.startswith("/api/dividend/"):
            self.handle_dividend(path[len("/api/dividend/"):], qs)
        elif path.startswith("/api/taifex/"):
            self.handle_taifex_proxy(path[len("/api/taifex/"):], qs)
        elif path == "/api/margin":
            self.handle_get_margin(qs)
        elif path.startswith("/api/finmind/"):
            self.handle_finmind_proxy(self.path[len("/api/finmind/"):])
        elif path == "/api/market_volume":
            self.handle_get_market_volume(qs)
        elif path.startswith("/api/yahoo/twse/"):
            self.handle_twse_proxy(self.path[len("/api/yahoo/twse/"):])
        elif path.startswith("/api/yahoo/tpex/"):
            self.handle_tpex_proxy(self.path[len("/api/yahoo/tpex/"):])
        elif path == "/healthz":
            self.send_json({"status": "ok"})
        elif path.startswith("/api/yahoo/"):
            self.handle_yahoo_proxy(self.path[len("/api/yahoo/"):])
        else:
            is_cloud = bool(os.environ.get("PORT") or os.environ.get("RENDER"))
            if is_cloud and path not in ("/", "/index.html"):
                self.send_error(404, "Not Found")
                return
            super().do_GET()

    def do_POST(self):
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if path not in ("/api/watchlist", "/api/futures_data", "/api/indicators"):
            self.send_error(404, "Not Found")
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b""
            data = json.loads(raw.decode("utf-8"))
        except Exception as e:
            self.send_error(500, str(e))
            return

        if path == "/api/watchlist":
            self.handle_post_watchlist(data)
        elif path == "/api/futures_data":
            self.handle_post_futures_data(data)
        elif path == "/api/indicators":
            self.handle_post_indicators(data)

    # ---------- 5.1 Watchlist ----------
    def handle_get_watchlist(self):
        try:
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute("SELECT code, name FROM watchlist ORDER BY created_at ASC, rowid ASC")
                rows = [{"code": r["code"], "name": r["name"]} for r in cur.fetchall()]
            finally:
                conn.close()
            self.send_json(rows)
        except Exception as e:
            self.send_error(500, str(e))

    def handle_post_watchlist(self, data):
        try:
            if not isinstance(data, list):
                raise ValueError("Expected JSON array")
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute("BEGIN")
                cur.execute("DELETE FROM watchlist")
                for item in data:
                    if not isinstance(item, dict):
                        raise ValueError("Invalid item")
                    if "name" not in item or item["name"] is None:
                        raise ValueError("Missing name")
                    if "code" not in item or item["code"] is None:
                        raise ValueError("Missing code")
                    cur.execute(
                        "INSERT INTO watchlist (code, name) VALUES (?, ?)",
                        (str(item["code"]), str(item["name"])),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
            self.send_json({"success": True, "message": f"已儲存 {len(data)} 筆追蹤清單"})
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.2 Indicators ----------
    def handle_get_indicators(self, qs):
        try:
            start_date = qs.get("start_date", [None])[0]
            end_date = qs.get("end_date", [None])[0]
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                if start_date and end_date:
                    cur.execute(
                        "SELECT * FROM indicators WHERE date >= ? AND date <= ? ORDER BY date DESC",
                        (start_date, end_date),
                    )
                else:
                    cur.execute("SELECT * FROM indicators ORDER BY date DESC")
                rows = cur.fetchall()
            finally:
                conn.close()

            result = []
            for r in rows:
                result.append({
                    "date": r["date"],
                    "foreign": {
                        "buy": r["foreign_buy"],
                        "sell": r["foreign_sell"],
                        "net": r["foreign_net"],
                    },
                    "trust": {
                        "buy": r["trust_buy"],
                        "sell": r["trust_sell"],
                        "net": r["trust_net"],
                    },
                    "dealer": {
                        "buy": r["dealer_buy"],
                        "sell": r["dealer_sell"],
                        "net": r["dealer_net"],
                    },
                    "volume": r["volume"],
                    "close_price": r["close_price"],
                    "futures": r["futures"],
                    "retail": r["retail"],
                    "timestamp": r["timestamp"],
                })
            self.send_json(result)
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.2b Institutional Investors (TWSE BFI82U) ----------
    def _fetch_twse_bfi82u_day(self, ymd_str):
        """抓取單日證交所三大法人買賣金額統計 (BFI82U)，回傳億元數值 dict 或 None"""
        compact_date = ymd_str.replace("-", "")
        url = f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?type=day&dayDate={compact_date}&response=json"
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Referer": "https://www.twse.com.tw/zh/trading/foreign/bfi82u.html",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=10, context=create_unverified_ssl()) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
            payload = json.loads(raw)
        except Exception:
            return None

        if payload.get("stat") != "OK" or not isinstance(payload.get("data"), list):
            return None

        def _num(s):
            return float(str(s).replace(",", "").strip()) / 1e8

        rec = {
            "date": ymd_str,
            "foreign_buy": 0.0, "foreign_sell": 0.0, "foreign_net": 0.0,
            "trust_buy": 0.0, "trust_sell": 0.0, "trust_net": 0.0,
            "dealer_buy": 0.0, "dealer_sell": 0.0, "dealer_net": 0.0,
        }
        matched = False
        for row in payload["data"]:
            if not isinstance(row, list) or len(row) < 4:
                continue
            name = str(row[0]).strip()
            try:
                buy_v, sell_v, net_v = _num(row[1]), _num(row[2]), _num(row[3])
            except (TypeError, ValueError):
                continue
            if "外資及陸資" in name or "外資自營商" in name:
                rec["foreign_buy"] += buy_v
                rec["foreign_sell"] += sell_v
                rec["foreign_net"] += net_v
                matched = True
            elif "投信" in name:
                rec["trust_buy"] += buy_v
                rec["trust_sell"] += sell_v
                rec["trust_net"] += net_v
                matched = True
            elif "自營商" in name:
                rec["dealer_buy"] += buy_v
                rec["dealer_sell"] += sell_v
                rec["dealer_net"] += net_v
                matched = True
        return rec if matched else None

    def handle_get_institutional(self, qs):
        try:
            start_date = qs.get("start_date", [None])[0]
            end_date = qs.get("end_date", [None])[0]
            refresh = qs.get("refresh", [""])[0].lower() == "true"
            if not start_date or not end_date:
                today = datetime.now().date()
                end_date = today.strftime("%Y-%m-%d")
                start_date = (today - timedelta(days=45)).strftime("%Y-%m-%d")

            existing = set()
            if not refresh:
                existing = get_existing_dates_in_range(
                    "indicators", start_date, end_date, extra_where="foreign_net IS NOT NULL"
                )
            missing = find_missing_weekdays(start_date, end_date, existing)
            if missing and (refresh or should_attempt_gap("institutional", missing[0], missing[-1])):
                fetched = []
                with ThreadPoolExecutor(max_workers=4) as pool:
                    futures = {pool.submit(self._fetch_twse_bfi82u_day, d): d for d in missing}
                    for fut in as_completed(futures):
                        res = fut.result()
                        if res:
                            fetched.append(res)
                if fetched:
                    now_iso = datetime.now().isoformat()
                    conn = get_db_connection()
                    try:
                        cur = conn.cursor()
                        cur.executemany(
                            """
                            INSERT INTO indicators (
                                date, foreign_buy, foreign_sell, foreign_net,
                                trust_buy, trust_sell, trust_net,
                                dealer_buy, dealer_sell, dealer_net, timestamp
                            )
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(date) DO UPDATE SET
                                foreign_buy = excluded.foreign_buy,
                                foreign_sell = excluded.foreign_sell,
                                foreign_net = excluded.foreign_net,
                                trust_buy = excluded.trust_buy,
                                trust_sell = excluded.trust_sell,
                                trust_net = excluded.trust_net,
                                dealer_buy = excluded.dealer_buy,
                                dealer_sell = excluded.dealer_sell,
                                dealer_net = excluded.dealer_net,
                                timestamp = excluded.timestamp
                            """,
                            [
                                (
                                    r["date"],
                                    r["foreign_buy"], r["foreign_sell"], r["foreign_net"],
                                    r["trust_buy"], r["trust_sell"], r["trust_net"],
                                    r["dealer_buy"], r["dealer_sell"], r["dealer_net"],
                                    now_iso,
                                )
                                for r in fetched
                            ],
                        )
                        conn.commit()
                    finally:
                        conn.close()

            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    SELECT date, foreign_buy, foreign_sell, foreign_net,
                           trust_buy, trust_sell, trust_net,
                           dealer_buy, dealer_sell, dealer_net
                    FROM indicators
                    WHERE date >= ? AND date <= ? AND foreign_net IS NOT NULL
                    ORDER BY date ASC
                    """,
                    (start_date, end_date),
                )
                rows = cur.fetchall()
            finally:
                conn.close()

            data = [
                {
                    "date": r["date"],
                    "foreign": {"buy": r["foreign_buy"], "sell": r["foreign_sell"], "net": r["foreign_net"]},
                    "trust": {"buy": r["trust_buy"], "sell": r["trust_sell"], "net": r["trust_net"]},
                    "dealer": {"buy": r["dealer_buy"], "sell": r["dealer_sell"], "net": r["dealer_net"]},
                }
                for r in rows
            ]
            self.send_json({"source": "twse", "data": data})
        except Exception as e:
            self.send_error(500, str(e))

    def handle_post_indicators(self, data):
        try:
            if not isinstance(data, list):
                raise ValueError("Expected JSON array")
            now_iso = datetime.now().isoformat()
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                for item in data:
                    if not isinstance(item, dict) or not item.get("date"):
                        continue
                    d_str = str(item["date"])
                    cur.execute("SELECT * FROM indicators WHERE date = ?", (d_str,))
                    existing = cur.fetchone()

                    def pick_top(field):
                        if field in item and item[field] is not None:
                            return item[field]
                        if existing is not None and existing[field] is not None:
                            return existing[field]
                        return 0

                    def pick_inst(group, sub):
                        col = f"{group}_{sub}"
                        grp = item.get(group)
                        if isinstance(grp, dict) and sub in grp and grp[sub] is not None:
                            return grp[sub]
                        if existing is not None and existing[col] is not None:
                            return existing[col]
                        return 0

                    cur.execute(
                        """
                        INSERT OR REPLACE INTO indicators (
                            date,
                            foreign_buy, foreign_sell, foreign_net,
                            trust_buy, trust_sell, trust_net,
                            dealer_buy, dealer_sell, dealer_net,
                            volume, close_price, futures, retail, timestamp
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            d_str,
                            pick_inst("foreign", "buy"),
                            pick_inst("foreign", "sell"),
                            pick_inst("foreign", "net"),
                            pick_inst("trust", "buy"),
                            pick_inst("trust", "sell"),
                            pick_inst("trust", "net"),
                            pick_inst("dealer", "buy"),
                            pick_inst("dealer", "sell"),
                            pick_inst("dealer", "net"),
                            pick_top("volume"),
                            pick_top("close_price"),
                            pick_top("futures"),
                            pick_top("retail"),
                            now_iso,
                        ),
                    )
                conn.commit()
            finally:
                conn.close()
            self.send_json({"success": True, "message": f"已儲存 {len(data)} 筆先行指標"})
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.3 Market Volume ----------
    def handle_get_market_volume(self, qs):
        start_date = qs.get("start_date", [None])[0]
        end_date = qs.get("end_date", [None])[0]
        if not start_date or not end_date:
            self.send_error(400, "Missing start_date or end_date")
            return
        refresh = qs.get("refresh", [""])[0].lower() == "true"

        try:
            by_date = {}
            if not refresh:
                conn = get_db_connection()
                try:
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT date, volume, close_price FROM indicators
                        WHERE date >= ? AND date <= ? AND volume > 0
                        ORDER BY date ASC
                        """,
                        (start_date, end_date),
                    )
                    for r in cur.fetchall():
                        by_date[r["date"]] = {
                            "date": r["date"],
                            "value": r["volume"],
                            "close_price": r["close_price"],
                        }
                finally:
                    conn.close()

            missing = find_missing_weekdays(start_date, end_date, set(by_date.keys()))
            if missing:
                months = sorted({d[:7] for d in missing})
                for ym in months:
                    month_data = fetch_fmtqik_month(ym, force_refresh=refresh)
                    for d_str, info in month_data.items():
                        if start_date <= d_str <= end_date and d_str not in by_date:
                            by_date[d_str] = {
                                "date": d_str,
                                "value": info["value"],
                                "close_price": info["close_price"],
                            }

            result = [by_date[d] for d in sorted(by_date.keys())]
            self.send_json({"success": True, "data": result, "count": len(result)})
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.4 Margin Stats ----------
    def handle_get_margin(self, qs):
        start_date = qs.get("start_date", [None])[0]
        end_date = qs.get("end_date", [None])[0]
        if not start_date or not end_date:
            self.send_error(400, "Missing start_date or end_date")
            return
        try:
            gap_fill_margin(start_date, end_date)
            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    SELECT date, keep_rate, call_acc, exe_acc FROM margin_stats
                    WHERE date >= ? AND date <= ?
                    ORDER BY date ASC
                    """,
                    (start_date, end_date),
                )
                rows = [
                    {
                        "date": r["date"],
                        "keep_rate": r["keep_rate"],
                        "call_acc": r["call_acc"],
                        "exe_acc": r["exe_acc"],
                    }
                    for r in cur.fetchall()
                ]
            finally:
                conn.close()
            self.send_json({"data": rows})
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.5 Futures Data ----------
    def handle_get_futures_data(self, qs):
        try:
            limit_param = qs.get("limit", [None])[0]
            start_date = qs.get("start_date", [None])[0]
            end_date = qs.get("end_date", [None])[0]

            conn = get_db_connection()
            try:
                cur = conn.cursor()
                if limit_param is not None:
                    n = int(limit_param)
                    cur.execute(
                        "SELECT date, value, change, timestamp FROM futures_data ORDER BY date DESC LIMIT ?",
                        (n,),
                    )
                    rows = cur.fetchall()
                elif start_date and end_date:
                    conn.close()
                    gap_fill_futures_from_finmind(start_date, end_date)
                    conn = get_db_connection()
                    cur = conn.cursor()
                    cur.execute(
                        """
                        SELECT date, value, change, timestamp FROM futures_data
                        WHERE date >= ? AND date <= ?
                        ORDER BY date ASC
                        """,
                        (start_date, end_date),
                    )
                    rows = cur.fetchall()
                else:
                    cur.execute(
                        "SELECT date, value, change, timestamp FROM futures_data ORDER BY date ASC"
                    )
                    rows = cur.fetchall()
            finally:
                conn.close()

            data = [
                {
                    "date": r["date"],
                    "value": r["value"],
                    "change": r["change"],
                    "timestamp": r["timestamp"],
                }
                for r in rows
            ]
            self.send_json({"source": "database", "data": data})
        except Exception as e:
            self.send_error(500, str(e))

    def handle_post_futures_data(self, data):
        try:
            if not isinstance(data, list):
                raise ValueError("Expected JSON array")
            save_futures_records(data)
            self.send_json({"success": True, "message": f"已儲存 {len(data)} 筆期貨數據"})
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.6 Retail Ratio (法人小台未平倉) ----------
    def _get_finmind_env(self, qs):
        token = (self.headers.get("X-FinMind-Token") or qs.get("token", [""])[0] or "").strip()
        if not token:
            token = os.environ.get("FINMIND_TOKEN", "").strip()
        return {"FINMIND_TOKEN": token} if token else None

    def _read_retail_balance(self, start_date, end_date):
        conn = get_db_connection()
        try:
            cur = conn.cursor()
            cur.execute(
                """
                SELECT date, close_price, retail_balance, timestamp
                FROM retail_balance
                WHERE date >= ? AND date <= ?
                ORDER BY date DESC
                """,
                (start_date, end_date),
            )
            return [
                {
                    "date": r["date"],
                    "close_price": r["close_price"],
                    "retail_balance": r["retail_balance"],
                    "timestamp": r["timestamp"],
                }
                for r in cur.fetchall()
            ]
        finally:
            conn.close()

    def _fetch_retail_internal(self, sub_start, sub_end, env_overrides=None):
        rows = self._read_retail_balance(sub_start, sub_end)
        if len(rows) >= 20:
            return rows
        run_update_script("setup_retail_balance.py", (), min_interval=60, env_overrides=env_overrides)
        return self._read_retail_balance(sub_start, sub_end)

    def handle_get_retail_ratio(self, qs):
        try:
            start_date = qs.get("start_date", [None])[0]
            end_date = qs.get("end_date", [None])[0]
            refresh = qs.get("refresh", [""])[0].lower() == "true"
            env_overrides = self._get_finmind_env(qs)

            if not start_date:
                today = datetime.now().date()
                end_date = today.strftime("%Y-%m-%d")
                start_date = (today - timedelta(days=30)).strftime("%Y-%m-%d")

            latest_expected = get_latest_after_hours_date()
            latest_db = get_latest_table_date("retail_balance")
            if not refresh and (latest_db is None or latest_db < latest_expected):
                run_update_script("setup_retail_balance.py", (), min_interval=600, env_overrides=env_overrides)

            fill_script_range_gaps("retail_balance", "setup_retail_balance.py", start_date, end_date, env_overrides=env_overrides)

            rows = self._read_retail_balance(start_date, end_date)
            if len(rows) >= 20 and not refresh:
                self.send_json({"source": "cache", "data": rows})
                return

            if refresh:
                end_d = parse_ymd(end_date)
                sub_start_d = end_d - timedelta(days=2)
                sub_start = sub_start_d.strftime("%Y-%m-%d")
                existing_recent = get_existing_dates_in_range("retail_balance", sub_start, end_date)
                has_missing_recent = False
                cur_d = end_d
                while cur_d >= sub_start_d:
                    if cur_d.weekday() < 5 and cur_d.strftime("%Y-%m-%d") not in existing_recent:
                        has_missing_recent = True
                        break
                    cur_d -= timedelta(days=1)
                if has_missing_recent:
                    self._fetch_retail_internal(sub_start, end_date, env_overrides=env_overrides)
                final_rows = self._read_retail_balance(start_date, end_date)
                payload = {"source": "refreshed", "data": final_rows}
                if not final_rows and "setup_retail_balance.py" in SCRIPT_LAST_ERROR:
                    payload["error"] = SCRIPT_LAST_ERROR["setup_retail_balance.py"]
                self.send_json(payload)
                return

            # 初次載入、資料不足 20 筆
            end_d = parse_ymd(end_date)
            sub_start = (end_d - timedelta(days=50)).strftime("%Y-%m-%d")
            fetched = self._fetch_retail_internal(sub_start, end_date, env_overrides=env_overrides)
            if fetched:
                orig_rows = self._read_retail_balance(start_date, end_date)
                out = orig_rows if len(orig_rows) >= 20 else fetched
                self.send_json({"source": "taifex", "data": out})
            else:
                self.send_json({
                    "source": "cache_fallback",
                    "data": rows,
                    "message": "FinMind API 請求失敗，返回快取資料",
                    "error": SCRIPT_LAST_ERROR.get("setup_retail_balance.py"),
                })
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.7 MTX Total OI ----------
    def handle_get_mtx_total_oi(self, qs):
        try:
            start_date = qs.get("start_date", [None])[0]
            end_date = qs.get("end_date", [None])[0]
            refresh = qs.get("refresh", [""])[0].lower() == "true"
            env_overrides = self._get_finmind_env(qs)

            if not start_date:
                today = datetime.now().date()
                end_date = today.strftime("%Y-%m-%d")
                start_date = (today - timedelta(days=30)).strftime("%Y-%m-%d")

            if refresh:
                run_update_script("fetch_mtx_total_oi.py", (), min_interval=60, env_overrides=env_overrides)
            else:
                latest_expected = get_latest_after_hours_date()
                latest_db = get_latest_table_date("mtx_total_oi")
                if latest_db is None or latest_db < latest_expected:
                    run_update_script("fetch_mtx_total_oi.py", (), min_interval=600, env_overrides=env_overrides)

            fill_script_range_gaps("mtx_total_oi", "fetch_mtx_total_oi.py", start_date, end_date, env_overrides=env_overrides)

            conn = get_db_connection()
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    SELECT date, total_oi, close_price, timestamp
                    FROM mtx_total_oi
                    WHERE date >= ? AND date <= ?
                    ORDER BY date DESC
                    """,
                    (start_date, end_date),
                )
                rows = [
                    {
                        "date": r["date"],
                        "total_oi": r["total_oi"],
                        "close_price": r["close_price"],
                        "timestamp": r["timestamp"],
                    }
                    for r in cur.fetchall()
                ]
            finally:
                conn.close()

            payload = {
                "source": "refreshed" if refresh else "database",
                "data": rows,
            }
            if not rows and "fetch_mtx_total_oi.py" in SCRIPT_LAST_ERROR:
                payload["error"] = SCRIPT_LAST_ERROR["fetch_mtx_total_oi.py"]
            self.send_json(payload)
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.8 Search Stock ----------
    def handle_search_stock(self, raw_kw):
        try:
            keyword = urllib.parse.unquote(raw_kw)
            kw_lower = keyword.lower()
            results = []

            # 1. 內建 51 筆別名表（不去重）
            for alias, code in STOCK_SEARCH_ALIASES:
                if keyword in alias or kw_lower in code.lower():
                    market = "上市" if code.startswith(("1", "2")) else "上櫃"
                    results.append({"code": code, "name": alias, "market": market})

            # 2. 沒有結果時查櫃買上櫃行情
            if not results:
                try:
                    otc_rows = fetch_tpex_otc_list()
                    for r in otc_rows:
                        if len(r) < 2:
                            continue
                        code = str(r[0]).strip()
                        name = str(r[1]).strip()
                        if kw_lower in code.lower() or keyword in name:
                            results.append({"code": code, "name": name, "market": "上櫃"})
                except Exception as e:
                    print(f"[SEARCH] TPEx 查詢失敗: {e}")

            # 3. 結果少於 5 筆時查證交所 STOCK_DAY_ALL
            if len(results) < 5:
                existing_codes = {r["code"] for r in results}
                try:
                    twse_rows = fetch_twse_all_list()
                    for code, name in twse_rows:
                        if code in existing_codes:
                            continue
                        if kw_lower in code.lower() or keyword in name:
                            results.append({"code": code, "name": name, "market": "上市"})
                            existing_codes.add(code)
                except Exception as e:
                    print(f"[SEARCH] TWSE 查詢失敗: {e}")

            self.send_json(
                {"keyword": keyword, "results": results},
                extra_headers={"Cache-Control": "public, max-age=3600"},
            )
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.9 Stock Name ----------
    def handle_stock_name(self, raw_code):
        try:
            code = urllib.parse.unquote(raw_code.split("?")[0]).strip()
            name = None

            if code:
                # 1. 內建 69 筆表
                if code in STOCK_CODE_NAMES:
                    name = STOCK_CODE_NAMES[code]

                # 2. 證交所 STOCK_DAY
                if name is None:
                    try:
                        yyyymm01 = datetime.now().strftime("%Y%m01")
                        url = (
                            f"https://www.twse.com.tw/exchangeReport/STOCK_DAY"
                            f"?response=json&date={yyyymm01}&stockNo={urllib.parse.quote(code)}"
                        )
                        req = urllib.request.Request(
                            url,
                            headers={
                                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
                                "Referer": "https://www.twse.com.tw/",
                            },
                        )
                        with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
                            raw = resp.read()
                            if raw[:2] == b"\x1f\x8b":
                                raw = gzip.decompress(raw)
                            payload = json.loads(raw.decode("utf-8", errors="replace"))
                        if payload.get("stat") == "OK" and payload.get("title"):
                            title = str(payload["title"])
                            m = re.search(
                                r"\s+" + re.escape(code) + r"\s+(.+?)\s+各日成交資訊",
                                title,
                            )
                            if m:
                                extracted = m.group(1).strip()
                                if extracted:
                                    name = extracted
                    except Exception as e:
                        print(f"[NAME] TWSE STOCK_DAY 查詢失敗 ({code}): {e}")

                # 3. 櫃買上櫃行情
                if name is None:
                    try:
                        otc_rows = fetch_tpex_otc_list()
                        for r in otc_rows:
                            if len(r) >= 2 and str(r[0]).strip() == code:
                                name = str(r[1]).strip()
                                break
                    except Exception as e:
                        print(f"[NAME] TPEx 查詢失敗 ({code}): {e}")

            self.send_json(
                {"code": code, "name": name},
                extra_headers={"Cache-Control": "public, max-age=86400"},
            )
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.10 Dividend ----------
    def handle_dividend(self, raw_code, qs):
        code = urllib.parse.unquote(raw_code).strip()
        year_param = qs.get("year", [None])[0]
        if year_param is None or year_param == "":
            roc_year = datetime.now().year - 1911
        else:
            # 規格 5.10：year 不是數字時不處理，直接讓例外中斷
            roc_year = int(year_param)

        ad_year = roc_year + 1911
        dividends = []

        if code:
            # 1. TWSE TWT49U
            try:
                url = (
                    f"https://www.twse.com.tw/rwd/zh/exRight/TWT49U"
                    f"?response=json&startDate={ad_year}0101&endDate={ad_year}1231"
                )
                req = urllib.request.Request(
                    url,
                    headers={
                        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
                        "Referer": "https://www.twse.com.tw/",
                    },
                )
                with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
                    raw = resp.read()
                    if raw[:2] == b"\x1f\x8b":
                        raw = gzip.decompress(raw)
                    payload = json.loads(raw.decode("utf-8", errors="replace"))
                if payload.get("stat") == "OK" and isinstance(payload.get("data"), list):
                    for row in payload["data"]:
                        if len(row) < 7:
                            continue
                        if str(row[1]).strip() != code:
                            continue
                        if "息" not in str(row[6]):
                            continue
                        try:
                            amt = parse_amount(row[5])
                        except ValueError:
                            continue
                        if amt <= 0:
                            continue
                        nums = re.findall(r"\d+", str(row[0]))
                        if len(nums) < 3:
                            continue
                        y = int(nums[0]) + 1911
                        m = int(nums[1])
                        d = int(nums[2])
                        dividends.append({
                            "date": f"{y:04d}/{m:02d}/{d:02d}",
                            "amount": amt,
                            "exDate": f"{y:04d}-{m:02d}-{d:02d}",
                            "source": "TWSE",
                            "year": ad_year,
                        })
            except Exception as e:
                print(f"[DIVIDEND] TWSE 查詢失敗 ({code}, {roc_year}): {e}")

            # 2. TPEx exDailyQ_result（證交所查無時）
            if not dividends:
                try:
                    url = (
                        f"https://www.tpex.org.tw/web/stock/exright/dailyquo/exDailyQ_result.php"
                        f"?l=zh-tw&d={roc_year}/01/01&ed={roc_year}/12/31"
                    )
                    req = urllib.request.Request(
                        url,
                        headers={
                            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
                            "Referer": "https://www.tpex.org.tw/",
                        },
                    )
                    with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
                        raw = resp.read()
                        if raw[:2] == b"\x1f\x8b":
                            raw = gzip.decompress(raw)
                        payload = json.loads(raw.decode("utf-8", errors="replace"))
                    tables = payload.get("tables")
                    rows = []
                    if isinstance(tables, list) and tables and isinstance(tables[0].get("data"), list):
                        rows = tables[0]["data"]
                    elif isinstance(payload.get("aaData"), list):
                        rows = payload["aaData"]
                    for row in rows:
                        if len(row) < 7:
                            continue
                        if str(row[1]).strip() != code:
                            continue
                        try:
                            amt = parse_amount(row[6])
                        except ValueError:
                            continue
                        if amt <= 0:
                            continue
                        nums = re.findall(r"\d+", str(row[0]))
                        if len(nums) < 3:
                            continue
                        y = int(nums[0]) + 1911
                        m = int(nums[1])
                        d = int(nums[2])
                        dividends.append({
                            "date": f"{y:04d}/{m:02d}/{d:02d}",
                            "amount": amt,
                            "exDate": f"{y:04d}-{m:02d}-{d:02d}",
                            "source": "TPEx",
                            "year": ad_year,
                        })
                except Exception as e:
                    print(f"[DIVIDEND] TPEx 查詢失敗 ({code}, {roc_year}): {e}")

        self.send_json(
            {"stockCode": code, "year": roc_year, "dividends": dividends},
            extra_headers={"Cache-Control": "public, max-age=3600"},
        )

    # ---------- 5.11 TAIFEX Proxy ----------
    def handle_taifex_proxy(self, subpath, qs):
        target_url = f"https://www.taifex.com.tw/{subpath}"
        query_date = qs.get("queryDate", [None])[0]
        commodity_id = qs.get("commodityId", ["TXF"])[0] or "TXF"

        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": target_url,
            "Origin": "https://www.taifex.com.tw",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
            "Accept-Encoding": "gzip, deflate",
        }

        post_data = None
        if query_date:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            post_data = urllib.parse.urlencode({
                "queryDate": query_date,
                "commodityId": commodity_id,
            }).encode("utf-8")

        last_err = None
        for attempt in range(2):
            if attempt > 0:
                time.sleep(0.5)
            try:
                req = urllib.request.Request(target_url, data=post_data, headers=headers)
                with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
                    raw = resp.read()
                    if raw[:2] == b"\x1f\x8b":
                        raw = gzip.decompress(raw)
                self.send_bytes(raw, "text/html; charset=utf-8", status=200)
                return
            except urllib.error.HTTPError as e:
                last_err = e
            except urllib.error.URLError as e:
                last_err = e
            except Exception as e:
                last_err = e

        if isinstance(last_err, urllib.error.HTTPError):
            self.send_error(last_err.code, last_err.reason)
        elif isinstance(last_err, urllib.error.URLError):
            self.send_error(502, "Bad Gateway")
        else:
            self.send_error(500, str(last_err))

    # ---------- 5.12 TWSE Proxy ----------
    def handle_twse_proxy(self, subpath):
        if subpath.startswith("rwd/") or subpath.startswith("exchangeReport/"):
            base = "https://www.twse.com.tw"
        else:
            base = "https://mis.twse.com.tw"
        target_url = f"{base}/{subpath}"

        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": f"{base}/",
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
            "Accept-Encoding": "gzip, deflate",
            "X-Requested-With": "XMLHttpRequest",
            "sec-ch-ua": '"Not A(Brand";v="8", "Chromium";v="132", "Google Chrome";v="132"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
        }

        last_err = None
        for attempt in range(2):
            if attempt > 0:
                time.sleep(0.5)
            try:
                req = urllib.request.Request(target_url, headers=headers)
                with urllib.request.urlopen(req, timeout=15, context=create_unverified_ssl()) as resp:
                    raw = resp.read()
                    enc = (resp.headers.get("Content-Encoding") or "").lower()
                    if enc == "br" and brotli is not None:
                        raw = brotli.decompress(raw)
                    elif raw[:2] == b"\x1f\x8b":
                        raw = gzip.decompress(raw)
                self.send_bytes(raw, "application/json; charset=utf-8", status=200)
                return
            except urllib.error.HTTPError as e:
                self.send_error(e.code, e.reason)
                return
            except (ConnectionError, http.client.RemoteDisconnected, urllib.error.URLError) as e:
                last_err = e
                continue
            except Exception as e:
                self.send_error(500, str(e))
                return

        if isinstance(last_err, http.client.RemoteDisconnected):
            self.send_error(503, "TWSE server closed connection")
        elif isinstance(last_err, urllib.error.URLError):
            self.send_error(502, "Bad Gateway")
        else:
            self.send_error(500, str(last_err))

    # ---------- 5.13 TPEx Proxy ----------
    def handle_tpex_proxy(self, subpath):
        target_url = f"https://www.tpex.org.tw/{subpath}"
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": "https://www.tpex.org.tw/",
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
            "Accept-Encoding": "gzip, deflate",
            "X-Requested-With": "XMLHttpRequest",
            "sec-ch-ua": '"Not A(Brand";v="8", "Chromium";v="132", "Google Chrome";v="132"',
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": '"Windows"',
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
        }

        last_err = None
        for attempt in range(2):
            if attempt > 0:
                time.sleep(0.5)
            try:
                req = urllib.request.Request(target_url, headers=headers)
                with urllib.request.urlopen(req, timeout=15) as resp:
                    raw = resp.read()
                    if raw[:2] == b"\x1f\x8b":
                        raw = gzip.decompress(raw)
                try:
                    parsed_dbg = json.loads(raw.decode("utf-8", errors="replace"))
                    keys = list(parsed_dbg.keys()) if isinstance(parsed_dbg, dict) else type(parsed_dbg).__name__
                    print(f"[TPEX] 回應結構: {keys}")
                except Exception:
                    print(f"[TPEX] 回應長度: {len(raw)} bytes")
                self.send_bytes(raw, "application/json; charset=utf-8", status=200)
                return
            except urllib.error.HTTPError as e:
                self.send_error(e.code, e.reason)
                return
            except (ConnectionError, http.client.RemoteDisconnected, urllib.error.URLError) as e:
                last_err = e
                continue
            except Exception as e:
                self.send_error(500, str(e))
                return

        if isinstance(last_err, http.client.RemoteDisconnected):
            self.send_error(503, "TPEx server closed connection")
        elif isinstance(last_err, urllib.error.URLError):
            self.send_error(502, "Bad Gateway")
        else:
            self.send_error(500, str(last_err))

    # ---------- 5.14 Yahoo Finance Proxy ----------
    def handle_yahoo_proxy(self, subpath):
        target_url = f"https://query1.finance.yahoo.com/{subpath}"
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36",
            "Referer": "https://finance.yahoo.com/",
            "Origin": "https://finance.yahoo.com",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
            "Accept-Encoding": "gzip, deflate",
        }
        try:
            req = urllib.request.Request(target_url, headers=headers)
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                ctype = resp.headers.get("Content-Type", "application/json; charset=utf-8")
            self.send_bytes(raw, ctype, status=200)
        except urllib.error.HTTPError as e:
            self.send_error(e.code, e.reason)
        except urllib.error.URLError:
            self.send_error(502, "Bad Gateway")
        except Exception as e:
            self.send_error(500, str(e))

    # ---------- 5.15 FinMind Proxy ----------
    def handle_finmind_proxy(self, subpath):
        target_url = f"https://api.finmindtrade.com/{subpath}"
        env_token = os.environ.get("FINMIND_TOKEN", "").strip()
        if env_token:
            parsed = urllib.parse.urlsplit(target_url)
            q_pairs = urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
            if not any(k == "token" and v for k, v in q_pairs):
                q_pairs = [(k, v) for k, v in q_pairs if k != "token"] + [("token", env_token)]
                target_url = urllib.parse.urlunsplit((
                    parsed.scheme,
                    parsed.netloc,
                    parsed.path,
                    urllib.parse.urlencode(q_pairs),
                    parsed.fragment,
                ))
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json",
        }
        try:
            req = urllib.request.Request(target_url, headers=headers)
            with urllib.request.urlopen(req, timeout=30, context=create_unverified_ssl()) as resp:
                raw = resp.read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                ctype = resp.headers.get("Content-Type", "application/json; charset=utf-8")
            self.send_bytes(raw, ctype, status=200)
        except urllib.error.HTTPError as e:
            raw = e.read()
            ctype = e.headers.get("Content-Type", "application/json; charset=utf-8") if e.headers else "application/json; charset=utf-8"
            self.send_bytes(raw, ctype, status=e.code)
        except Exception:
            self.send_error(502, "Bad Gateway")


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def find_available_port():
    for port in CANDIDATE_PORTS:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.bind(("", port))
            return port
        except OSError:
            continue
        finally:
            sock.close()
    return None


def main():
    script_dir = os.path.dirname(os.path.abspath(__file__))
    os.chdir(script_dir)
    print(f"工作目錄: {os.getcwd()}", flush=True)

    init_database()

    env_port = os.environ.get("PORT")
    is_cloud = bool(env_port or os.environ.get("RENDER"))

    if not os.path.isfile("index.html"):
        print("[ERROR] 錯誤: 找不到 index.html 文件", flush=True)
        if not is_cloud:
            input("按 Enter 鍵退出...")
        return

    if env_port:
        try:
            port = int(env_port)
        except ValueError:
            print(f"[ERROR] 無效的 PORT 環境變數: {env_port}", flush=True)
            return
    else:
        port = find_available_port()
        if port is None:
            print("[ERROR] 錯誤: 所有端口都被佔用", flush=True)
            print(f"   嘗試的端口: {CANDIDATE_PORTS}", flush=True)
            print("請關閉其他佔用這些端口的程式", flush=True)
            input("按 Enter 鍵退出...")
            return

    try:
        server = ThreadedHTTPServer(("0.0.0.0", port), ProxyHTTPRequestHandler)
    except PermissionError as e:
        print(f"[ERROR] 權限錯誤: {e}", flush=True)
        if not is_cloud:
            input("按 Enter 鍵退出...")
        return
    except Exception as e:
        print(f"[ERROR] 啟動伺服器失敗: {e}", flush=True)
        if not is_cloud:
            input("按 Enter 鍵退出...")
        return

    line = "=" * 60
    print(line, flush=True)
    print("台股線圖分析系統 - 帶 API 代理的本地伺服器", flush=True)
    print(line, flush=True)
    print("[OK] 伺服器啟動成功！", flush=True)
    print(f"[OK] 運行於: http://localhost:{port}", flush=True)
    print(f"[OK] 主頁面: http://localhost:{port}/index.html", flush=True)
    print(f"[OK] API 代理: http://localhost:{port}/api/yahoo/...", flush=True)
    print("", flush=True)
    print("[NOTE] 按 Ctrl+C 停止伺服器", flush=True)
    print(line, flush=True)
    print("", flush=True)

    if not is_cloud and not os.environ.get("STOCK_NO_BROWSER"):
        print("正在開啟瀏覽器...", flush=True)
        try:
            webbrowser.open(f"http://localhost:{port}/index.html")
        except Exception as e:
            print(f"[WARN] 無法自動開啟瀏覽器: {e}", flush=True)
    print("伺服器運行中...", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[OK] 伺服器已停止", flush=True)
    except Exception as e:
        print(f"[ERROR] 伺服器異常: {e}", flush=True)
        if not is_cloud:
            input("按 Enter 鍵退出...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
