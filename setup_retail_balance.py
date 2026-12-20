#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
抓取三大法人小台指 (MTX) 未平倉淨額與收盤價並寫入 stock_helper.db 的 retail_balance 表。
可獨立執行或由 server_with_proxy.py 透過子行程呼叫。
用法:
    python setup_retail_balance.py [start_date end_date]
日期格式: YYYY-MM-DD；省略時預設為最近 60 天至今天。
"""

import csv
import io
import json
import os
import sqlite3
import ssl
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(SCRIPT_DIR, "stock_helper.db")
FINMIND_URL = "https://api.finmindtrade.com/api/v4/data"
TAIFEX_INST_URL = "https://www.taifex.com.tw/cht/3/futContractsDateDown"
TAIFEX_DAILY_URL = "https://www.taifex.com.tw/cht/3/futDataDown"


def create_unverified_ssl_context():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def fetch_finmind(dataset, data_id, start_date, end_date, timeout=15):
    query = {
        "dataset": dataset,
        "data_id": data_id,
        "start_date": start_date,
        "end_date": end_date,
    }
    token = os.environ.get("FINMIND_TOKEN", "").strip()
    if token:
        query["token"] = token
    params = urllib.parse.urlencode(query)
    url = f"{FINMIND_URL}?{params}"
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        },
    )
    ctx = create_unverified_ssl_context()
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
    payload = json.loads(raw)
    if payload.get("status") != 200:
        raise RuntimeError(
            f"FinMind {dataset} 回傳異常 status={payload.get('status')}, msg={payload.get('msg')}"
        )
    data = payload.get("data")
    if not isinstance(data, list):
        raise RuntimeError(f"FinMind {dataset} data 格式錯誤")
    return data


def _iter_date_chunks(start_date, end_date, max_days=28):
    s = datetime.strptime(start_date, "%Y-%m-%d").date()
    e = datetime.strptime(end_date, "%Y-%m-%d").date()
    cur = s
    while cur <= e:
        chunk_end = min(cur + timedelta(days=max_days), e)
        yield cur.strftime("%Y/%m/%d"), chunk_end.strftime("%Y/%m/%d")
        cur = chunk_end + timedelta(days=1)


def _norm_taifex_date(s):
    parts = [p.strip() for p in str(s or "").strip().split("/")]
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        return None
    return f"{int(parts[0]):04d}-{int(parts[1]):02d}-{int(parts[2]):02d}"


def _post_taifex_csv(url, form_data, timeout=20):
    encoded = urllib.parse.urlencode(form_data).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=encoded,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https://www.taifex.com.tw/",
        },
    )
    ctx = create_unverified_ssl_context()
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
        raw = resp.read().decode("big5", errors="replace")
    return list(csv.DictReader(io.StringIO(raw)))


def fetch_taifex_retail_records(start_date, end_date):
    by_date_inst = {}
    close_by_date = {}
    max_vol_by_date = {}

    for q_start, q_end in _iter_date_chunks(start_date, end_date):
        inst_rows = _post_taifex_csv(
            TAIFEX_INST_URL,
            {"queryStartDate": q_start, "queryEndDate": q_end, "commodityId": "MXF"},
        )
        for row in inst_rows:
            date_str = _norm_taifex_date(row.get("日期"))
            inv = str(row.get("身份別") or "").strip()
            if not date_str:
                continue
            if "外資" in inv:
                cat = "foreign"
            elif "投信" in inv:
                cat = "trust"
            elif "自營" in inv:
                cat = "dealer"
            else:
                continue
            net_s = str(row.get("多空未平倉口數淨額") or "").replace(",", "").strip()
            try:
                net_val = int(net_s)
            except ValueError:
                continue
            entry = by_date_inst.setdefault(date_str, {})
            entry[cat] = entry.get(cat, 0) + net_val

        daily_rows = _post_taifex_csv(
            TAIFEX_DAILY_URL,
            {
                "down_type": "1",
                "commodity_id": "MTX",
                "queryStartDate": q_start,
                "queryEndDate": q_end,
            },
        )
        for row in daily_rows:
            if str(row.get("交易時段") or "").strip() != "一般":
                continue
            date_str = _norm_taifex_date(row.get("交易日期"))
            if not date_str:
                continue
            close_s = str(row.get("收盤價") or "").strip()
            vol_s = str(row.get("成交量") or "").strip()
            try:
                close_f = float(close_s)
            except ValueError:
                continue
            vol = int(vol_s) if vol_s.isdigit() else 0
            if date_str not in max_vol_by_date or vol > max_vol_by_date[date_str]:
                max_vol_by_date[date_str] = vol
                close_by_date[date_str] = close_f

    now_iso = datetime.now().isoformat()
    records = []
    for date_str, cats in sorted(by_date_inst.items()):
        if not ("foreign" in cats and "trust" in cats and "dealer" in cats):
            continue
        inst_net = int(cats["foreign"] + cats["trust"] + cats["dealer"])
        records.append((date_str, close_by_date.get(date_str), inst_net, now_iso))
    return records


def init_table(conn):
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS retail_ratio")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS retail_balance (
            date TEXT PRIMARY KEY,
            close_price REAL,
            retail_balance INTEGER,
            timestamp TIMESTAMP
        )
        """
    )
    conn.commit()


def main():
    try:
        if len(sys.argv) >= 3:
            start_date = sys.argv[1]
            end_date = sys.argv[2]
        else:
            today = datetime.now().date()
            start_date = (today - timedelta(days=60)).strftime("%Y-%m-%d")
            end_date = today.strftime("%Y-%m-%d")

        # 每次執行都先刪除舊表 retail_ratio（若存在），再建立 retail_balance（若不存在）
        conn = sqlite3.connect(DB_PATH)
        try:
            init_table(conn)
        finally:
            conn.close()

        # 優先從期交所 (TAIFEX) 抓取，失敗或無資料時再退回 FinMind
        records = []
        source_label = "TAIFEX"
        try:
            records = fetch_taifex_retail_records(start_date, end_date)
        except Exception as taifex_err:
            print(f"[警告] TAIFEX 抓取失敗，改用 FinMind 備援: {taifex_err}")

        if not records:
            source_label = "FinMind"
            inst_rows = fetch_finmind(
                "TaiwanFuturesInstitutionalInvestors", "MTX", start_date, end_date
            )
            if not inst_rows:
                print(f"[失敗] 查無法人小台未平倉資料 ({start_date} ~ {end_date})")
                sys.exit(1)

            daily_rows = fetch_finmind(
                "TaiwanFuturesDaily", "MTX", start_date, end_date
            )
            if not daily_rows:
                print(f"[失敗] 查無小台每日行情資料 ({start_date} ~ {end_date})")
                sys.exit(1)

            # 依日期分組三大法人
            by_date_inst = {}
            for row in inst_rows:
                date_str = row.get("date")
                inv = str(row.get("institutional_investors") or "")
                if not date_str:
                    continue
                if "外資" in inv:
                    cat = "foreign"
                elif "投信" in inv:
                    cat = "trust"
                elif "自營" in inv:
                    cat = "dealer"
                else:
                    continue

                entry = by_date_inst.setdefault(date_str, {})
                cat_data = entry.setdefault(cat, {"long": 0, "short": 0})
                cat_data["long"] += int(row.get("long_open_interest_balance_volume") or 0)
                cat_data["short"] += int(row.get("short_open_interest_balance_volume") or 0)

            # 每日主力合約收盤價（只取 trading_session == "position"，成交量最大者）
            close_by_date = {}
            max_vol_by_date = {}
            for row in daily_rows:
                if row.get("trading_session") != "position":
                    continue
                date_str = row.get("date")
                close_val = row.get("close")
                if not date_str or close_val is None:
                    continue
                try:
                    close_f = float(close_val)
                except (TypeError, ValueError):
                    continue
                try:
                    vol = int(row.get("volume") or 0)
                except (TypeError, ValueError):
                    vol = 0
                if date_str not in max_vol_by_date or vol > max_vol_by_date[date_str]:
                    max_vol_by_date[date_str] = vol
                    close_by_date[date_str] = close_f

            now_iso = datetime.now().isoformat()
            for date_str, cats in sorted(by_date_inst.items()):
                if not ("foreign" in cats and "trust" in cats and "dealer" in cats):
                    continue
                if date_str not in close_by_date:
                    continue
                total_long = (
                    cats["foreign"]["long"]
                    + cats["trust"]["long"]
                    + cats["dealer"]["long"]
                )
                total_short = (
                    cats["foreign"]["short"]
                    + cats["trust"]["short"]
                    + cats["dealer"]["short"]
                )
                inst_net = int(total_long - total_short)
                records.append((date_str, close_by_date[date_str], inst_net, now_iso))

        if not records:
            print(f"[失敗] 無有效法人小台未平倉資料可寫入 ({start_date} ~ {end_date})")
            sys.exit(1)

        conn = sqlite3.connect(DB_PATH)
        try:
            cur = conn.cursor()
            cur.executemany(
                """
                INSERT OR REPLACE INTO retail_balance
                    (date, close_price, retail_balance, timestamp)
                VALUES (?, ?, ?, ?)
                """,
                records,
            )
            conn.commit()
        finally:
            conn.close()

        print(f"[成功] 已寫入 {len(records)} 筆法人小台未平倉資料 ({source_label}, {start_date} ~ {end_date})")
    except Exception as e:
        print(f"[失敗] {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
