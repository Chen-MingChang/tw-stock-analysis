#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
抓取小台指 (MTX) 全市場總未平倉量 (OI) 與主力合約收盤價並寫入 stock_helper.db 的 mtx_total_oi 表。
可獨立執行或由 server_with_proxy.py 透過子行程呼叫。
用法:
    python fetch_mtx_total_oi.py [start_date end_date]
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


def fetch_taifex_mtx_oi_records(start_date, end_date, timeout=20):
    oi_by_date = {}
    close_by_date = {}
    max_vol_by_date = {}
    first_close_by_date = {}
    ctx = create_unverified_ssl_context()

    for q_start, q_end in _iter_date_chunks(start_date, end_date):
        encoded = urllib.parse.urlencode({
            "down_type": "1",
            "commodity_id": "MTX",
            "queryStartDate": q_start,
            "queryEndDate": q_end,
        }).encode("utf-8")
        req = urllib.request.Request(
            TAIFEX_DAILY_URL,
            data=encoded,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Referer": "https://www.taifex.com.tw/",
            },
        )
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = resp.read().decode("big5", errors="replace")

        for row in csv.DictReader(io.StringIO(raw)):
            if str(row.get("交易時段") or "").strip() != "一般":
                continue
            date_str = _norm_taifex_date(row.get("交易日期"))
            if not date_str:
                continue
            oi_s = str(row.get("未沖銷契約數") or "").replace(",", "").strip()
            if oi_s.isdigit():
                oi_by_date[date_str] = oi_by_date.get(date_str, 0) + int(oi_s)

            close_s = str(row.get("收盤價") or "").strip()
            try:
                close_f = float(close_s)
            except ValueError:
                close_f = None
            if close_f is not None:
                if date_str not in first_close_by_date:
                    first_close_by_date[date_str] = close_f
                vol_s = str(row.get("成交量") or "").replace(",", "").strip()
                vol = int(vol_s) if vol_s.isdigit() else 0
                if date_str not in max_vol_by_date or vol > max_vol_by_date[date_str]:
                    max_vol_by_date[date_str] = vol
                    close_by_date[date_str] = close_f

    now_iso = datetime.now().isoformat()
    records = []
    for date_str in sorted(oi_by_date.keys()):
        total_oi = oi_by_date[date_str]
        close_price = close_by_date.get(date_str, first_close_by_date.get(date_str))
        records.append((date_str, total_oi, close_price, now_iso))
    return records


def init_table(conn):
    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS mtx_total_oi (
            date TEXT PRIMARY KEY,
            total_oi INTEGER,
            close_price REAL,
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

        conn = sqlite3.connect(DB_PATH)
        try:
            init_table(conn)
        finally:
            conn.close()

        # 優先從期交所 (TAIFEX) 抓取，失敗或無資料時再退回 FinMind
        records = []
        source_label = "TAIFEX"
        try:
            records = fetch_taifex_mtx_oi_records(start_date, end_date)
        except Exception as taifex_err:
            print(f"[警告] TAIFEX 抓取失敗，改用 FinMind 備援: {taifex_err}")

        if not records:
            source_label = "FinMind"
            daily_rows = fetch_finmind(
                "TaiwanFuturesDaily", "MTX", start_date, end_date
            )
            if not daily_rows:
                print(f"[失敗] 查無小台每日行情資料 ({start_date} ~ {end_date})")
                sys.exit(1)

            oi_by_date = {}
            close_by_date = {}
            max_vol_by_date = {}
            first_close_by_date = {}

            for row in daily_rows:
                if row.get("trading_session") != "position":
                    continue
                date_str = row.get("date")
                if not date_str:
                    continue

                try:
                    oi = int(row.get("open_interest") or 0)
                except (TypeError, ValueError):
                    oi = 0
                oi_by_date[date_str] = oi_by_date.get(date_str, 0) + oi

                close_val = row.get("close")
                if close_val is not None:
                    try:
                        close_f = float(close_val)
                    except (TypeError, ValueError):
                        close_f = None
                    if close_f is not None:
                        if date_str not in first_close_by_date:
                            first_close_by_date[date_str] = close_f
                        try:
                            vol = int(row.get("volume") or 0)
                        except (TypeError, ValueError):
                            vol = 0
                        if date_str not in max_vol_by_date or vol > max_vol_by_date[date_str]:
                            max_vol_by_date[date_str] = vol
                            close_by_date[date_str] = close_f

            now_iso = datetime.now().isoformat()
            for date_str in sorted(oi_by_date.keys()):
                total_oi = oi_by_date[date_str]
                close_price = close_by_date.get(date_str, first_close_by_date.get(date_str))
                records.append((date_str, total_oi, close_price, now_iso))

        if not records:
            print(f"[失敗] 無有效小台總 OI 資料可寫入 ({start_date} ~ {end_date})")
            sys.exit(1)

        conn = sqlite3.connect(DB_PATH)
        try:
            cur = conn.cursor()
            cur.executemany(
                """
                INSERT OR REPLACE INTO mtx_total_oi
                    (date, total_oi, close_price, timestamp)
                VALUES (?, ?, ?, ?)
                """,
                records,
            )
            conn.commit()
        finally:
            conn.close()

        print(f"[成功] 已寫入 {len(records)} 筆小台總 OI 資料 ({source_label}, {start_date} ~ {end_date})")
    except Exception as e:
        print(f"[失敗] {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
