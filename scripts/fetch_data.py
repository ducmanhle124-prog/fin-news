import json
import math
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
import feedparser
import requests
import yfinance as yf

VN_TZ = timezone(timedelta(hours=7))

WATCHLIST = [
    {"symbol": "CTD", "yahoo": "CTD.VN", "ex": "HOSE", "name": "Coteccons", "sector": "Xây dựng"},
    {"symbol": "VCG", "yahoo": "VCG.VN", "ex": "HOSE", "name": "Vinaconex", "sector": "Xây dựng"},
    {"symbol": "HHV", "yahoo": "HHV.VN", "ex": "HOSE", "name": "Đèo Cả (Hạ tầng)", "sector": "Xây dựng"},
    {"symbol": "FCN", "yahoo": "FCN.VN", "ex": "HOSE", "name": "FECON", "sector": "Xây dựng"},
    {"symbol": "CII", "yahoo": "CII.VN", "ex": "HOSE", "name": "Hạ tầng TP.HCM", "sector": "Xây dựng"},
    {"symbol": "PC1", "yahoo": "PC1.VN", "ex": "HOSE", "name": "Tập đoàn PC1", "sector": "Xây dựng"},
    {"symbol": "HPG", "yahoo": "HPG.VN", "ex": "HOSE", "name": "Hòa Phát", "sector": "Vật liệu"},
    {"symbol": "HSG", "yahoo": "HSG.VN", "ex": "HOSE", "name": "Hoa Sen", "sector": "Vật liệu"},
    {"symbol": "NKG", "yahoo": "NKG.VN", "ex": "HOSE", "name": "Thép Nam Kim", "sector": "Vật liệu"},
    {"symbol": "HT1", "yahoo": "HT1.VN", "ex": "HOSE", "name": "Xi măng Hà Tiên", "sector": "Vật liệu"},
    {"symbol": "KSB", "yahoo": "KSB.VN", "ex": "HOSE", "name": "Khoáng sản Bình Dương", "sector": "Vật liệu"},
    {"symbol": "BMP", "yahoo": "BMP.VN", "ex": "HOSE", "name": "Nhựa Bình Minh", "sector": "Vật liệu"},
    {"symbol": "VCB", "yahoo": "VCB.VN", "ex": "HOSE", "name": "Vietcombank", "sector": "Ngân hàng"},
    {"symbol": "BID", "yahoo": "BID.VN", "ex": "HOSE", "name": "BIDV", "sector": "Ngân hàng"},
    {"symbol": "CTG", "yahoo": "CTG.VN", "ex": "HOSE", "name": "VietinBank", "sector": "Ngân hàng"},
    {"symbol": "TCB", "yahoo": "TCB.VN", "ex": "HOSE", "name": "Techcombank", "sector": "Ngân hàng"},
    {"symbol": "MBB", "yahoo": "MBB.VN", "ex": "HOSE", "name": "MBBank", "sector": "Ngân hàng"},
    {"symbol": "ACB", "yahoo": "ACB.VN", "ex": "HOSE", "name": "Ngân hàng ACB", "sector": "Ngân hàng"},
    {"symbol": "VPB", "yahoo": "VPB.VN", "ex": "HOSE", "name": "VPBank", "sector": "Ngân hàng"},
    {"symbol": "SSI", "yahoo": "SSI.VN", "ex": "HOSE", "name": "Chứng khoán SSI", "sector": "Chứng khoán"},
    {"symbol": "VND", "yahoo": "VND.VN", "ex": "HOSE", "name": "VNDirect", "sector": "Chứng khoán"},
    {"symbol": "VCI", "yahoo": "VCI.VN", "ex": "HOSE", "name": "Vietcap", "sector": "Chứng khoán"},
    {"symbol": "HCM", "yahoo": "HCM.VN", "ex": "HOSE", "name": "Chứng khoán HSC", "sector": "Chứng khoán"},
    {"symbol": "VHM", "yahoo": "VHM.VN", "ex": "HOSE", "name": "Vinhomes", "sector": "Bất động sản"},
    {"symbol": "VIC", "yahoo": "VIC.VN", "ex": "HOSE", "name": "Vingroup", "sector": "Bất động sản"},
    {"symbol": "KDH", "yahoo": "KDH.VN", "ex": "HOSE", "name": "Nhà Khang Điền", "sector": "Bất động sản"},
    {"symbol": "NLG", "yahoo": "NLG.VN", "ex": "HOSE", "name": "Nam Long", "sector": "Bất động sản"},
    {"symbol": "DXG", "yahoo": "DXG.VN", "ex": "HOSE", "name": "Đất Xanh", "sector": "Bất động sản"},
    {"symbol": "KBC", "yahoo": "KBC.VN", "ex": "HOSE", "name": "Kinh Bắc (KCN)", "sector": "Bất động sản"},
    {"symbol": "FPT", "yahoo": "FPT.VN", "ex": "HOSE", "name": "FPT Corp", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "MWG", "yahoo": "MWG.VN", "ex": "HOSE", "name": "Thế Giới Di Động", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "PNJ", "yahoo": "PNJ.VN", "ex": "HOSE", "name": "Vàng bạc PNJ", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "VNM", "yahoo": "VNM.VN", "ex": "HOSE", "name": "Vinamilk", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "GAS", "yahoo": "GAS.VN", "ex": "HOSE", "name": "PV Gas", "sector": "Dầu khí - Điện"},
    {"symbol": "PVD", "yahoo": "PVD.VN", "ex": "HOSE", "name": "PV Drilling", "sector": "Dầu khí - Điện"},
    {"symbol": "POW", "yahoo": "POW.VN", "ex": "HOSE", "name": "PV Power", "sector": "Dầu khí - Điện"},
]


def gn_rss(domain, lang="vi"):
    if lang == "en":
        return f"https://news.google.com/rss/search?q=site:{domain}&hl=en-US&gl=US&ceid=US:en"
    return f"https://news.google.com/rss/search?q=site:{domain}&hl=vi&gl=VN&ceid=VN:vi"


# 18 LUỒNG TIN TỰ ĐỘNG (RSS chính chủ + Google News RSS chống chặn bot)
RSS_FEEDS = [
    # Chứng khoán Việt Nam
    {"source": "CafeF", "category": "Chứng khoán", "url": "https://cafef.vn/thi-truong-chung-khoan.rss"},
    {"source": "Vietstock", "category": "Chứng khoán", "url": "https://vietstock.vn/144/chung-khoan.rss"},
    {"source": "VnEconomy", "category": "Chứng khoán", "url": "https://vneconomy.vn/chung-khoan.rss"},
    {"source": "Tin Nhanh CK", "category": "Chứng khoán", "url": gn_rss("tinnhanhchungkhoan.vn")},
    {"source": "VietnamBiz", "category": "Chứng khoán", "url": gn_rss("vietnambiz.vn")},
    {"source": "Investing VN", "category": "Chứng khoán", "url": "https://vn.investing.com/rss/news.rss"},
    # Kinh tế - Vĩ mô - Tài chính
    {"source": "CafeF", "category": "Kinh tế - Vĩ mô", "url": "https://cafef.vn/vi-mo-dau-tu.rss"},
    {"source": "VnEconomy", "category": "Kinh tế - Vĩ mô", "url": "https://vneconomy.vn/tai-chinh.rss"},
    {"source": "FiLi", "category": "Kinh tế - Vĩ mô", "url": gn_rss("fili.vn")},
    {"source": "VietnamFinance", "category": "Kinh tế - Vĩ mô", "url": gn_rss("vietnamfinance.vn")},
    {"source": "Công Thương", "category": "Kinh tế - Vĩ mô", "url": gn_rss("kinhte.congthuong.vn")},
    {"source": "VietTimes", "category": "Kinh tế - Vĩ mô", "url": gn_rss("viettimes.vn")},
    {"source": "Forbes VN", "category": "Kinh tế - Vĩ mô", "url": "https://forbes.vn/feed/"},
    {"source": "BBW", "category": "Kinh tế - Vĩ mô", "url": gn_rss("bbw.vn")},
    {"source": "Cục Thống Kê", "category": "Kinh tế - Vĩ mô", "url": gn_rss("nso.gov.vn")},
    # Xây dựng - Bất động sản
    {"source": "CafeF", "category": "Xây dựng - BĐS", "url": "https://cafef.vn/bat-dong-san.rss"},
    {"source": "VnExpress", "category": "Xây dựng - BĐS", "url": "https://vnexpress.net/rss/kinh-doanh.rss"},
    # Quốc tế
    {"source": "Financial Times", "category": "Quốc tế", "url": "https://www.ft.com/rss/home"},
    {"source": "The Economist", "category": "Quốc tế", "url": "https://www.economist.com/finance-and-economics/rss.xml"},
    {"source": "Business Insider", "category": "Quốc tế", "url": gn_rss("businessinsider.com", "en")},
]

HIGHLIGHT_KEYWORDS = [
    "thép", "xi măng", "vật liệu", "xây dựng", "đầu tư công", "hạ tầng",
    "lãi suất", "tỷ giá", "GDP", "CPI", "Fed", "bất động sản",
    "HPG", "CTD", "VCG", "FPT", "VCB", "SSI", "VHM"
]


def hose_tick(price):
    if price < 10000:
        return 10
    if price < 50000:
        return 50
    return 100


def calc_band(ref_price, ex="HOSE"):
    pct = 0.07 if ex == "HOSE" else (0.10 if ex == "HNX" else 0.15)
    raw_ceil = ref_price * (1.0 + pct)
    raw_floor = ref_price * (1.0 - pct)
    t_ceil = hose_tick(raw_ceil) if ex == "HOSE" else 100
    t_floor = hose_tick(raw_floor) if ex == "HOSE" else 100
    ceil_p = int(math.floor(raw_ceil / t_ceil) * t_ceil)
    floor_p = int(math.ceil(raw_floor / t_floor) * t_floor)
    return ceil_p, floor_p


def fetch_vps_board(symbols):
    board = {}
    try:
        url = "https://bgapidatafeed.vps.com.vn/getliststockdata/" + ",".join(symbols)
        resp = requests.get(url, timeout=8, headers={"User-Agent": "Mozilla/5.0"})
        if resp.status_code != 200:
            return board
        items = resp.json()
        if not isinstance(items, list):
            return board
        for row in items:
            sym = str(row.get("sym", "")).upper()
            if not sym:
                continue
            ref = float(row.get("r") or 0)
            ceil = float(row.get("c") or 0)
            floor = float(row.get("f") or 0)
            last = float(row.get("lastPrice") or 0)
            if ref <= 0:
                continue
            mult = 1000 if ref < 1000 else 1
            ref_v = round(ref * mult)
            ceil_v = round(ceil * mult) if ceil > 0 else calc_band(ref_v)[0]
            floor_v = round(floor * mult) if floor > 0 else calc_band(ref_v)[1]
            price_v = round(last * mult) if last > 0 else ref_v
            board[sym] = {
                "ref": ref_v,
                "ceil": ceil_v,
                "floor": floor_v,
                "price": price_v,
                "source": "VPS (Sở GDCK)",
            }
    except Exception as e:
        print(f"[INFO] Không gọi được VPS board, dùng fallback Yahoo: {e}")
    return board


def fetch_vnindex():
    try:
        resp = requests.get(
            "https://bgapidatafeed.vps.com.vn/getlistindexdetail/10",
            timeout=6,
            headers={"User-Agent": "Mozilla/5.0"},
        )
        if resp.status_code == 200:
            arr = resp.json()
            if isinstance(arr, list) and arr:
                row = arr[0]
                val = float(row.get("cIndex") or 0)
                ot = str(row.get("ot") or "").split("|")
                chg = float(ot[0]) if len(ot) >= 1 and ot[0] else 0.0
                pct = float(ot[1].replace("%", "")) if len(ot) >= 2 and ot[1] else 0.0
                if val > 0:
                    return {"value": round(val, 2), "change": round(chg, 2), "change_pct": round(pct, 2)}
    except Exception:
        pass

    try:
        hist = yf.Ticker("^VNINDEX").history(period="5d").dropna(subset=["Close"])
        if hist.empty:
            return None
        last_val = float(hist["Close"].iloc[-1])
        prev_val = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else last_val
        chg = last_val - prev_val
        chg_pct = (chg / prev_val * 100) if prev_val else 0.0
        return {"value": round(last_val, 2), "change": round(chg, 2), "change_pct": round(chg_pct, 2)}
    except Exception as e:
        print(f"[WARN] Không lấy được VN-Index: {e}")
        return None


def calc_rsi(closes, period=14):
    if len(closes) <= period:
        return None
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(d, 0.0) for d in deltas]
    losses = [abs(min(d, 0.0)) for d in deltas]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(deltas)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100.0 - (100.0 / (1.0 + rs)), 1)


def calc_ema(values, period):
    if len(values) < period:
        return []
    k = 2.0 / (period + 1)
    ema = [sum(values[:period]) / period]
    for v in values[period:]:
        ema.append(v * k + ema[-1] * (1.0 - k))
    return ema


def evaluate_signal(closes, highs, volumes):
    n = len(closes)
    price = closes[-1]
    ma20 = round(sum(closes[-20:]) / 20) if n >= 20 else None
    ma50 = round(sum(closes[-50:]) / 50) if n >= 50 else None
    rsi = calc_rsi(closes, 14)
    prev_rsi = calc_rsi(closes[:-1], 14) if n > 16 else rsi

    vol_ma20 = (sum(volumes[-21:-1]) / 20) if n >= 21 else (sum(volumes) / max(n, 1))
    vol_ratio = round(volumes[-1] / vol_ma20, 2) if vol_ma20 > 0 else 1.0

    macd_hist = None
    prev_macd_hist = None
    if n >= 35:
        ema12 = calc_ema(closes, 12)
        ema26 = calc_ema(closes, 26)
        diff = len(ema12) - len(ema26)
        macd_line = [ema12[i + diff] - ema26[i] for i in range(len(ema26))]
        sig_line = calc_ema(macd_line, 9)
        if len(sig_line) >= 2:
            macd_hist = round(macd_line[-1] - sig_line[-1], 1)
            prev_macd_hist = round(macd_line[-2] - sig_line[-2], 1)

    score = 50
    reasons = []
    strategies = []

    if ma50:
        if price > ma50:
            score += 12
            reasons.append("Giá > MA50 (Xu hướng tăng)")
        else:
            score -= 10
            reasons.append("Giá < MA50 (Xu hướng yếu)")

    if ma20 and ma50:
        if price > ma20 and ma20 >= ma50:
            score += 10
            reasons.append("MA20 ≥ MA50 (Động lượng tốt)")
        elif price < ma20:
            score -= 8

    if rsi is not None:
        if rsi < 32:
            score += 14
            reasons.append(f"RSI={rsi} (Quá bán, dễ hồi)")
            strategies.append("rsi_rebound")
        elif 35 <= rsi <= 55 and prev_rsi is not None and rsi >= prev_rsi:
            score += 10
            reasons.append(f"RSI={rsi} (Chỉnh đẹp quay đầu)")
            if ma50 and price > ma50:
                strategies.append("trend_rsi")
        elif rsi > 72:
            score -= 15
            reasons.append(f"RSI={rsi} (Quá mua, dễ chỉnh)")

    if macd_hist is not None and prev_macd_hist is not None:
        if macd_hist > 0 and macd_hist >= prev_macd_hist:
            score += 10
            reasons.append("MACD dương tăng tốc")
        elif macd_hist < 0 and macd_hist < prev_macd_hist:
            score -= 10

    if n >= 22:
        prev_high20 = max(highs[-21:-1])
        if price >= prev_high20 and vol_ratio >= 1.4:
            score += 15
            reasons.append(f"Vượt đỉnh 20P + Vol x{vol_ratio}")
            strategies.append("breakout_vol")

    score = max(0, min(100, int(score)))
    if score >= 70:
        sig = "MUA MẠNH"
    elif score >= 60:
        sig = "MUA"
    elif score <= 38:
        sig = "CẢNH BÁO BÁN"
    else:
        sig = "THEO DÕI"

    return {
        "ma20": ma20,
        "ma50": ma50,
        "rsi": rsi,
        "macd_hist": macd_hist,
        "vol_ratio": vol_ratio,
        "score": score,
        "signal": sig,
        "strategies": strategies,
        "reasons": reasons[:3],
    }


def fetch_stocks_and_candles():
    results = []
    os.makedirs("docs/candles", exist_ok=True)
    symbols = [item["symbol"] for item in WATCHLIST]
    vps_board = fetch_vps_board(symbols)

    tickers = [item["yahoo"] for item in WATCHLIST]
    try:
        data = yf.download(tickers, period="9mo", group_by="ticker", progress=False, threads=True)
    except Exception as e:
        print(f"[WARN] Lỗi tải dữ liệu lịch sử: {e}")
        return results

    if data is None or data.empty:
        return results

    top_cols = set(data.columns.get_level_values(0)) if hasattr(data.columns, "levels") else set()

    for item in WATCHLIST:
        sym = item["symbol"]
        yk = item["yahoo"]
        if top_cols and yk not in top_cols:
            continue
        try:
            df = data[yk].dropna(subset=["Open", "High", "Low", "Close"])
            if df.empty:
                continue

            closes = [round(float(x)) for x in df["Close"].tolist()]
            highs = [round(float(x)) for x in df["High"].tolist()]
            volumes = [int(x) if x == x else 0 for x in df["Volume"].tolist()]

            if sym in vps_board:
                b = vps_board[sym]
                price = b["price"]
                ref = b["ref"]
                ceil_p = b["ceil"]
                floor_p = b["floor"]
                source = b["source"]
                closes[-1] = price
                highs[-1] = max(highs[-1], price)
            else:
                price = closes[-1]
                ref = closes[-2] if len(closes) >= 2 else price
                ceil_p, floor_p = calc_band(ref, item["ex"])
                source = "Yahoo Finance (.VN)"

            change = price - ref
            change_pct = round((change / ref * 100), 2) if ref > 0 else 0.0
            volume = volumes[-1]
            tech = evaluate_signal(closes, highs, volumes)

            results.append({
                "symbol": sym,
                "ex": item["ex"],
                "name": item["name"],
                "sector": item["sector"],
                "price": price,
                "ref": ref,
                "ceil": ceil_p,
                "floor": floor_p,
                "change": change,
                "change_pct": change_pct,
                "volume": volume,
                "source": source,
                **tech,
            })

            c_list = []
            for idx, row in df.tail(150).iterrows():
                c_list.append({
                    "t": idx.strftime("%Y-%m-%d"),
                    "o": round(float(row["Open"])),
                    "h": round(float(row["High"])),
                    "l": round(float(row["Low"])),
                    "c": round(float(row["Close"])),
                    "v": int(row["Volume"]) if row["Volume"] == row["Volume"] else 0,
                })
            if c_list and sym in vps_board:
                c_list[-1]["c"] = price
                c_list[-1]["h"] = max(c_list[-1]["h"], price)
                c_list[-1]["l"] = min(c_list[-1]["l"], price)

            with open(f"docs/candles/{sym}.json", "w", encoding="utf-8") as cf:
                json.dump(c_list, cf, separators=(",", ":"))
        except Exception as e:
            print(f"[WARN] Bỏ qua mã {sym}: {e}")

    return results


def detect_tags(text):
    lower_text = text.lower()
    return [kw for kw in HIGHLIGHT_KEYWORDS if kw.lower() in lower_text][:3]


def _fetch_one_feed(feed_cfg, max_per_feed=8):
    items = []
    try:
        resp = requests.get(
            feed_cfg["url"],
            timeout=6,
            headers={"User-Agent": "Mozilla/5.0 (compatible; FinNewsBot/1.0)"},
        )
        if resp.status_code != 200:
            return items
        parsed = feedparser.parse(resp.content)
        for entry in parsed.entries[:max_per_feed]:
            link = entry.get("link", "").strip()
            title = entry.get("title", "").strip()
            if not link or not title:
                continue
            # Làm sạch hậu tố " - Tên báo" của Google News cho gọn mắt
            if " - " in title and "news.google.com" in feed_cfg["url"]:
                title = title.rsplit(" - ", 1)[0].strip()

            published_ts = 0
            published_str = ""
            if hasattr(entry, "published_parsed") and entry.published_parsed:
                dt = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc).astimezone(VN_TZ)
                published_ts = int(dt.timestamp())
                published_str = dt.strftime("%d/%m %H:%M")

            items.append({
                "title": title,
                "link": link,
                "source": feed_cfg["source"],
                "category": feed_cfg["category"],
                "published": published_str,
                "timestamp": published_ts,
                "tags": detect_tags(title),
            })
    except Exception as e:
        print(f"[WARN] Bỏ qua nguồn {feed_cfg['source']}: {e}")
    return items


def fetch_news(max_per_feed=8):
    """Tải song song 20 luồng RSS (timeout 6s/luồng -> xong trong ~5 giây, không nghẽn)."""
    raw_articles = []
    with ThreadPoolExecutor(max_workers=10) as pool:
        futures = [pool.submit(_fetch_one_feed, cfg, max_per_feed) for cfg in RSS_FEEDS]
        for fut in as_completed(futures):
            try:
                raw_articles.extend(fut.result())
            except Exception:
                pass

    # Lọc trùng theo tiêu đề và link
    seen_links = set()
    seen_titles = set()
    articles = []
    raw_articles.sort(key=lambda x: x["timestamp"], reverse=True)
    for art in raw_articles:
        t_key = art["title"].lower()[:70]
        if art["link"] in seen_links or t_key in seen_titles:
            continue
        seen_links.add(art["link"])
        seen_titles.add(t_key)
        articles.append(art)

    return articles[:140]


def main():
    os.makedirs("docs", exist_ok=True)
    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y")

    old_data = {}
    if os.path.exists("docs/data.json"):
        try:
            with open("docs/data.json", "r", encoding="utf-8") as f:
                old_data = json.load(f)
        except Exception:
            old_data = {}

    stocks = fetch_stocks_and_candles()
    news = fetch_news()
    vnindex = fetch_vnindex()

    payload = {
        "updated_at": now_str,
        "vnindex": vnindex if vnindex else old_data.get("vnindex"),
        "stocks": stocks if stocks else old_data.get("stocks", []),
        "news": news if news else old_data.get("news", []),
    }

    with open("docs/data.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))

    print(f"[OK] Xuất data.json ({len(payload['stocks'])} mã, {len(payload['news'])} tin từ {len(RSS_FEEDS)} luồng) lúc {now_str}")


if __name__ == "__main__":
    main()
