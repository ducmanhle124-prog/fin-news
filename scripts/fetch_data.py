import json
import os
from datetime import datetime, timezone, timedelta
import feedparser
import yfinance as yf

VN_TZ = timezone(timedelta(hours=7))

# 35 MÃ TIÊU BIỂU ĐỦ CÁC NHÓM NGÀNH (Sàn HOSE)
WATCHLIST = [
    # Xây dựng & Hạ tầng
    {"symbol": "CTD", "yahoo": "CTD.VN", "name": "Coteccons", "sector": "Xây dựng"},
    {"symbol": "VCG", "yahoo": "VCG.VN", "name": "Vinaconex", "sector": "Xây dựng"},
    {"symbol": "HHV", "yahoo": "HHV.VN", "name": "Đèo Cả (Hạ tầng)", "sector": "Xây dựng"},
    {"symbol": "FCN", "yahoo": "FCN.VN", "name": "FECON", "sector": "Xây dựng"},
    {"symbol": "CII", "yahoo": "CII.VN", "name": "Hạ tầng TP.HCM", "sector": "Xây dựng"},
    {"symbol": "PC1", "yahoo": "PC1.VN", "name": "Tập đoàn PC1", "sector": "Xây dựng"},
    # Vật liệu & Thép
    {"symbol": "HPG", "yahoo": "HPG.VN", "name": "Hòa Phát", "sector": "Vật liệu"},
    {"symbol": "HSG", "yahoo": "HSG.VN", "name": "Hoa Sen", "sector": "Vật liệu"},
    {"symbol": "NKG", "yahoo": "NKG.VN", "name": "Thép Nam Kim", "sector": "Vật liệu"},
    {"symbol": "HT1", "yahoo": "HT1.VN", "name": "Xi măng Hà Tiên", "sector": "Vật liệu"},
    {"symbol": "KSB", "yahoo": "KSB.VN", "name": "Khoáng sản Bình Dương", "sector": "Vật liệu"},
    {"symbol": "BMP", "yahoo": "BMP.VN", "name": "Nhựa Bình Minh", "sector": "Vật liệu"},
    # Ngân hàng
    {"symbol": "VCB", "yahoo": "VCB.VN", "name": "Vietcombank", "sector": "Ngân hàng"},
    {"symbol": "BID", "yahoo": "BID.VN", "name": "BIDV", "sector": "Ngân hàng"},
    {"symbol": "CTG", "yahoo": "CTG.VN", "name": "VietinBank", "sector": "Ngân hàng"},
    {"symbol": "TCB", "yahoo": "TCB.VN", "name": "Techcombank", "sector": "Ngân hàng"},
    {"symbol": "MBB", "yahoo": "MBB.VN", "name": "MBBank", "sector": "Ngân hàng"},
    {"symbol": "ACB", "yahoo": "ACB.VN", "name": "Ngân hàng ACB", "sector": "Ngân hàng"},
    {"symbol": "VPB", "yahoo": "VPB.VN", "name": "VPBank", "sector": "Ngân hàng"},
    # Chứng khoán
    {"symbol": "SSI", "yahoo": "SSI.VN", "name": "Chứng khoán SSI", "sector": "Chứng khoán"},
    {"symbol": "VND", "yahoo": "VND.VN", "name": "VNDirect", "sector": "Chứng khoán"},
    {"symbol": "VCI", "yahoo": "VCI.VN", "name": "Vietcap", "sector": "Chứng khoán"},
    {"symbol": "HCM", "yahoo": "HCM.VN", "name": "Chứng khoán HSC", "sector": "Chứng khoán"},
    # Bất động sản
    {"symbol": "VHM", "yahoo": "VHM.VN", "name": "Vinhomes", "sector": "Bất động sản"},
    {"symbol": "VIC", "yahoo": "VIC.VN", "name": "Vingroup", "sector": "Bất động sản"},
    {"symbol": "KDH", "yahoo": "KDH.VN", "name": "Nhà Khang Điền", "sector": "Bất động sản"},
    {"symbol": "NLG", "yahoo": "NLG.VN", "name": "Nam Long", "sector": "Bất động sản"},
    {"symbol": "DXG", "yahoo": "DXG.VN", "name": "Đất Xanh", "sector": "Bất động sản"},
    {"symbol": "KBC", "yahoo": "KBC.VN", "name": "Kinh Bắc (KCN)", "sector": "Bất động sản"},
    # Công nghệ, Bán lẻ & Sản xuất
    {"symbol": "FPT", "yahoo": "FPT.VN", "name": "FPT Corp", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "MWG", "yahoo": "MWG.VN", "name": "Thế Giới Di Động", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "PNJ", "yahoo": "PNJ.VN", "name": "Vàng bạc PNJ", "sector": "Công nghệ - Bán lẻ"},
    {"symbol": "VNM", "yahoo": "VNM.VN", "name": "Vinamilk", "sector": "Công nghệ - Bán lẻ"},
    # Dầu khí & Năng lượng
    {"symbol": "GAS", "yahoo": "GAS.VN", "name": "PV Gas", "sector": "Dầu khí - Điện"},
    {"symbol": "PVD", "yahoo": "PVD.VN", "name": "PV Drilling", "sector": "Dầu khí - Điện"},
    {"symbol": "POW", "yahoo": "POW.VN", "name": "PV Power", "sector": "Dầu khí - Điện"},
]

RSS_FEEDS = [
    {"source": "VnExpress Kinh doanh", "category": "Kinh tế", "url": "https://vnexpress.net/rss/kinh-doanh.rss"},
    {"source": "CafeF Thị trường CK", "category": "Chứng khoán", "url": "https://cafef.vn/thi-truong-chung-khoan.rss"},
    {"source": "CafeF BĐS", "category": "Xây dựng - BĐS", "url": "https://cafef.vn/bat-dong-san.rss"},
    {"source": "CafeF Kinh tế vĩ mô", "category": "Kinh tế", "url": "https://cafef.vn/vi-mo-dau-tu.rss"},
    {"source": "Báo Đầu Tư", "category": "Kinh tế", "url": "https://baodautu.vn/kinh-te.rss"},
]

HIGHLIGHT_KEYWORDS = [
    "thép", "xi măng", "vật liệu", "xây dựng", "đầu tư công", "hạ tầng",
    "lãi suất", "tỷ giá", "bất động sản", "HPG", "CTD", "VCG", "FPT", "VCB", "SSI", "VHM"
]


def fetch_stocks():
    results = []
    tickers = [item["yahoo"] for item in WATCHLIST]
    try:
        data = yf.download(tickers, period="5d", group_by="ticker", progress=False, threads=True)
    except Exception as e:
        print(f"[WARN] Lỗi tải hàng loạt: {e}")
        return results

    for item in WATCHLIST:
        try:
            df = data[item["yahoo"]].dropna(subset=["Close"])
            if df.empty:
                continue
            last_close = float(df["Close"].iloc[-1])
            prev_close = float(df["Close"].iloc[-2]) if len(df) >= 2 else last_close
            change = last_close - prev_close
            change_pct = (change / prev_close * 100) if prev_close else 0.0
            volume = int(df["Volume"].iloc[-1]) if not df["Volume"].isna().iloc[-1] else 0

            results.append({
                "symbol": item["symbol"],
                "name": item["name"],
                "sector": item["sector"],
                "price": round(last_close, 0),
                "change": round(change, 0),
                "change_pct": round(change_pct, 2),
                "volume": volume,
            })
        except Exception as e:
            print(f"[WARN] Bỏ qua mã {item['symbol']}: {e}")
    return results


def detect_tags(text):
    lower_text = text.lower()
    return [kw for kw in HIGHLIGHT_KEYWORDS if kw.lower() in lower_text][:3]


def fetch_news(max_per_feed=12):
    articles = []
    seen_links = set()
    for feed_cfg in RSS_FEEDS:
        try:
            parsed = feedparser.parse(feed_cfg["url"])
            for entry in parsed.entries[:max_per_feed]:
                link = entry.get("link", "").strip()
                title = entry.get("title", "").strip()
                if not link or not title or link in seen_links:
                    continue
                seen_links.add(link)
                published_ts = 0
                published_str = ""
                if hasattr(entry, "published_parsed") and entry.published_parsed:
                    dt = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc).astimezone(VN_TZ)
                    published_ts = int(dt.timestamp())
                    published_str = dt.strftime("%d/%m %H:%M")
                articles.append({
                    "title": title,
                    "link": link,
                    "source": feed_cfg["source"],
                    "category": feed_cfg["category"],
                    "published": published_str,
                    "timestamp": published_ts,
                    "tags": detect_tags(title),
                })
        except Exception as e:
            print(f"[WARN] Lỗi đọc RSS {feed_cfg['source']}: {e}")
    articles.sort(key=lambda x: x["timestamp"], reverse=True)
    return articles[:80]


def main():
    os.makedirs("docs", exist_ok=True)
    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y")
    payload = {
        "updated_at": now_str,
        "stocks": fetch_stocks(),
        "news": fetch_news(),
    }
    with open("docs/data.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"[OK] Đã xuất docs/data.json ({len(payload['stocks'])} mã CK, {len(payload['news'])} tin) lúc {now_str}")


if __name__ == "__main__":
    main()
