import json
import os
from datetime import datetime, timezone, timedelta
import feedparser
import yfinance as yf

VN_TZ = timezone(timedelta(hours=7))

WATCHLIST = [
    {"symbol": "HPG", "yahoo": "HPG.VN", "name": "Hòa Phát (Thép)", "sector": "Vật liệu"},
    {"symbol": "HSG", "yahoo": "HSG.VN", "name": "Hoa Sen (Thép)", "sector": "Vật liệu"},
    {"symbol": "CTD", "yahoo": "CTD.VN", "name": "Coteccons", "sector": "Xây dựng"},
    {"symbol": "VCG", "yahoo": "VCG.VN", "name": "Vinaconex", "sector": "Xây dựng"},
    {"symbol": "HT1", "yahoo": "HT1.VN", "name": "Xi măng Hà Tiên", "sector": "Vật liệu"},
    {"symbol": "VCB", "yahoo": "VCB.VN", "name": "Vietcombank", "sector": "Ngân hàng"},
    {"symbol": "FPT", "yahoo": "FPT.VN", "name": "FPT Corp", "sector": "Công nghệ"},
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
    "lãi suất", "tỷ giá", "bất động sản", "HPG", "CTD", "VCG", "FPT", "VCB"
]


def fetch_stocks():
    results = []
    for item in WATCHLIST:
        try:
            ticker = yf.Ticker(item["yahoo"])
            hist = ticker.history(period="5d")
            if hist.empty or len(hist) < 1:
                continue
            last_close = float(hist["Close"].iloc[-1])
            prev_close = float(hist["Close"].iloc[-2]) if len(hist) >= 2 else last_close
            change = last_close - prev_close
            change_pct = (change / prev_close * 100) if prev_close else 0.0
            volume = int(hist["Volume"].iloc[-1])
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
            print(f"[WARN] Lỗi lấy mã {item['symbol']}: {e}")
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
