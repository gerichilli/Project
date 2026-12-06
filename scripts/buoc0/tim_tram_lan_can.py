"""Liệt kê mọi trạm đo PM2.5 của OpenAQ quanh Hà Nội và TP.HCM qua API v3.

Cần API key miễn phí của OpenAQ, đặt trong file .env ở thư mục Project:
    OPENAQ_API_KEY=...

Chạy:  python3 scripts/buoc0/tim_tram_lan_can.py [bán_kính_km]   (mặc định 50)
Kết quả: in bảng ra màn hình và ghi data/tram_lan_can_openaq.json
"""
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
THANH_PHO = {
    "Ha Noi": (21.0219, 105.8188),
    "TP.HCM": (10.7828, 106.7000),
}
PM25_ID = 2  # parameters_id của pm25 trong OpenAQ


def doc_key():
    key = os.environ.get("OPENAQ_API_KEY", "").strip()
    duong_dan = os.path.join(GOC, ".env")
    if not key and os.path.exists(duong_dan):
        for dong in open(duong_dan, encoding="utf-8"):
            dong = dong.strip()
            if dong.startswith("OPENAQ_API_KEY="):
                key = dong.split("=", 1)[1].strip().strip('"').strip("'")
    if not key:
        sys.exit("Chưa có key. Mở file .env trong thư mục Project và điền OPENAQ_API_KEY=<key của bạn>.")
    return key


def km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(a))


def goi(key, tham_so):
    url = "https://api.openaq.org/v3/locations?" + urllib.parse.urlencode(tham_so)
    req = urllib.request.Request(url, headers={"X-API-Key": key, "User-Agent": "ds200-project"})
    for lan in range(4):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 401:
                sys.exit("API trả 401: key sai hoặc chưa kích hoạt (kiểm tra email xác nhận).")
            if e.code == 429:
                time.sleep(15 * (lan + 1))
                continue
            raise
    sys.exit("API từ chối liên tục (429). Thử lại sau vài phút.")


def tim(key, lat, lon, ban_kinh_km):
    dlat = ban_kinh_km / 111.0
    dlon = ban_kinh_km / (111.0 * math.cos(math.radians(lat)))
    bbox = f"{lon - dlon:.4f},{lat - dlat:.4f},{lon + dlon:.4f},{lat + dlat:.4f}"
    ket_qua, trang = [], 1
    while True:
        d = goi(key, {"bbox": bbox, "parameters_id": PM25_ID, "limit": 1000, "page": trang})
        ds = d.get("results", [])
        ket_qua += ds
        if len(ds) < 1000:
            break
        trang += 1
    ra = []
    for t in ket_qua:
        c = t.get("coordinates") or {}
        if c.get("latitude") is None:
            continue
        kc = km(lat, lon, c["latitude"], c["longitude"])
        if kc > ban_kinh_km:
            continue
        ra.append({
            "id": t["id"],
            "ten": t.get("name"),
            "nha_cung_cap": (t.get("provider") or {}).get("name"),
            "tram_chuan": t.get("isMonitor"),
            "di_dong": t.get("isMobile"),
            "lat": c["latitude"],
            "lon": c["longitude"],
            "cach_km": round(kc, 1),
            "dau": ((t.get("datetimeFirst") or {}).get("utc") or "")[:10],
            "cuoi": ((t.get("datetimeLast") or {}).get("utc") or "")[:10],
            "sensor_pm25": [s["id"] for s in t.get("sensors", []) if (s.get("parameter") or {}).get("name") == "pm25"],
        })
    return sorted(ra, key=lambda x: x["cach_km"])


def main():
    ban_kinh = float(sys.argv[1]) if len(sys.argv) > 1 else 50.0
    key = doc_key()
    tat_ca = {}
    for ten, (lat, lon) in THANH_PHO.items():
        ds = tim(key, lat, lon, ban_kinh)
        tat_ca[ten] = ds
        print(f"\n== {ten}: {len(ds)} trạm PM2.5 trong {ban_kinh:.0f} km ==")
        print(f"{'id':>8}  {'km':>5}  {'đầu':10}  {'cuối':10}  {'chuẩn':5}  nhà cung cấp | tên")
        for t in ds:
            print(f"{t['id']:>8}  {t['cach_km']:>5}  {t['dau']:10}  {t['cuoi']:10}  "
                  f"{'có' if t['tram_chuan'] else 'không':5}  {t['nha_cung_cap']} | {t['ten']}")
        for r in (10, 25, 50):
            if r <= ban_kinh:
                print(f"   trong {r} km: {sum(1 for t in ds if t['cach_km'] <= r)} trạm")
    dich = os.path.join(GOC, "data", "tram_lan_can_openaq.json")
    json.dump(tat_ca, open(dich, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("\nĐã ghi", dich)


if __name__ == "__main__":
    main()
