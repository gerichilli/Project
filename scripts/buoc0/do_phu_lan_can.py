"""Độ phủ theo giờ của các trạm lân cận và số trạm cùng có dữ liệu với trạm chính.
Chạy: python3 scripts/buoc0/do_phu_lan_can.py"""
import csv, glob, gzip, json, os, collections, datetime as dt, statistics as st
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
tram = json.load(open(os.path.join(GOC, "data", "tram_lan_can_openaq.json"), encoding="utf-8"))
CHINH = {"Ha Noi": 7441, "TP.HCM": 7440}

def doc(i):
    """trả {giờ UTC: trung bình giá trị hợp lệ}, số bản ghi thô, số bản ghi không hợp lệ"""
    gio = collections.defaultdict(list); n = xau = 0
    for f in glob.glob(os.path.join(GOC, "data", "openaq_raw", f"locationid={i}", "**", "*.csv.gz"), recursive=True):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if r["parameter"] != "pm25": continue
                n += 1
                try: v = float(r["value"])
                except ValueError: xau += 1; continue
                if not (0 <= v <= 600) or v == 985: xau += 1; continue
                t = dt.datetime.fromisoformat(r["datetime"]).astimezone(dt.timezone.utc)
                gio[t.replace(minute=0, second=0, microsecond=0)].append(v)
    return {k: sum(v) / len(v) for k, v in gio.items()}, n, xau

for tp, ds in tram.items():
    print(f"\n===== {tp} =====")
    du = {}
    print(f"{'id':>8} {'km':>5} {'giờ hợp lệ':>10} {'% hỏng':>7} {'đầu':10} {'cuối':10} {'phủ %':>6} {'trung vị':>8}  tên")
    for t in ds:
        if not os.path.isdir(os.path.join(GOC, "data", "openaq_raw", f"locationid={t['id']}")): continue
        g, n, xau = doc(t["id"])
        if not g: continue
        du[t["id"]] = g
        a, b = min(g), max(g)
        tong = int((b - a).total_seconds() // 3600) + 1
        print(f"{t['id']:>8} {t['cach_km']:>5} {len(g):>10} {100*xau/max(n,1):>6.1f}% {a.date()} {b.date()} {100*len(g)/tong:>5.1f}% {st.median(g.values()):>8.1f}  {t['ten']}")
    km = {t["id"]: t["cach_km"] for t in ds}
    c = CHINH[tp]
    print("\nSố giờ theo tháng: trạm chính hợp lệ | có ≥2 trạm khác trong 10 km | có ≥3 trạm bất kỳ trong 25 km (không cần trạm chính)")
    thang = collections.defaultdict(lambda: [0, 0, 0, 0])
    moi_gio = collections.Counter()
    for i, g in du.items():
        if km[i] <= 25:
            for h in g: moi_gio[h] += 1
    for h, k in moi_gio.items():
        m = h.strftime("%Y-%m")
        if h.year < 2024: continue
        co_chinh = h in du.get(c, {})
        gan = sum(1 for i, g in du.items() if i != c and km[i] <= 10 and h in g)
        thang[m][0] += co_chinh
        thang[m][1] += co_chinh and gan >= 2
        thang[m][2] += k >= 3
        thang[m][3] += k
    for m in sorted(thang):
        a = thang[m]
        print(f"  {m}: {a[0]:>4} | {a[1]:>4} | {a[2]:>4}   (trung bình {a[3]/max(1,sum(1 for h in moi_gio if h.strftime('%Y-%m')==m)):.1f} trạm/giờ)")
    print("  Tổng từ 2024:", [sum(a[j] for a in thang.values()) for j in range(3)])
    # tương quan với trạm chính
    if c in du:
        print("\nTương quan theo giờ với trạm chính (cần ≥ 500 giờ chung):")
        for i, g in sorted(du.items(), key=lambda x: km[x[0]]):
            if i == c: continue
            chung = [h for h in g if h in du[c]]
            if len(chung) < 500: continue
            x = [du[c][h] for h in chung]; y = [g[h] for h in chung]
            print(f"  {i:>8} {km[i]:>5} km: {len(chung):>5} giờ chung, r = {st.correlation(x, y):.2f}, trung vị |chênh| = {st.median(abs(p-q) for p,q in zip(x,y)):.1f}")
