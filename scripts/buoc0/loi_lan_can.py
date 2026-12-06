"""Lỗi có sẵn trong dữ liệu PM2.5 của từng trạm (đứng yên, nhảy vọt, giá trị vô lý, mất bản ghi).
Chạy: python3 scripts/buoc0/loi_lan_can.py"""
import csv, glob, gzip, json, os, collections, datetime as dt
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
tram = json.load(open(os.path.join(GOC, "data", "tram_lan_can_openaq.json"), encoding="utf-8"))
H = dt.timedelta(hours=1)

def doc(i):
    tho = collections.defaultdict(list)
    for f in glob.glob(os.path.join(GOC, "data", "openaq_raw", f"locationid={i}", "**", "*.csv.gz"), recursive=True):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if r["parameter"] != "pm25": continue
                try: v = float(r["value"])
                except ValueError: continue
                t = dt.datetime.fromisoformat(r["datetime"]).astimezone(dt.timezone.utc)
                tho[t.replace(minute=0, second=0, microsecond=0)].append(v)
    return tho

def pv(x, q):
    x = sorted(x); return x[min(len(x) - 1, int(q * len(x)))] if x else float("nan")

ket = {}
for tp, ds in tram.items():
    print(f"\n===== {tp} =====")
    print(f"{'id':>8} {'bản ghi/giờ':>11} {'âm':>5} {'=0':>5} {'>600':>5} | đứng yên ≥6h: {'đoạn':>4} {'dài nhất':>8} {'giá trị':>7} | nhảy 1h: {'p99':>5} {'p99.9':>6} {'max':>5} | mất: {'đoạn':>5} {'>24h':>4} {'dài nhất(h)':>11}  tên")
    for t in ds:
        tho = doc(t["id"])
        if len(tho) < 500: continue
        mau = sum(len(v) for v in tho.values()) / len(tho)
        tatca = [v for vs in tho.values() for v in vs]
        am = sum(v < 0 for v in tatca); khong = sum(v == 0 for v in tatca); to = sum(v > 600 for v in tatca)
        g = {h: sum(x) / len(x) for h, vs in tho.items() if (x := [v for v in vs if 0 <= v <= 600 and v != 985])}
        gio = sorted(g)
        # đứng yên: các giờ liền nhau cùng giá trị
        doan = []; dai = 1
        for a, b in zip(gio, gio[1:]):
            if b - a == H and g[a] == g[b]: dai += 1
            else:
                if dai >= 6: doan.append((dai, g[a], a))
                dai = 1
        if dai >= 6: doan.append((dai, g[gio[-1]], gio[-1]))
        mx = max(doan) if doan else (0, float("nan"), None)
        nhay = [abs(g[b] - g[a]) for a, b in zip(gio, gio[1:]) if b - a == H]
        mat = [int((b - a) / H) - 1 for a, b in zip(gio, gio[1:]) if b - a > H]
        print(f"{t['id']:>8} {mau:>11.1f} {am:>5} {khong:>5} {to:>5} |               {len(doan):>4} {mx[0]:>8} {mx[1]:>7.1f} |          {pv(nhay,.99):>5.0f} {pv(nhay,.999):>6.0f} {max(nhay):>5.0f} |      {len(mat):>5} {sum(m>24 for m in mat):>4} {max(mat) if mat else 0:>11}  {t['ten']}")
        ket[t["id"]] = {"dung_yen_6h": len(doan), "dung_yen_dai_nhat": mx[0], "gia_tri_dung_yen": mx[1], "luc": str(mx[2]),
                        "am": am, "bang_0": khong, "tren_600": to, "nhay_p999": pv(nhay, .999), "nhay_max": max(nhay)}
json.dump(ket, open(os.path.join(GOC, "data", "loi_co_san_tram_lan_can.json"), "w"), ensure_ascii=False, indent=1)
