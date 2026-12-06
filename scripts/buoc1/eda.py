"""Bước 1b. Phân tích khám phá trên data/silver/pm25_hourly.parquet.
Ra: hinh/buoc1/*.png và data/silver/eda_so_lieu.json.  Chạy: python3 scripts/buoc1/eda.py"""
import json, math, os, itertools
import numpy as np, pandas as pd
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for _d in ("hinh/buoc1", "data/silver"): os.makedirs(os.path.join(GOC, _d), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
H = f"{GOC}/hinh/buoc1"
g = pd.read_parquet(f"{GOC}/data/silver/pm25_hourly.parquet")
tram = pd.read_csv(f"{GOC}/data/silver/tram.csv").set_index("location_id")
raw = pd.read_parquet(f"{GOC}/data/bronze/pm25_raw.parquet")
g["local"] = g["event_hour"].dt.tz_convert("Asia/Ho_Chi_Minh")
HN, HCM = 7441, 7440
A, B = pd.Timestamp("2024-02-01", tz="UTC"), pd.Timestamp("2025-05-01", tz="UTC")   # giai đoạn đánh giá bất thường
so = {}
wide = g.pivot(index="event_hour", columns="location_id", values="pm25")

def luu(ten):
    plt.tight_layout(); plt.savefig(f"{H}/{ten}.png", dpi=150); plt.close()

# 1. Độ phủ theo tháng -------------------------------------------------------
g["thang"] = g["local"].dt.strftime("%Y-%m")
phu = g.assign(ok=g.status.eq("ok")).groupby(["location_id", "thang"])["ok"].mean().unstack()
for ten, ids, cot in [("01a_do_phu_tram_chinh", [HN, HCM], [c for c in phu.columns if c >= "2016-11" and c <= "2025-04"]),
                      ("01b_do_phu_ha_noi_2024_2026", [i for i in tram[tram.city == "hanoi"].sort_values("dist_km").index if i not in (2539, 1285357)], [c for c in phu.columns if c >= "2024-01"])]:
    m = phu.reindex(index=ids, columns=cot)
    fig, ax = plt.subplots(figsize=(14, 0.32 * len(ids) + 1.6))
    im = ax.imshow(m.values, aspect="auto", cmap="YlGn", vmin=0, vmax=1)
    ax.set_yticks(range(len(ids))); ax.set_yticklabels([f"{i} · {tram.name[i][:28]} ({tram.dist_km[i]} km)" for i in ids], fontsize=8)
    buoc = max(1, len(cot) // 24); ax.set_xticks(range(0, len(cot), buoc)); ax.set_xticklabels(cot[::buoc], rotation=90, fontsize=7)
    plt.colorbar(im, ax=ax, label="tỉ lệ giờ hợp lệ trong tháng"); ax.set_title("Độ phủ theo tháng (ô trắng: trạm chưa/không hoạt động)")
    luu(ten)

# 2. Phân phối ---------------------------------------------------------------
fig, axs = plt.subplots(1, 2, figsize=(12, 4))
for i, ten, c in [(HN, "Hà Nội (7441)", "#c0392b"), (HCM, "TP.HCM (7440)", "#1f77b4")]:
    x = wide[i].dropna()
    axs[0].hist(x, bins=np.arange(0, 400, 5), alpha=0.55, color=c, label=ten, density=True)
    axs[1].hist(np.log1p(x), bins=60, alpha=0.55, color=c, label=ten, density=True)
    q = x.quantile([.05, .25, .5, .75, .95, .99, .999])
    so[f"phan_phoi_{i}"] = {"n": int(len(x)), "mean": round(x.mean(), 1), "std": round(x.std(), 1), "skew": round(x.skew(), 2),
                            "skew_log1p": round(np.log1p(x).skew(), 2), **{f"p{int(k*1000)/10:g}": round(v, 1) for k, v in q.items()},
                            "max": float(x.max()), "gio_tren_15": round((x > 15).mean(), 3), "gio_tren_50": round((x > 50).mean(), 3)}
axs[0].set_title("PM2.5 (µg/m³)"); axs[1].set_title("log(1 + PM2.5)"); axs[0].legend(); axs[1].legend()
luu("02_phan_phoi")

# giá trị thô ngoài khoảng: cơ sở chọn ngưỡng trên
v = raw["value"]
so["gia_tri_tho"] = {"am_khac_-999": int(((v < 0) & (v != -999)).sum()), "-999": int((v == -999).sum()), "985": int((v == 985).sum()),
                     "500_600": int(v.between(500, 600).sum()), "600_1000_khac_985": int((v.between(600, 1000, inclusive="right") & (v != 985)).sum()),
                     "tren_1000": int((v > 1000).sum()),
                     "tram_co_gia_tri_tren_600": raw[(v > 600) & (v != 985)].groupby("location_id").size().to_dict(),
                     "tram_co_500_600": raw[v.between(500, 600)].groupby("location_id").size().to_dict()}

# 3. Chu kỳ ngày, tuần, mùa --------------------------------------------------
fig, axs = plt.subplots(1, 3, figsize=(15, 4))
for i, ten, c in [(HN, "Hà Nội", "#c0392b"), (HCM, "TP.HCM", "#1f77b4")]:
    d = g[(g.location_id == i) & g.pm25.notna()]
    for ax, khoa, nhan in [(axs[0], d.local.dt.hour, "giờ trong ngày (giờ VN)"), (axs[1], d.local.dt.dayofweek, "thứ (0 = thứ Hai)"), (axs[2], d.local.dt.month, "tháng")]:
        s = d.groupby(khoa)["pm25"].median(); lo = d.groupby(khoa)["pm25"].quantile(.25); hi = d.groupby(khoa)["pm25"].quantile(.75)
        ax.plot(s.index, s.values, "-o", color=c, label=ten, ms=3); ax.fill_between(s.index, lo, hi, color=c, alpha=0.15); ax.set_xlabel(nhan)
    so[f"chu_ky_{i}"] = {"gio_cao_nhat": int(d.groupby(d.local.dt.hour).pm25.median().idxmax()), "gio_thap_nhat": int(d.groupby(d.local.dt.hour).pm25.median().idxmin()),
                         "bien_do_ngay": round(float(np.ptp(d.groupby(d.local.dt.hour).pm25.median().values)), 1),
                         "thang_cao_nhat": int(d.groupby(d.local.dt.month).pm25.median().idxmax()), "thang_thap_nhat": int(d.groupby(d.local.dt.month).pm25.median().idxmin()),
                         "trung_vi_theo_thang": {int(k): round(v, 1) for k, v in d.groupby(d.local.dt.month).pm25.median().items()},
                         "bien_do_tuan": round(float(np.ptp(d.groupby(d.local.dt.dayofweek).pm25.median().values)), 1)}
axs[0].set_ylabel("PM2.5 trung vị (dải: tứ phân vị)"); axs[0].legend(); luu("03_chu_ky")

# 4. Tự tương quan: cơ sở chọn lag -------------------------------------------
fig, ax = plt.subplots(figsize=(11, 4)); lags = list(range(1, 193))
for i, ten, c in [(HN, "Hà Nội", "#c0392b"), (HCM, "TP.HCM", "#1f77b4")]:
    s = wide[i]; acf = [s.corr(s.shift(k)) for k in lags]
    ax.plot(lags, acf, color=c, label=ten)
    so[f"acf_{i}"] = {k: round(acf[k - 1], 3) for k in (1, 2, 3, 6, 12, 24, 48, 72, 168)}
for k in (24, 48, 72, 96, 120, 144, 168): ax.axvline(k, color="#bbb", lw=0.6)
ax.set_xlabel("độ trễ (giờ)"); ax.set_ylabel("tự tương quan"); ax.legend(); ax.set_title("Tự tương quan PM2.5 theo giờ"); luu("04_tu_tuong_quan")

# 5. Tương quan giữa trạm theo khoảng cách (Hà Nội, giai đoạn đánh giá) ------
def km(a, b):
    p1, p2 = math.radians(tram.lat[a]), math.radians(tram.lat[b])
    x = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(tram.lon[b] - tram.lon[a]) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(x))
w = wide.loc[A:B - pd.Timedelta(hours=1)]
hn = [i for i in tram[tram.city == "hanoi"].index if w[i].notna().sum() >= 500]
lg = np.log1p(w[hn]); khu_mua = lg - lg.rolling(24 * 7, min_periods=48, center=True).median()   # bỏ nền chậm
cap = []
for a, b in itertools.combinations(hn, 2):
    chung = w[[a, b]].dropna()
    if len(chung) < 500: continue
    cap.append(dict(a=a, b=b, km=km(a, b), n=len(chung), r=chung[a].corr(chung[b]), r_log=lg[a].corr(lg[b]), r_khu=khu_mua[a].corr(khu_mua[b]),
                    mad=float((chung[a] - chung[b]).abs().median()), co_2161306=2161306 in (a, b)))
cap = pd.DataFrame(cap)
fig, axs = plt.subplots(1, 2, figsize=(13, 4.5))
for ax, cot, nhan in [(axs[0], "r_log", "tương quan trên log(1+PM2.5)"), (axs[1], "r_khu", "tương quan sau khi trừ trung vị trượt 7 ngày")]:
    ax.scatter(cap.km[~cap.co_2161306], cap[cot][~cap.co_2161306], s=14, c="#1f77b4", label="cặp trạm")
    ax.scatter(cap.km[cap.co_2161306], cap[cot][cap.co_2161306], s=22, c="#e67e22", marker="s", label="cặp có trạm Minh Khai (2161306)")
    ax.set_xlabel("khoảng cách giữa hai trạm (km)"); ax.set_ylabel(nhan); ax.grid(alpha=.3); ax.legend(fontsize=8)
luu("05_tuong_quan_theo_khoang_cach")
sach = cap[~cap.co_2161306]
so["tuong_quan_khoang_cach"] = {"so_cap": int(len(sach)), "theo_khoang": {
    f"{lo}-{hi} km": {"cap": int(len(x)), "r_log_trung_vi": round(x.r_log.median(), 2), "r_khu_nen_trung_vi": round(x.r_khu.median(), 2), "r_log_min": round(x.r_log.min(), 2), "chenh_tuyet_doi_trung_vi": round(x.mad.median(), 1)}
    for lo, hi in [(0, 5), (5, 10), (10, 20), (20, 30), (30, 80)] if len(x := sach[(sach.km >= lo) & (sach.km < hi)])},
    "cap_co_minh_khai_r_log_trung_vi": round(cap[cap.co_2161306].r_log.median(), 2)}

# số trạm lân cận có giá trị mỗi giờ quanh 7441, theo bán kính
so["so_lan_can_moi_gio_7441"] = {}
co7441 = w[HN].notna()
for R in (5, 10, 15, 25):
    ds = [i for i in hn if i not in (HN, 2161306) and tram.dist_km[i] <= R]
    k = w.loc[co7441, ds].notna().sum(axis=1)
    so["so_lan_can_moi_gio_7441"][f"R={R}km"] = {"so_tram": len(ds), "trung_vi": float(k.median()), "ti_le_gio_co_tu_2": round(float((k >= 2).mean()), 3), "ti_le_gio_co_tu_3": round(float((k >= 3).mean()), 3)}

# 6. Độ dài đoạn thiếu và đoạn đứng yên: cơ sở chọn g, k ---------------------
def doan(mask):
    """độ dài các đoạn True liên tiếp"""
    m = mask.values.astype(int); d = np.diff(np.concatenate([[0], m, [0]]))
    return np.flatnonzero(d == -1) - np.flatnonzero(d == 1)
fig, axs = plt.subplots(1, 2, figsize=(13, 4))
for nhom, ids, c in [("7441", [HN], "#c0392b"), ("7440", [HCM], "#1f77b4"), ("mạng Hà Nội 02/2024–04/2025", [i for i in hn if i not in (HN, 2161306)], "#2e7d32")]:
    thieu, yen = [], []
    for i in ids:
        s = (w[i] if "mạng" in nhom else wide[i]); s = s.loc[s.first_valid_index():s.last_valid_index()]
        thieu += list(doan(s.isna()))
        lien = s.notna() & s.shift().notna() & (s == s.shift())
        yen += [n + 1 for n in doan(lien)]
    thieu, yen = np.array(thieu), np.array(yen)
    so[f"doan_thieu_{nhom}"] = {"so_doan": int(len(thieu)), "1h": round(float((thieu == 1).mean()), 3), "<=3h": round(float((thieu <= 3).mean()), 3), "<=6h": round(float((thieu <= 6).mean()), 3), "<=24h": round(float((thieu <= 24).mean()), 3), "max": int(thieu.max())}
    so[f"dung_yen_{nhom}"] = {f">={k}h": int((yen >= k).sum()) for k in (2, 3, 4, 5, 6, 8, 12)} | {"max": int(yen.max()) if len(yen) else 0}
    axs[0].hist(np.clip(thieu, 1, 200), bins=np.logspace(0, np.log10(200), 30), histtype="step", lw=1.6, color=c, label=nhom)
    axs[1].hist(np.clip(yen, 2, 50), bins=np.arange(1.5, 51.5), histtype="step", lw=1.6, color=c, label=nhom)
axs[0].set_xscale("log"); axs[0].set_yscale("log"); axs[0].set_xlabel("độ dài đoạn thiếu (giờ, cắt ở 200)"); axs[0].set_ylabel("số đoạn"); axs[0].legend(fontsize=8)
axs[1].set_yscale("log"); axs[1].set_xlabel("độ dài đoạn cùng một giá trị (giờ, cắt ở 50)"); axs[1].legend(fontsize=8)
luu("06_doan_thieu_va_dung_yen")

# 7. Bước nhảy lớn ở trạm Hà Nội: lỗi hay ô nhiễm thật? ----------------------
sk = []
nb = [i for i in hn if i != 2161306]
for i in nb:
    s = w[i]; d = s.diff()
    for t in d[d.abs() >= 150].index:
        khac = [j for j in nb if j != i and km(i, j) <= 25]
        truoc, sau = w.loc[t - pd.Timedelta(hours=1), khac], w.loc[t, khac]
        chung = (sau - truoc).dropna()
        sk.append(dict(tram=int(i), ten=tram.name[i], luc=str(t.tz_convert("Asia/Ho_Chi_Minh"))[:16], truoc=round(s[t - pd.Timedelta(hours=1)], 1), sau=round(s[t], 1),
                       so_lan_can=int(len(chung)), lan_can_doi_trung_vi=None if chung.empty else round(float(chung.median()), 1),
                       lan_can_trung_vi_luc_do=None if sau.dropna().empty else round(float(sau.median()), 1)))
sk = pd.DataFrame(sk); so["buoc_nhay_tu_150"] = sk.to_dict("records")
if len(sk):
    chon = sk.reindex(sk.assign(d=(sk.sau - sk.truoc).abs()).sort_values("d", ascending=False).drop_duplicates("tram").index)[:6]
    fig, axs = plt.subplots(2, 3, figsize=(15, 6.5)); axs = axs.ravel()
    for ax, (_, r) in zip(axs, chon.iterrows()):
        t = pd.Timestamp(r.luc, tz="Asia/Ho_Chi_Minh").tz_convert("UTC"); cua = w.loc[t - pd.Timedelta(hours=36):t + pd.Timedelta(hours=36)]
        khac = [j for j in nb if j != r.tram and km(r.tram, j) <= 25]
        x = cua.index.tz_convert("Asia/Ho_Chi_Minh")
        ax.plot(x, cua[khac], color="#bbb", lw=0.7); ax.plot(x, cua[khac].median(axis=1), color="#333", lw=1.4, label="trung vị lân cận ≤ 25 km")
        ax.plot(x, cua[r.tram], color="#c0392b", lw=1.6, marker=".", label=f"{r.tram}")
        ax.set_title(f"{r.ten[:26]} · {r.luc}", fontsize=9); ax.tick_params(axis="x", labelrotation=30, labelsize=7); ax.legend(fontsize=7)
    luu("07_buoc_nhay_lon")

# 8. Một đợt ô nhiễm thật: nhiều trạm cùng tăng ------------------------------
tb = w[nb].median(axis=1); dinh = tb.rolling(24).mean().idxmax()
cua = w.loc[dinh - pd.Timedelta(days=6):dinh + pd.Timedelta(days=3), nb]
fig, ax = plt.subplots(figsize=(12, 4)); x = cua.index.tz_convert("Asia/Ho_Chi_Minh")
ax.plot(x, cua, color="#bbb", lw=0.7); ax.plot(x, cua[HN], color="#c0392b", lw=1.5, label="7441"); ax.plot(x, cua.median(axis=1), color="#222", lw=1.5, label="trung vị các trạm")
ax.set_ylabel("PM2.5 (µg/m³)"); ax.legend(); ax.set_title("Đợt ô nhiễm nặng nhất trong giai đoạn đánh giá: các trạm Hà Nội cùng tăng"); luu("08_dot_o_nhiem")
so["dot_o_nhiem_nang_nhat"] = {"dinh_tb_24h": str(dinh.tz_convert("Asia/Ho_Chi_Minh"))[:16], "trung_vi_cac_tram_tb_24h": round(float(tb.rolling(24).mean().max()), 1),
                               "so_tram_co_du_lieu": int(cua.loc[dinh].notna().sum())}

# 9. Chia tập theo thời gian cho dự báo --------------------------------------
chia = {"train": ("2017-01-01", "2019-12-31"), "validation": ("2020-01-01", "2020-12-31"), "test": ("2021-01-01", "2021-12-31")}
so["chia_tap"] = {}
for i in (HN, HCM):
    s = wide[i].tz_convert("Asia/Ho_Chi_Minh")
    so["chia_tap"][i] = {k: {"gio_hop_le": int(s.loc[a:b].notna().sum()), "do_phu": round(float(s.loc[a:b].notna().mean()), 3),
                             "du_lag_va_dich_24h": int((s.notna() & s.shift(1).notna() & s.shift(24).notna() & s.shift(-24).notna()).loc[a:b].sum())} for k, (a, b) in chia.items()}
s = wide[HN].tz_convert("Asia/Ho_Chi_Minh")
so["chia_tap"]["7441_them_2022_2025"] = {y: int(s.loc[str(y)].notna().sum()) for y in (2022, 2023, 2024, 2025)}

json.dump(so, open(f"{GOC}/data/silver/eda_so_lieu.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
print(json.dumps({k: v for k, v in so.items() if k != "buoc_nhay_tu_150"}, ensure_ascii=False, indent=1, default=str))
print(sk.to_string(index=False))
