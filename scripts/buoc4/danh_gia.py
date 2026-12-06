"""Bước 4: chấm P/R/F1 trên đầu ra streaming ({run}/final) theo từng lớp, từng loại lỗi, mức điểm và mức sự kiện.
Chạy: python3 scripts/buoc4/danh_gia.py data/stream_out/b4
Ra:   {run}/danh_gia.json, hinh/buoc4/recall_theo_loai.png"""
import json, os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import phat_hien_batch as B, do_tham_so as T

run = sys.argv[1]; ts = json.load(open(f"{B.GOC}/streaming/tham_so_bat_thuong.json"))
sc = pd.read_parquet(f"{run}/final"); sc["event_hour"] = pd.to_datetime(sc["event_hour"]).dt.tz_localize(None)
_, goc = T.nap(); nen = B.luoi_gio(goc, ts); kq = {"tham_so": ts}
for tap in ("val", "test"):
    kq[tap] = {}
    for bo in (True, False):
        d, sk = B.chuan_bi_cham(sc, nen, tap, ts, bo_buoc_nhay_co_san=bo)
        kq[tap]["bo_buoc_nhay_co_san" if bo else "giu_buoc_nhay_co_san"] = {c: B.cham_diem(d, sk, c) for c in "abc"}
    d, sk = B.chuan_bi_cham(sc, nen, tap, ts)
    c = d[d.cham]
    kq[tap]["so_gio_cham"] = int(len(c)); kq[tap]["so_gio_duong"] = int(c.duong.sum()); kq[tap]["so_gio_bi_loai_khoi_cham"] = int((~d.cham).sum())
    kq[tap]["lop3_tren_gio_bi_gan_co"] = c[c.b].lop3.value_counts().to_dict()
    kq[tap]["lop3_theo_nhan"] = {l or "binh_thuong": c[(c.loai == l) & c.b].lop3.value_counts().to_dict() for l in ["", "dien_rong"] + B.LOI}
    # sự kiện diện rộng: bao nhiêu sự kiện bị báo nhầm ít nhất một giờ, có và không có lớp 3
    dr = c[c.loai == "dien_rong"]
    kq[tap]["su_kien_dien_rong_bi_bao_nham"] = {"tong": int(dr.event_id.nunique()), "khong_lop3": int(dr[dr.b].event_id.nunique()), "co_lop3": int(dr[dr.c].event_id.nunique()),
                                               "gio_cam_bien_khong_lop3": int(dr.b.sum()), "gio_cam_bien_co_lop3": int(dr.c.sum())}
    fp = c[c.b & ~c.duong]; f2 = fp[fp.loai == ""]; ev = sk[sk.loai.isin(B.LOI)]
    m = f2.merge(ev[["sensor_id", "ket_thuc"]], on="sensor_id"); m = m[(m.event_hour >= m.ket_thuc) & (m.event_hour < m.ket_thuc + pd.Timedelta(hours=6))]
    kq[tap]["bao_nham_lop_b"] = {"tong_gio": int(len(fp)), "trong_su_kien_dien_rong": int((fp.loai == "dien_rong").sum()), "gio_binh_thuong": int(len(f2)),
                                 "trong_do_6_gio_ngay_sau_mot_loi_da_chen": int(m.drop_duplicates(["sensor_id", "event_hour"]).shape[0]),
                                 "theo_co": {f: int(fp[f].sum()) for f in ["mat_tin_hieu", "dung_yen", "nhay_vot", "z_cao", "bien_thien_cao"]}}
    kq[tap]["co_nao_bat_theo_loai_%"] = {l: {f: round(100 * float(c.loc[c.loai == l, f].mean()), 1) for f in ["mat_tin_hieu", "dung_yen", "nhay_vot", "z_cao", "bien_thien_cao"]} for l in B.LOI}
# 21 bước nhảy có sẵn và trạm hỏng thật
nhay = json.load(open(f"{B.GOC}/data/silver/eda_so_lieu.json"))["buoc_nhay_tu_150"]; l2s = sc.drop_duplicates("location_id").set_index("location_id").sensor_id.to_dict()
r = [sc[(sc.sensor_id == l2s.get(b["tram"])) & (sc.event_hour == B.gio_utc(b["luc"]))] for b in nhay]; r = pd.concat(r)
kq["buoc_nhay_co_san"] = {"tong": len(nhay), "co_dong": len(r), "bi_gan_co_b": int(r.b.sum()), "lop3": r.lop3.value_counts().to_dict()}
mk = sc[sc.location_id.isin(ts["tram_hong"])]
kq["tram_hong_that_Minh_Khai"] = {"so_gio": len(mk), "gio_bi_gan_co": int(mk.b.sum()), "ty_le_%": round(100 * float(mk.b.mean()), 1),
                                  "theo_co": {f: int(mk[f].sum()) for f in ["ngoai_khoang", "mat_tin_hieu", "dung_yen", "nhay_vot", "z_cao", "bien_thien_cao"]}}
kh = sc[~sc.location_id.isin(ts["tram_hong"])]; kq["ty_le_gan_co_cac_tram_khac_%"] = round(100 * float(kh.b.mean()), 1)
json.dump(kq, open(f"{run}/danh_gia.json", "w"), ensure_ascii=False, indent=1, default=str)

import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
os.makedirs(f"{B.GOC}/hinh/buoc4", exist_ok=True)
t = kq["test"]["bo_buoc_nhay_co_san"]; ten = {"nhay_vot": "Nhảy vọt", "dung_yen": "Đứng yên", "mat_tin_hieu": "Mất tín hiệu", "troi_dan": "Trôi dần", "nhieu_lon": "Nhiễu lớn"}
fig, ax = plt.subplots(1, 2, figsize=(11, 4), sharey=True); w = 0.27; mau = {"a": "#8c8c8c", "b": "#2b6cb0", "c": "#c05621"}; nh = {"a": "Chỉ luật", "b": "Luật + z-score", "c": "Đủ ba lớp"}
for k, (muc, tieu_de) in enumerate([("recall_su_kien_theo_loai", "Mức sự kiện"), ("recall_diem_theo_loai", "Mức điểm (giờ-cảm biến)")]):
    for i, c in enumerate("abc"):
        ax[k].bar(np.arange(5) + (i - 1) * w, [t[c][muc][l] for l in B.LOI], w, label=nh[c], color=mau[c])
    ax[k].set_xticks(np.arange(5)); ax[k].set_xticklabels([ten[l] for l in B.LOI]); ax[k].set_title(f"Recall theo loại lỗi, tập test — {tieu_de}"); ax[k].set_ylim(0, 1.05); ax[k].grid(axis="y", alpha=.3)
ax[0].set_ylabel("Recall"); ax[0].legend(frameon=False); plt.tight_layout(); plt.savefig(f"{B.GOC}/hinh/buoc4/recall_theo_loai.png", dpi=150)

for tap in ("val", "test"):
    print("==", tap, {k: kq[tap][k] for k in ("so_gio_cham", "so_gio_duong", "so_gio_bi_loai_khoi_cham")})
    for cach in ("bo_buoc_nhay_co_san", "giu_buoc_nhay_co_san"):
        for c in "abc":
            x = kq[tap][cach][c]; print(cach[:3], c, "điểm", x["diem"], "| sự kiện", x["su_kien"], "| nhầm diện rộng", x["bao_nham_trong_dien_rong"])
    x = kq[tap]["bo_buoc_nhay_co_san"]
    for c in "abc": print("  ", c, "recall điểm", x[c]["recall_diem_theo_loai"], "sự kiện", x[c]["recall_su_kien_theo_loai"])
    for k in ("bao_nham_lop_b", "lop3_tren_gio_bi_gan_co", "lop3_theo_nhan", "su_kien_dien_rong_bi_bao_nham", "co_nao_bat_theo_loai_%"): print("  ", k, kq[tap][k])
for k in ("buoc_nhay_co_san", "tram_hong_that_Minh_Khai", "ty_le_gan_co_cac_tram_khac_%"): print(k, kq[k])
