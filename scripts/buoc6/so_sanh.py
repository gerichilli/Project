"""Bước 6: kiểm tra dự báo trong luồng.  Dùng: python3 scripts/buoc6/so_sanh.py [data/stream_out/b6]

A. Trong luồng so với ngoại tuyến TRÊN CÙNG KHO: đọc cả kho {run}/final một lượt bằng pandas, tính đặc trưng một lần cho toàn bộ,
   chạy lại hai mô hình, so từng dự báo với cái job 3 đã ghi theo từng micro-batch.
B. Trong luồng so với dự báo bước 5 (du_bao_test.parquet: trạm Đại sứ quán, năm 2024, đặc trưng tính từ toàn bộ lịch sử 2016→).
C. Sai số của hai mô hình trong luồng so với persistence, tách 2024 và 2025.
D. Thời gian xử lý mỗi micro-batch.
"""
import glob, json, os, sys
import numpy as np, pandas as pd, lightgbm as lgb
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, f"{GOC}/streaming"); import dac_trung as D
RUN = sys.argv[1] if len(sys.argv) > 1 else "data/stream_out/b6"; RUN = RUN if os.path.isabs(RUN) else f"{GOC}/{RUN}"
KHOA = ["sensor_id", "event_hour"]; H = D.MOC; KQ = {}

kho = pd.read_parquet(f"{RUN}/final"); db = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(f"{RUN}/forecast/batch-*.parquet"))], ignore_index=True)
MH = {t: json.load(open(f"{GOC}/models/{t}/meta.json")) for t in sorted(db.mo_hinh.unique())}
KQ["kho"] = {"dong": len(kho), "co_gia_tri": int(kho.x.notna().sum()), "cam_bien": int(kho.sensor_id.nunique()), "tu": str(kho.event_hour.min()), "den": str(kho.event_hour.max()),
             "khoa_trung": int(kho.duplicated(KHOA).sum())}
KQ["du_bao"] = {"dong": len(db), "mo_hinh": list(MH), "khoa_trung": int(db.duplicated(KHOA + ["mo_hinh"]).sum()), "so_batch": int(db.batch_id.nunique())}

# ---------- A ----------
MA = {int(k): v for k, v in MH["dai_su_quan"]["ma_cam_bien"].items()} if "dai_su_quan" in MH else {}
ls = kho[["sensor_id", "city", "event_hour", "x"]].assign(co=(kho.c & kho.x.notna()).values)
F = D.tao_dac_trung(ls, MA, tu=kho.event_hour.min() - pd.Timedelta(hours=199)); F = F[F.x0.notna()]
KQ["A_cung_kho"] = {}
for ten, meta in MH.items():
    ref = F[KHOA].copy()
    for h in H: ref["r_%d" % h] = lgb.Booster(model_file=f"{GOC}/models/{ten}/lgbm_h{h}.txt").predict(F[meta["dac_trung"]].values.astype(float))
    s = db[db.mo_hinh == ten]; m = ref.merge(s, on=KHOA, how="outer", indicator=True)
    ca = m[m._merge == "both"]; r = {"ngoai_tuyen": len(ref), "trong_luong": len(s), "khop_khoa": len(ca), "chi_ngoai_tuyen": int((m._merge == "left_only").sum()), "chi_trong_luong": int((m._merge == "right_only").sum())}
    for h in H:
        d = (ca["p_%d" % h] - ca["r_%d" % h]).abs(); r["h%d" % h] = {"lech_lon_nhat": float(d.max()), "so_lech_tren_1e-6": int((d > 1e-6).sum())}
    r["DAT"] = r["khop_khoa"] == len(ref) == len(s) > 0 and all(r["h%d" % h]["so_lech_tren_1e-6"] == 0 for h in H)
    KQ["A_cung_kho"][ten] = r; print("A", ten, r)

# ---------- B ----------
b5 = pd.read_parquet(f"{GOC}/data/forecast/du_bao_test.parquet"); b5 = b5[b5.city == "hanoi"]
s = db[db.mo_hinh == "dai_su_quan"].merge(b5, on=KHOA, suffixes=("", "_b5"))
s["gio_tu_dau"] = (s.event_hour - kho.event_hour.min()) / pd.Timedelta(hours=1)
KQ["B_so_buoc5"] = {"khop_khoa": len(s), "x0_khac": int((~np.isclose(s.x0, s.x0_b5)).sum())}
for ten, m in (("200_gio_dau", s.gio_tu_dau < 200), ("tu_gio_200", s.gio_tu_dau >= 200)):
    d = s[m]; r = {"n": len(d)}
    for h in H:
        e = (d["p_%d" % h] - d["p_%d_b5" % h]).abs(); r["h%d" % h] = {"trung_khop": int((e <= 1e-6).sum()), "lech_tren_0.5": int((e > 0.5).sum()), "lech_lon_nhat": round(float(e.max()), 3) if len(e) else None}
    KQ["B_so_buoc5"][ten] = r; print("B", ten, r)
# nguyên nhân lệch sau giờ 200: cờ bất thường của luồng (chỉ thấy dữ liệu từ 02/2024) khác cờ tính trên toàn bộ lịch sử?
g = pd.read_parquet(f"{GOC}/data/forecast/gio.parquet"); g["co5"] = g.co & g.x_sach.notna()
k = kho.assign(co6=(kho.c & kho.x.notna()).values).merge(g[KHOA + ["x_sach", "co5"]], on=KHOA, how="left")
KQ["B_so_buoc5"]["kho_so_voi_batch"] = {"x_khac": int((k.x.notna() & k.x_sach.notna() & ~np.isclose(k.x, k.x_sach)).sum()), "chi_mot_ben_co_x": int((k.x.notna() != k.x_sach.notna()).sum()),
                                         "co_khac": int((k.co6 != k.co5).sum()), "co_khac_tram_7441": int(((k.co6 != k.co5) & (k.location_id == 7441)).sum())}
print("B kho", KQ["B_so_buoc5"]["kho_so_voi_batch"])

# ---------- C ----------
X = kho.set_index(KHOA).x; loc = kho.drop_duplicates("sensor_id").set_index("sensor_id").location_id
db["location_id"] = db.sensor_id.map(loc); KQ["C_sai_so"] = {}


def ss(y, p):
    e = (y - p).dropna(); return {"n": len(e), "MAE": round(float(e.abs().mean()), 3), "RMSE": round(float(np.sqrt((e ** 2).mean())), 3)}


for h in H:
    db["t_%d" % h] = X.reindex(pd.MultiIndex.from_arrays([db.sensor_id, db.event_hour + pd.Timedelta(hours=h)])).values
for ky, (a, b) in {"2024 (02–12)": ("2024-02-01", "2025-01-01"), "2025 (01–04)": ("2025-01-01", "2025-05-01")}.items():
    for nhom, loc_m in {"tram_dai_su_quan": db.location_id == 7441, "moi_cam_bien_tru_tram_hong": db.location_id != 2161306}.items():
        for h in H:
            den = db.event_hour + pd.Timedelta(hours=h); m = (db.event_hour >= a) & (den < b) & loc_m & db["t_%d" % h].notna(); r = {}
            for ten in MH:
                d = db[m & (db.mo_hinh == ten)]; r["persistence"] = ss(d["t_%d" % h], d.x0); r[ten] = ss(d["t_%d" % h], d["p_%d" % h])
                r[ten]["skill_rmse"] = round(1 - r[ten]["RMSE"] / r["persistence"]["RMSE"], 4)
            KQ["C_sai_so"]["%s|%s|h%d" % (ky, nhom, h)] = r
            print("C", ky, nhom, h, r["persistence"]["n"], r["persistence"]["RMSE"], {t: (r[t]["RMSE"], r[t]["skill_rmse"]) for t in MH})

# ---------- D ----------
tg = pd.DataFrame([json.loads(l) for l in open(f"{RUN}/thoi_gian_job3.jsonl")])
KQ["D_thoi_gian"] = {"so_batch": len(tg), "gio_moi_moi_batch_trung_vi": float(tg.gio_moi.median()), "dong_lich_su_trung_vi": float(tg.dong_lich_su.median()),
                     **{c: {"trung_vi": round(float(tg[c].median()), 3), "p95": round(float(tg[c].quantile(.95)), 3), "tong": round(float(tg[c].sum()), 1)} for c in ("s_doc", "s_dac_trung", "s_mo_hinh_ghi", "s_tong")},
                     "du_bao_moi_giay": round(float(tg.du_bao.sum() * len(MH) / tg.s_tong.sum()), 1)}
print("D", KQ["D_thoi_gian"])
json.dump(KQ, open(f"{RUN}/so_sanh.json", "w"), ensure_ascii=False, indent=1, default=str)
