"""Bước 5: dự báo PM2.5 ngoại tuyến +1h/+6h/+24h. Baseline persistence → LightGBM → kiểm tra rò rỉ → bóc tách.

Chạy:  python3 scripts/buoc5/chuan_bi.py && python3 scripts/buoc5/du_bao.py
Ra:    data/forecast/ket_qua.json, models/lgbm_h{1,6,24}.txt + models/meta.json, hinh/buoc5/*.png

Chia tập theo thời gian (không xáo trộn), theo dàn ý 4.7:
  TP.HCM (trạm 7440): train 2017–2019, val 2020, test 2021;  Hà Nội (trạm 7441): train 2017–2021, val 2023, test 2024.
Một dòng (cảm biến, t, mốc h) thuộc tập nào thì cả t lẫn t+h phải nằm trong tập đó.
"Sự thật" để chấm luôn là giá trị đã qua luật làm sạch bước 3 (x_sach), bất kể mô hình học trên phiên bản dữ liệu nào.
"""
import json, os, sys, time
import numpy as np, pandas as pd, lightgbm as lgb
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for _d in ("data/forecast", "models", "hinh/buoc5"): os.makedirs(os.path.join(GOC, _d), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
sys.path.insert(0, f"{GOC}/streaming")
import dac_trung as D

SEED = 42
G = pd.read_parquet(f"{GOC}/data/forecast/gio.parquet").sort_values(["sensor_id", "event_hour"]).reset_index(drop=True)
CHINH = {int(G[G.location_id == 7441].sensor_id.iloc[0]): 0, int(G[G.location_id == 7440].sensor_id.iloc[0]): 1}   # mã cảm biến cố định
TRAM_HONG = set(G[G.location_id == 2161306].sensor_id)
KHOA = ["sensor_id", "event_hour"]
SACH = G.set_index(KHOA).x_sach; CO = (G.co & G.x_sach.notna()).set_axis(pd.MultiIndex.from_frame(G[KHOA]))
NAM = {"hanoi": {"train": range(2017, 2022), "val": [2023], "test": [2024]}, "hcmc": {"train": range(2017, 2020), "val": [2020], "test": [2021]}}


def tra(s, cam_bien, gio):
    return s.reindex(pd.MultiIndex.from_arrays([cam_bien, gio])).values


def tap_cua(city, gio):
    nam = gio.dt.year.values; ra = np.full(len(gio), "", dtype=object)
    for c, m in NAM.items():
        for ten, ds in m.items(): ra[(city.values == c) & np.isin(nam, list(ds))] = ten
    return ra


def dung_bang(pb):
    """pb: tho | sach | sach_co (thêm cờ bất thường làm đặc trưng) | sach_loc (bỏ luôn giá trị của giờ bị cờ)"""
    d = G[["sensor_id", "city", "event_hour"]].copy()
    d["x"] = {"tho": G.x_tho, "sach": G.x_sach, "sach_co": G.x_sach, "sach_loc": G.x_sach.where(~G.co)}[pb]
    if pb in ("sach_co", "sach_loc"): d["co"] = (G.co & G.x_sach.notna()).values
    F = D.tao_dac_trung(d, CHINH); X = F.set_index(KHOA).x
    F["sach0"] = tra(SACH, F.sensor_id, F.event_hour); F["co0"] = tra(CO, F.sensor_id, F.event_hour) == True
    t0 = tap_cua(F.city, F.event_hour)
    for h in D.MOC:
        den = F.event_hour + pd.Timedelta(hours=h)
        F["y_%d" % h] = tra(X, F.sensor_id, den)                     # mục tiêu để HỌC: theo phiên bản dữ liệu
        F["t_%d" % h] = tra(SACH, F.sensor_id, den)                  # sự thật để CHẤM
        F["tco_%d" % h] = tra(CO, F.sensor_id, den) == True
        F["tap_%d" % h] = np.where(t0 == tap_cua(F.city, den), t0, "")
        F["mua24_%d" % h] = tra(SACH, F.sensor_id, den - pd.Timedelta(hours=24))
        F["mua168_%d" % h] = tra(SACH, F.sensor_id, den - pd.Timedelta(hours=168))
    F["chinh"] = F.sensor_id.isin(list(CHINH))
    return F


def sai_so(y, p):
    e = np.asarray(y, float) - np.asarray(p, float); e = e[~np.isnan(e)]
    return {"n": int(len(e)), "MAE": round(float(np.abs(e).mean()), 3), "RMSE": round(float(np.sqrt((e ** 2).mean())), 3)} if len(e) else {"n": 0}


def hoc(Xtr, ytr, cot, ts, so_cay=None, Xva=None, yva=None):
    p = dict(objective="regression", learning_rate=0.03, subsample=0.8, subsample_freq=1, colsample_bytree=0.8, reg_lambda=1.0,
             random_state=SEED, n_jobs=4, verbose=-1, **ts)
    cat = [c for c in D.PHAN_LOAI if c in cot]
    if so_cay is None:
        m = lgb.LGBMRegressor(n_estimators=4000, **p).fit(Xtr[cot], ytr, eval_set=[(Xva[cot], yva)], eval_metric="rmse", categorical_feature=cat,
                                                           callbacks=[lgb.early_stopping(100, verbose=False)])
        return m, int(m.best_iteration_), float(m.best_score_["valid_0"]["rmse"])
    return lgb.LGBMRegressor(n_estimators=so_cay, **p).fit(Xtr[cot], ytr, categorical_feature=cat), so_cay, None


def hang(F, h, tap, them=None):
    m = (F["tap_%d" % h] == tap) & F.chinh & F.x0.notna()
    return m if them is None else m & them


KQ = {"chia_tap": {c: {k: [min(v), max(v)] for k, v in m.items()} for c, m in NAM.items()}, "dac_trung": D.NHOM}
t_bd = time.time()
B = {pb: dung_bang(pb) for pb in ("tho", "sach", "sach_co", "sach_loc")}
F = B["sach_co"]                                                      # phiên bản chính
print("dựng đặc trưng xong %.0fs; số đặc trưng %d" % (time.time() - t_bd, len(D.TAT_CA)))

# ---------- 1. baseline ----------
KQ["baseline"] = {}
for h in D.MOC:
    for c in NAM:
        m = hang(F, h, "test", (F.city == c) & F["t_%d" % h].notna()); d = F[m]
        KQ["baseline"]["%s_h%d" % (c, h)] = {"persistence": sai_so(d["t_%d" % h], d.x0), "mua_24h": sai_so(d["t_%d" % h], d["mua24_%d" % h]),
                                             "mua_168h": sai_so(d["t_%d" % h], d["mua168_%d" % h]),
                                             "trung_binh_24h": sai_so(d["t_%d" % h], d.roll_mean_24)}
print(json.dumps(KQ["baseline"], indent=0))

# ---------- 2. LightGBM: dò tham số trên val, học lại trên train+val, chấm trên test ----------
LUOI = [dict(num_leaves=nl, min_child_samples=mc) for nl in (15, 31, 63) for mc in (50, 200)]
KQ["do_tham_so"] = {}; TOT = {}; MH = {}


def hoc_va_cham(Fb, h, cot, ts, so_cay, xao=False, ghi=None):
    """học trên train+val của bảng Fb (mục tiêu y_h của chính bảng đó), trả mô hình + dự báo cho mọi dòng của Fb"""
    m = hang(Fb, h, "train") | hang(Fb, h, "val"); d = Fb[m & Fb["y_%d" % h].notna()]
    y = d["y_%d" % h].values
    if xao: y = np.random.RandomState(SEED).permutation(y)
    mh, _, _ = hoc(d, y, cot, ts, so_cay=so_cay)
    return mh, mh.predict(Fb[cot])


for h in D.MOC:
    tr = F[hang(F, h, "train") & F["y_%d" % h].notna()]; va = F[hang(F, h, "val") & F["y_%d" % h].notna()]
    thu = []
    for ts in LUOI:
        _, it, rm = hoc(tr, tr["y_%d" % h], D.TAT_CA, ts, Xva=va, yva=va["y_%d" % h]); thu.append({**ts, "so_cay": it, "rmse_val": round(rm, 3)})
    tot = min(thu, key=lambda r: r["rmse_val"]); KQ["do_tham_so"]["h%d" % h] = {"thu": thu, "chon": tot, "n_train": len(tr), "n_val": len(va),
                                                                                 "rmse_val_persistence": sai_so(va["y_%d" % h], va.x0)["RMSE"]}
    TOT[h] = (dict(num_leaves=tot["num_leaves"], min_child_samples=tot["min_child_samples"]), int(tot["so_cay"] * (len(tr) + len(va)) / len(tr)))
    MH[h], F["p_%d" % h] = hoc_va_cham(F, h, D.TAT_CA, *TOT[h])
    print("h=%d chọn %s; val RMSE %.3f (persistence %.3f)" % (h, tot, tot["rmse_val"], KQ["do_tham_so"]["h%d" % h]["rmse_val_persistence"]))

KQ["test"] = {}
for h in D.MOC:
    for c in list(NAM) + ["ca_hai"]:
        m = hang(F, h, "test", F["t_%d" % h].notna()) & ((F.city == c) | (c == "ca_hai")); d = F[m]; t = d["t_%d" % h]
        r = {"persistence": sai_so(t, d.x0), "lightgbm": sai_so(t, d["p_%d" % h])}
        r["skill_rmse"] = round(1 - r["lightgbm"]["RMSE"] / r["persistence"]["RMSE"], 4); r["skill_mae"] = round(1 - r["lightgbm"]["MAE"] / r["persistence"]["MAE"], 4)
        # khoảng tin cậy bootstrap theo khối 7 ngày cho skill RMSE
        blk = (d.event_hour.dt.dayofyear // 7).values; ep = (t.values - d.x0.values) ** 2; em = (t.values - d["p_%d" % h].values) ** 2
        rs = np.random.RandomState(SEED); ks = np.unique(blk); idx = {k: np.where(blk == k)[0] for k in ks}; sk = []
        for _ in range(500):
            ii = np.concatenate([idx[k] for k in rs.choice(ks, len(ks))]); sk.append(1 - np.sqrt(em[ii].mean() / ep[ii].mean()))
        r["skill_rmse_ci95"] = [round(float(np.percentile(sk, 2.5)), 4), round(float(np.percentile(sk, 97.5)), 4)]
        KQ["test"]["%s_h%d" % (c, h)] = r
        print(c, h, r)
    imp = pd.Series(MH[h].booster_.feature_importance("gain"), index=D.TAT_CA); imp = (imp / imp.sum()).sort_values(ascending=False)
    KQ.setdefault("do_quan_trong", {})["h%d" % h] = {k: round(float(v), 4) for k, v in imp.head(10).items()}

# ---------- 3. kiểm tra rò rỉ ----------
# 3a. cắt tương lai: đặc trưng tại (s, t) tính lại từ dữ liệu đã XOÁ mọi giờ > t phải trùng với đặc trưng tính trên toàn bộ dữ liệu.
#     Làm hai kiểu: (i) giữ toàn bộ quá khứ ≤ t — chỉ kiểm tra "không nhìn tương lai"; (ii) chỉ giữ 200 giờ gần nhất — thêm kiểm tra
#     "200 giờ lịch sử là đủ", là điều bước 6 cần khi phục vụ trong luồng.
rs = np.random.RandomState(SEED); ung = F[F.x0.notna() & (F.event_hour >= pd.Timestamp("2024-03-01")) & (F.city == "hanoi")]
mau = ung.iloc[rs.choice(len(ung), 60, replace=False)]; nguon = G[["sensor_id", "city", "event_hour"]].assign(x=G.x_sach, co=(G.co & G.x_sach.notna()).values)
KQ["ro_ri"] = {}
for ten, gio_giu in (("cat_tuong_lai_du_qua_khu", None), ("cat_tuong_lai_200_gio", 200)):
    lech = 0; so_o = 0; cot_lech = {}
    for r in mau.itertuples():
        cat = nguon[(nguon.event_hour <= r.event_hour) & (nguon.city == r.city)]; tu = None
        if gio_giu: tu = r.event_hour - pd.Timedelta(hours=gio_giu - 1); cat = cat[cat.event_hour >= tu]
        f2 = D.tao_dac_trung(cat, CHINH, tu=tu); f2 = f2[(f2.sensor_id == r.sensor_id) & (f2.event_hour == r.event_hour)].iloc[0]
        for c in D.TAT_CA:
            a, b = float(getattr(r, c)), float(f2[c]); so_o += 1
            if not (a == b or (np.isnan(a) and np.isnan(b))): lech += 1; cot_lech[c] = cot_lech.get(c, 0) + 1
    KQ["ro_ri"][ten] = {"so_dong": len(mau), "so_o": so_o, "o_lech": lech, "cot_lech": cot_lech}
    print(ten, KQ["ro_ri"][ten])
# 3b. xáo nhãn: học lại với mục tiêu bị hoán vị ngẫu nhiên → không được hơn baseline
KQ["ro_ri"]["xao_nhan"] = {}
for h in D.MOC:
    _, p = hoc_va_cham(F, h, D.TAT_CA, *TOT[h], xao=True)
    m = hang(F, h, "test", F["t_%d" % h].notna()); t = F.loc[m, "t_%d" % h]
    r = {"lightgbm_xao": sai_so(t, p[m.values]), "persistence": sai_so(t, F.loc[m, "x0"]), "du_bao_hang_so": sai_so(t, np.full(m.sum(), F.loc[hang(F, h, "train"), "y_%d" % h].mean()))}
    r["skill_rmse"] = round(1 - r["lightgbm_xao"]["RMSE"] / r["persistence"]["RMSE"], 4); KQ["ro_ri"]["xao_nhan"]["h%d" % h] = r
    print("xáo nhãn h=%d" % h, r)
# 3c. mục tiêu lệch: đặc trưng không được chứa chính mục tiêu → tương quan lớn nhất giữa một đặc trưng và y_h phải < 1
KQ["ro_ri"]["tuong_quan_lon_nhat"] = {}
for h in D.MOC:
    d = F[hang(F, h, "train") & F["y_%d" % h].notna()]; c = d[D.TAT_CA].corrwith(d["y_%d" % h]).abs().sort_values(ascending=False)
    KQ["ro_ri"]["tuong_quan_lon_nhat"]["h%d" % h] = {c.index[0]: round(float(c.iloc[0]), 4)}

# ---------- 4. bóc tách ----------
# 4a. phiên bản dữ liệu: cùng tham số, cùng tập dòng chấm (giờ t có giá trị sạch và không bị cờ; mọi phiên bản đều có x0 ở đó)
KQ["boc_tach_du_lieu"] = {}
chung = {(h): None for h in D.MOC}
for pb, Fb in B.items():
    for h in D.MOC:
        _, p = hoc_va_cham(Fb, h, D.TAT_CA, *TOT[h]) if pb != "sach_co" else (None, F["p_%d" % h].values)
        m = hang(Fb, h, "test", Fb.sach0.notna() & ~Fb.co0 & Fb["t_%d" % h].notna()).values
        t = Fb.loc[m, "t_%d" % h]; sach_dich = ~Fb.loc[m, "tco_%d" % h].values
        r = {"moi_dich": sai_so(t, p[m]), "dich_khong_bi_co": sai_so(t[sach_dich], p[m][sach_dich]), "persistence": sai_so(t, Fb.loc[m, "x0"]),
             "n_hoc": int(((hang(Fb, h, "train") | hang(Fb, h, "val")) & Fb["y_%d" % h].notna()).sum())}
        for c in NAM:
            mc = m & (Fb.city == c).values; r[c] = sai_so(Fb.loc[mc, "t_%d" % h], p[mc])
        KQ["boc_tach_du_lieu"]["%s_h%d" % (pb, h)] = r; print(pb, h, r)
# số giờ mà phiên bản thô vẫn phát dự báo dù giá trị hiện tại là rác
Ft = B["tho"]; m = hang(Ft, 1, "test") & Ft.sach0.isna()
KQ["boc_tach_du_lieu"]["tho_gio_rac"] = {"so_gio_test_x0_la_rac": int(m.sum()), "x0_trung_vi": float(Ft.loc[m, "x0"].median()) if m.sum() else None}
# 4b. bỏ từng nhóm đặc trưng
KQ["boc_tach_nhom"] = {}
for nhom in ["(đủ)"] + [n for n in D.NHOM if n != "hien_tai"]:
    cot = [c for c in D.TAT_CA if nhom == "(đủ)" or c not in D.NHOM[nhom]]
    for h in D.MOC:
        p = F["p_%d" % h].values if nhom == "(đủ)" else hoc_va_cham(F, h, cot, *TOT[h])[1]
        m = hang(F, h, "test", F["t_%d" % h].notna()).values
        KQ["boc_tach_nhom"]["%s_h%d" % (nhom, h)] = sai_so(F.loc[m, "t_%d" % h], p[m])
    print(nhom, [KQ["boc_tach_nhom"]["%s_h%d" % (nhom, h)]["RMSE"] for h in D.MOC])

# ---------- 5. mạng trạm Hà Nội 2024–2025: nhóm đặc trưng không gian có ích không? ----------
# (2017–2021 mỗi thành phố chỉ có một trạm nên nhóm không gian toàn NaN lúc học; thí nghiệm này dùng giai đoạn có nhiều trạm.)
Fs = B["sach_co"]; hn = (Fs.city == "hanoi") & ~Fs.sensor_id.isin(TRAM_HONG) & Fs.x0.notna()
MOC_B = {"train": ("2024-02-01", "2024-11-01"), "val": ("2024-11-01", "2025-01-01"), "test": ("2025-01-01", "2025-04-10")}
KQ["mang_tram_hn"] = {"moc": MOC_B}
for h in D.MOC:
    den = Fs.event_hour + pd.Timedelta(hours=h); y = Fs["y_%d" % h]
    tap = {k: hn & y.notna() & (Fs.event_hour >= a) & (den < b) for k, (a, b) in MOC_B.items()}
    r = {"n": {k: int(v.sum()) for k, v in tap.items()}, "so_cam_bien_test": int(Fs[tap["test"]].sensor_id.nunique())}
    te = Fs[tap["test"]]; r["persistence"] = sai_so(te["t_%d" % h], te.x0)
    r["mo_hinh_chinh_ap_sang"] = sai_so(te["t_%d" % h], te["p_%d" % h])      # mô hình học trên 2 trạm đại sứ quán, áp cho cảm biến chưa từng thấy
    for ten, bo in (("co_khong_gian", ["dinh_danh"]), ("khong_khong_gian", ["dinh_danh", "khong_gian"])):
        cot = [c for c in D.TAT_CA if not any(c in D.NHOM[b] for b in bo)]
        _, it, _ = hoc(Fs[tap["train"]], y[tap["train"]], cot, TOT[h][0], Xva=Fs[tap["val"]], yva=y[tap["val"]])
        tv = tap["train"] | tap["val"]; mh, _, _ = hoc(Fs[tv], y[tv], cot, TOT[h][0], so_cay=int(it * tv.sum() / tap["train"].sum()))
        r[ten] = sai_so(te["t_%d" % h], mh.predict(te[cot])); r[ten]["skill_rmse"] = round(1 - r[ten]["RMSE"] / r["persistence"]["RMSE"], 4)
    KQ["mang_tram_hn"]["h%d" % h] = r; print("mạng trạm HN h=%d" % h, r)

# ---------- lưu ----------
for h in D.MOC: MH[h].booster_.save_model(f"{GOC}/models/lgbm_h{h}.txt")
json.dump({"dac_trung": D.TAT_CA, "phan_loai": D.PHAN_LOAI, "ma_cam_bien": {str(k): v for k, v in CHINH.items()}, "moc": D.MOC,
           "tham_so": {str(h): {**TOT[h][0], "so_cay": TOT[h][1]} for h in D.MOC}, "phien_ban_du_lieu": "sach_co", "lich_su_toi_thieu_gio": 200},
          open(f"{GOC}/models/meta.json", "w"), ensure_ascii=False, indent=1)
F.loc[F.chinh & (F.tap_1 == "test") | (F.chinh & (F.tap_24 == "test")), KHOA + ["city", "x0"] + ["t_%d" % h for h in D.MOC] + ["p_%d" % h for h in D.MOC]].to_parquet(f"{GOC}/data/forecast/du_bao_test.parquet", index=False)
json.dump(KQ, open(f"{GOC}/data/forecast/ket_qua.json", "w"), ensure_ascii=False, indent=1)
print("xong %.0fs" % (time.time() - t_bd))
