"""Bước 6.0: chuẩn bị HAI mô hình phục vụ trong luồng.
  models/dai_su_quan/ – mô hình bước 5 (học trên 2 trạm ngoại giao 2017–2023), chép nguyên;
  models/mang_tram/   – học trên mạng trạm Hà Nội: train 01/02–31/10/2024, chọn số cây trên 11–12/2024, học lại trên cả hai.
                        Không dùng nhóm định danh (cảm biến ra vào liên tục). Chỉ chấm công bằng được từ 01/01/2025.
Dữ liệu học: data/forecast/gio.parquet (sạch, cờ bất thường làm đặc trưng) — cùng phiên bản với bước 5."""
import json, os, shutil, sys
import numpy as np, pandas as pd, lightgbm as lgb
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for _d in ("models/dai_su_quan", "models/mang_tram"): os.makedirs(os.path.join(GOC, _d), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
sys.path.insert(0, f"{GOC}/streaming"); import dac_trung as D

M5 = json.load(open(f"{GOC}/models/meta.json"))
for h in D.MOC: shutil.copy(f"{GOC}/models/lgbm_h{h}.txt", f"{GOC}/models/dai_su_quan/lgbm_h{h}.txt")
json.dump({**M5, "ten": "dai_su_quan", "hoc_den": "2023-12-31"}, open(f"{GOC}/models/dai_su_quan/meta.json", "w"), ensure_ascii=False, indent=1)

G = pd.read_parquet(f"{GOC}/data/forecast/gio.parquet"); G = G[(G.city == "hanoi") & (G.location_id != 2161306)]
d = G[["sensor_id", "city", "event_hour"]].assign(x=G.x_sach, co=(G.co & G.x_sach.notna()).values)
F = D.tao_dac_trung(d, {}); X = F.set_index(["sensor_id", "event_hour"]).x
COT = [c for c in D.TAT_CA if c not in D.NHOM["dinh_danh"]]; TS = {}
for h in D.MOC:
    den = F.event_hour + pd.Timedelta(hours=h); y = pd.Series(X.reindex(pd.MultiIndex.from_arrays([F.sensor_id, den])).values, index=F.index)
    ok = F.x0.notna() & y.notna(); tr = ok & (F.event_hour >= "2024-02-01") & (den < "2024-11-01"); va = ok & (F.event_hour >= "2024-11-01") & (den < "2025-01-01")
    p = dict(objective="regression", learning_rate=0.03, subsample=0.8, subsample_freq=1, colsample_bytree=0.8, reg_lambda=1.0, random_state=42, n_jobs=4, verbose=-1,
             num_leaves=M5["tham_so"][str(h)]["num_leaves"], min_child_samples=M5["tham_so"][str(h)]["min_child_samples"])
    m = lgb.LGBMRegressor(n_estimators=4000, **p).fit(F.loc[tr, COT], y[tr], eval_set=[(F.loc[va, COT], y[va])], eval_metric="rmse", callbacks=[lgb.early_stopping(100, verbose=False)])
    n = int(m.best_iteration_ * (tr.sum() + va.sum()) / tr.sum())
    lgb.LGBMRegressor(n_estimators=n, **p).fit(F.loc[tr | va, COT], y[tr | va]).booster_.save_model(f"{GOC}/models/mang_tram/lgbm_h{h}.txt")
    TS[str(h)] = {"num_leaves": p["num_leaves"], "min_child_samples": p["min_child_samples"], "so_cay": n, "n_train": int(tr.sum()), "n_val": int(va.sum()), "rmse_val": round(float(m.best_score_["valid_0"]["rmse"]), 3)}
    print(h, TS[str(h)])
json.dump({"ten": "mang_tram", "dac_trung": COT, "phan_loai": [], "ma_cam_bien": {}, "moc": D.MOC, "tham_so": TS, "hoc_den": "2024-12-31", "lich_su_toi_thieu_gio": 200},
          open(f"{GOC}/models/mang_tram/meta.json", "w"), ensure_ascii=False, indent=1)
