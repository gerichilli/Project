"""Bước 4: so kết quả bản streaming ({run}/final) với bản batch pandas trên cùng dữ liệu đã chèn lỗi.
Chạy: python3 scripts/buoc4/so_batch_stream.py data/stream_out/b4      Thoát 0 nếu khớp."""
import json, os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import phat_hien_batch as B

run = sys.argv[1]; ts = json.load(open(f"{B.GOC}/streaming/tham_so_bat_thuong.json"))
inj = pd.read_parquet(f"{B.GOC}/data/inject/pm25_raw_inj.parquet")
bt = B.canh_bao(B.lop3(B.cham_lop12(B.luoi_gio(inj, ts), ts), ts))
st = pd.read_parquet(f"{run}/final"); st["event_hour"] = pd.to_datetime(st["event_hour"]).dt.tz_localize(None)
khoa = ["sensor_id", "event_hour"]
moc = st.event_hour.max()                                   # giờ cuối cùng bản streaming đã chốt
bt_ = bt[bt.event_hour <= moc]
m = bt_.merge(st, on=khoa, how="outer", suffixes=("_b", "_s"), indicator=True)
chi_b = m[m._merge == "left_only"]; chi_s = m[m._merge == "right_only"]; ca2 = m[m._merge == "both"]
# dòng chỉ có ở streaming được phép khi đó là giờ thiếu sau bản ghi cuối cùng của cảm biến (batch dừng lưới ở bản ghi cuối)
cuoi = bt.groupby("sensor_id").event_hour.max()
duoi = chi_s[(chi_s.event_hour > chi_s.sensor_id.map(cuoi)) & chi_s.x_s.isna()]
kq = {"dong_batch": len(bt_), "dong_stream": len(st), "moc_chot_cuoi": str(moc), "khoa_lap_o_stream": int(st.duplicated(khoa).sum()),
      "chi_co_o_batch": len(chi_b), "chi_co_o_stream": len(chi_s), "trong_do_la_gio_thieu_sau_ban_ghi_cuoi": len(duoi), "lech": {}}
for c in ["ngoai_khoang", "mat_tin_hieu", "dung_yen", "nhay_vot", "z_cao", "bien_thien_cao", "lop3", "a", "b", "c", "n_raw", "n_ok", "chay_thieu", "n_lan_can"]:
    kq["lech"][c] = int((ca2[c + "_b"].values != ca2[c + "_s"].values).sum())
for c in ["x", "z", "dz", "z_lan_can"]:
    x, y = ca2[c + "_b"].values.astype(float), ca2[c + "_s"].values.astype(float)
    kq["lech"][c] = int((~((np.isnan(x) & np.isnan(y)) | (np.abs(x - y) <= 1e-9))).sum())
    kq.setdefault("lech_tuyet_doi_lon_nhat", {})[c] = float(np.nanmax(np.abs(x - y))) if len(x) else 0.0
kq["ban_ghi_bi_loai_vi_qua_tre"] = int(st.groupby("sensor_id").tre_tich_luy.max().sum())
for j in (1, 2):
    f = f"{run}/progress_job{j}.jsonl"
    if os.path.exists(f):
        P = {}; [P.__setitem__(p["batchId"], p) for p in map(json.loads, open(f))]
        kq[f"job{j}"] = {"so_batch": len(P), "dong_vao": sum(p["numInputRows"] for p in P.values()),
                         "spark_bao_loai_vi_watermark": sum(s.get("numRowsDroppedByWatermark", 0) for p in P.values() for s in p.get("stateOperators", []))}
kq["DAT"] = bool(len(st) > 0 and len(bt_) > 0 and len(chi_b) == 0 and len(chi_s) == len(duoi) and kq["khoa_lap_o_stream"] == 0 and sum(kq["lech"].values()) == 0)
json.dump(kq, open(f"{run}/so_batch_stream.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(kq, ensure_ascii=False, indent=1)); sys.exit(0 if kq["DAT"] else 1)
