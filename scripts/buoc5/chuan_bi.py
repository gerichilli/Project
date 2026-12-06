"""Bước 5.0: dựng bảng giờ cho dự báo với 3 phiên bản dữ liệu của cùng một lưới (cảm biến, giờ):
  x_tho  – trung bình giờ của MỌI bản ghi thô (kể cả −999, 985, >1000), không lọc gì;
  x_sach – sau luật làm sạch của bước 3 (bỏ giá trị âm, mã 985, >1000);
  co     – giờ bị bộ phát hiện bước 4 (đủ ba lớp, tham số đã khoá) gắn cờ.
Ra data/forecast/gio.parquet."""
import json, os, sys
import numpy as np, pandas as pd
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.makedirs(os.path.join(GOC, "data/forecast"), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
sys.path.insert(0, f"{GOC}/scripts/buoc4")
import phat_hien_batch as B

ts = json.load(open(f"{GOC}/streaming/tham_so_bat_thuong.json"))
raw = pd.read_parquet(f"{GOC}/data/bronze/pm25_raw.parquet")
city = raw.drop_duplicates("sensor_id").set_index("sensor_id")["city"]
luoi = B.luoi_gio(raw, ts)
sc = B.canh_bao(B.lop3(B.cham_lop12(luoi, ts), ts))
r = raw.copy(); r["event_hour"] = pd.to_datetime(r.event_time, utc=True).dt.tz_localize(None).dt.floor("h")
tho = r.groupby(["sensor_id", "event_hour"]).value.mean().rename("x_tho").reset_index()
g = sc.merge(tho, on=["sensor_id", "event_hour"], how="left").rename(columns={"x": "x_sach", "c": "co"})
g["city"] = g.sensor_id.map(city)
cot = ["sensor_id", "location_id", "city", "event_hour", "x_tho", "x_sach", "co", "ngoai_khoang", "mat_tin_hieu", "dung_yen", "nhay_vot", "z_cao", "bien_thien_cao", "lop3"]
g[cot].to_parquet(f"{GOC}/data/forecast/gio.parquet", index=False)
co_gt = g.co & g.x_sach.notna()
print("dòng", len(g), "| có x_sach", int(g.x_sach.notna().sum()), "| có x_tho", int(g.x_tho.notna().sum()),
      "| x_tho khác x_sach", int((g.x_tho.notna() & ~np.isclose(g.x_tho, g.x_sach, equal_nan=False)).sum()),
      "| giờ có giá trị bị gắn cờ", int(co_gt.sum()))
for l in (7441, 7440):
    d = g[g.location_id == l]; m = d.co & d.x_sach.notna()
    print(l, "giờ có giá trị", int(d.x_sach.notna().sum()), "bị cờ", int(m.sum()), {c: int((d[c] & d.x_sach.notna()).sum()) for c in ["dung_yen", "nhay_vot", "z_cao", "bien_thien_cao"]},
          "x_tho khác", int((d.x_tho.notna() & ~np.isclose(d.x_tho, d.x_sach, equal_nan=False)).sum()))
