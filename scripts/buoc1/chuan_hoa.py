"""Bước 1a. Gộp dữ liệu thô OpenAQ về một schema và đưa về lưới giờ.

Vào : data/openaq_raw/locationid=*/…csv.gz, data/tram_lan_can_openaq.json
Ra  : data/bronze/pm25_raw.parquet     mọi bản ghi pm25 nguyên trạng (kể cả -999, 985…), thời gian UTC
      data/silver/pm25_hourly.parquet  lưới giờ đầy đủ cho từng trạm, giờ thiếu để NaN kèm lý do
      data/silver/tram.csv             danh mục trạm đã dùng
Chạy: python3 scripts/buoc1/chuan_hoa.py
"""
import glob, gzip, json, os, re
import pandas as pd, numpy as np

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for _d in ("data/bronze", "data/silver"): os.makedirs(os.path.join(GOC, _d), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
NGUONG_TREN = 600.0      # tạm dùng như bước 0; EDA sẽ xem lại
CO_HIEU = {-999.0, 985.0}

meta = {}
for tp, ds in json.load(open(f"{GOC}/data/tram_lan_can_openaq.json", encoding="utf-8")).items():
    for t in ds:
        meta[t["id"]] = dict(city="hanoi" if tp == "Ha Noi" else "hcmc", name=t["ten"], provider=t["nha_cung_cap"],
                             is_monitor=bool(t["tram_chuan"]), lat=t["lat"], lon=t["lon"], dist_km=t["cach_km"])

khung, dem_nguon = [], {}
for thu_muc in sorted(glob.glob(f"{GOC}/data/openaq_raw/locationid=*")):
    i = int(thu_muc.rsplit("=", 1)[1])
    tep = glob.glob(f"{thu_muc}/**/*.csv.gz", recursive=True)
    d = pd.concat((pd.read_csv(f, dtype={"value": "float64"}) for f in tep), ignore_index=True)
    d = d[d["parameter"] == "pm25"]
    dem_nguon[i] = len(d)
    assert set(d["units"].unique()) <= {"µg/m³"}, (i, d["units"].unique())
    khung.append(pd.DataFrame({
        "location_id": d["location_id"].astype("int64"),
        "sensor_id": d["sensors_id"].astype("int64"),
        "event_time": pd.to_datetime(d["datetime"], utc=True),
        "value": d["value"],
    }))
raw = pd.concat(khung, ignore_index=True).sort_values(["location_id", "event_time"]).reset_index(drop=True)
raw["city"] = raw["location_id"].map(lambda i: meta[i]["city"])
raw.to_parquet(f"{GOC}/data/bronze/pm25_raw.parquet", index=False)

# kiểm tra: số bản ghi khớp nguồn
dem_ra = raw.groupby("location_id").size().to_dict()
assert dem_ra == dem_nguon, "số bản ghi không khớp nguồn"
print(f"bronze: {len(raw):,} bản ghi pm25 từ {len(dem_nguon)} trạm, khớp nguồn từng trạm")
print("  số sensor_id mỗi trạm > 1:", {i: n for i, n in raw.groupby('location_id')['sensor_id'].nunique().items() if n > 1})
print("  bản ghi trùng (trạm, sensor, thời gian):", int(raw.duplicated(["location_id", "sensor_id", "event_time"]).sum()))

# lưới giờ
raw["hop_le"] = raw["value"].between(0, NGUONG_TREN) & ~raw["value"].isin(CO_HIEU)
raw["gio"] = raw["event_time"].dt.floor("h")
phan = []
for i, g in raw.groupby("location_id"):
    luoi = pd.date_range(g["gio"].min(), g["gio"].max(), freq="h", name="gio")
    n_tho = g.groupby("gio").size().reindex(luoi, fill_value=0)
    ok = g[g["hop_le"]].groupby("gio")["value"].agg(["mean", "size"]).reindex(luoi)
    h = pd.DataFrame({"location_id": i, "event_hour": luoi, "pm25": ok["mean"].values,
                      "n_raw": n_tho.values, "n_valid": ok["size"].fillna(0).astype(int).values})
    h["status"] = np.where(h["n_valid"] > 0, "ok", np.where(h["n_raw"] > 0, "invalid", "missing"))
    phan.append(h)
gio = pd.concat(phan, ignore_index=True)
gio["city"] = gio["location_id"].map(lambda i: meta[i]["city"])
gio.to_parquet(f"{GOC}/data/silver/pm25_hourly.parquet", index=False)
print(f"silver: {len(gio):,} dòng (trạm × giờ); ok {(gio.status=='ok').mean():.1%}, invalid {(gio.status=='invalid').mean():.1%}, missing {(gio.status=='missing').mean():.1%}")

tk = gio.groupby("location_id").agg(first=("event_hour", "min"), last=("event_hour", "max"), hours=("status", "size"),
                                    ok=("status", lambda s: (s == "ok").sum())).reset_index()
tram = pd.DataFrame([{"location_id": i, **meta[i]} for i in tk["location_id"]]).merge(tk, on="location_id")
tram["coverage"] = (tram["ok"] / tram["hours"]).round(3)
tram["raw_records"] = tram["location_id"].map(dem_nguon)
tram.sort_values(["city", "dist_km"]).to_csv(f"{GOC}/data/silver/tram.csv", index=False)
print(tram.sort_values(["city", "dist_km"])[["location_id", "city", "dist_km", "raw_records", "ok", "coverage", "name"]].to_string(index=False))
