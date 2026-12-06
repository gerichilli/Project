"""Bước 6, job 3: đọc luồng {out}/final (kho giờ đã làm sạch + gắn cờ của job 2) → đặc trưng → dự báo +1h/+6h/+24h → {out}/forecast.

Dùng (qua submit.sh):  job_du_bao.py --out /data/stream_out/b6 [--mo-hinh dai_su_quan,mang_tram] [--lich-su 200] [--max-files 4]

Mỗi micro-batch (foreachBatch): lấy danh sách (cảm biến, giờ) vừa tới → đọc lại từ kho đúng cửa sổ lịch sử cần
(từ giờ nhỏ nhất của batch lùi `lich-su` giờ, tới giờ lớn nhất của batch) → gọi CÙNG hàm đặc trưng với lúc huấn luyện
(streaming/dac_trung.py) → chạy mọi mô hình → ghi một file Parquet theo batch_id. Ghi đè theo batch_id nên batch chạy lại
sau sự cố không sinh dòng trùng. Chỉ dự báo cho giờ có giá trị hợp lệ.
"""

import argparse, json, os, sys, time
import numpy as np, pandas as pd, lightgbm as lgb
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming import StreamingQueryListener

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dac_trung as D

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("--mo-hinh", default="dai_su_quan,mang_tram")
ap.add_argument("--kho-mo-hinh", default="/models")
ap.add_argument("--lich-su", type=int, default=200)
ap.add_argument("--max-files", type=int, default=4)
ap.add_argument("--trigger", default="availableNow")
a = ap.parse_args()

MH = {}
for ten in a.mo_hinh.split(","):
    meta = json.load(open(f"{a.kho_mo_hinh}/{ten}/meta.json"))
    MH[ten] = {
        "meta": meta,
        "b": {h: lgb.Booster(model_file=f"{a.kho_mo_hinh}/{ten}/lgbm_h{h}.txt") for h in meta["moc"]},
    }
MA = {
    int(k): v for k, v in MH.get("dai_su_quan", {"meta": {"ma_cam_bien": {}}})["meta"]["ma_cam_bien"].items()
}

spark = SparkSession.builder.appName("pm25-du-bao").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
KHO = f"{a.out}/final"
RA = f"{a.out}/forecast"
os.makedirs(RA, exist_ok=True)
json.dump(
    {**vars(a), "phien_ban": {"lightgbm": lgb.__version__, "pandas": pd.__version__}},
    open(f"{a.out}/tham_so_job3.json", "w"),
    ensure_ascii=False,
    indent=1,
)


class GhiTienDo(StreamingQueryListener):
    def onQueryStarted(self, e):
        pass

    def onQueryIdle(self, e):
        pass

    def onQueryTerminated(self, e):
        pass

    def onQueryProgress(self, e):
        with open(f"{a.out}/progress_job3.jsonl", "a") as f:
            f.write(e.progress.json + "\n")


nghe = GhiTienDo()
spark.streams.addListener(nghe)
VAO = spark.read.parquet(KHO).schema


def du_bao(df, bid):
    t0 = time.time()
    khoa = df.select("sensor_id", "event_hour").toPandas()
    if khoa.empty:
        return
    lon = khoa.event_hour.max()
    tu = khoa.event_hour.min() - pd.Timedelta(hours=a.lich_su - 1)
    ls = (
        spark.read.parquet(KHO)
        .where((F.col("event_hour") >= F.lit(tu)) & (F.col("event_hour") <= F.lit(lon)))
        .select("sensor_id", "location_id", "city", "event_hour", "x", "c")
        .toPandas()
    )
    t1 = time.time()
    ls["co"] = ls["c"].astype(bool) & ls["x"].notna()
    dt = D.tao_dac_trung(ls, MA, tu=tu).merge(khoa, on=["sensor_id", "event_hour"])
    dt = dt[dt.x0.notna()]
    t2 = time.time()
    ra = []
    for ten, m in MH.items():
        o = dt[["sensor_id", "event_hour", "x0"]].copy()
        o["mo_hinh"] = ten
        X = dt[m["meta"]["dac_trung"]].values.astype(float)
        for h, b in m["b"].items():
            o["p_%d" % h] = b.predict(X) if len(dt) else np.array([])
        ra.append(o)
    o = pd.concat(ra, ignore_index=True)
    o["batch_id"] = bid
    o["luc_tao"] = pd.Timestamp.utcnow().tz_localize(None)
    tam = f"{RA}/.tam-{bid:06d}.parquet"
    o.to_parquet(tam, index=False)
    os.replace(tam, f"{RA}/batch-{bid:06d}.parquet")
    with open(f"{a.out}/thoi_gian_job3.jsonl", "a") as f:
        f.write(
            json.dumps(
                {
                    "batch_id": bid,
                    "gio_moi": len(khoa),
                    "dong_lich_su": len(ls),
                    "du_bao": len(dt),
                    "s_doc": round(t1 - t0, 3),
                    "s_dac_trung": round(t2 - t1, 3),
                    "s_mo_hinh_ghi": round(time.time() - t2, 3),
                    "s_tong": round(time.time() - t0, 3),
                }
            )
            + "\n"
        )


w = (
    spark.readStream.schema(VAO)
    .option("maxFilesPerTrigger", a.max_files)
    .parquet(KHO)
    .writeStream.queryName("forecast")
    .foreachBatch(du_bao)
    .option("checkpointLocation", f"{a.out}/chk_forecast")
)
q = (
    w.trigger(availableNow=True) if a.trigger == "availableNow" else w.trigger(processingTime=a.trigger)
).start()
q.awaitTermination()
p = q.lastProgress
if p:
    print("TIEN_DO forecast batchId", p["batchId"], "numInputRows", p["numInputRows"])
spark.streams.removeListener(nghe)
spark.stop()
