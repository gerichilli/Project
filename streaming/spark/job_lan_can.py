"""Bước 4, job 2: đọc luồng {out}/scored của job 1 → gom theo giờ → lớp 3 (đối chiếu trạm lân cận) → Parquet {out}/final.

Dùng (qua submit.sh):  job_lan_can.py --out /data/stream_out/b4 [--watermark "7 days"]

Một tầng trạng thái duy nhất: gom mọi cảm biến của cùng một giờ (groupBy event_hour, chế độ append nên mỗi giờ
chỉ phát ra khi watermark đã qua). Phần tính lân cận là mapInPandas không trạng thái.
Watermark phải lớn hơn khoảng thời gian sự kiện mà một micro-batch của job 1 phủ, vì job 1 ghi cả batch một lượt.
"""

import argparse, json, math, os
import numpy as np, pandas as pd
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("--watermark", default="7 days")
ap.add_argument("--max-files", type=int, default=40)
ap.add_argument("--trigger", default="availableNow")
ap.add_argument("--tham-so", default="/app/tham_so_bat_thuong.json")
ap.add_argument("--tram", default="/data/silver/tram.csv")
a = ap.parse_args()
TS = json.load(open(a.tham_so))
_t = pd.read_csv(a.tram)
TD = {int(r.location_id): (float(r.lat), float(r.lon)) for r in _t.itertuples()}

spark = SparkSession.builder.appName("pm25-lan-can").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
json.dump(
    {**vars(a), "tham_so_bat_thuong": TS},
    open(f"{a.out}/tham_so_job2.json", "w"),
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
        with open(f"{a.out}/progress_job2.jsonl", "a") as f:
            f.write(e.progress.json + "\n")


nghe = GhiTienDo()
spark.streams.addListener(nghe)

VAO = spark.read.parquet(f"{a.out}/scored").schema
COT = [f.name for f in VAO.fields if f.name != "event_hour"]
gom = (
    spark.readStream.schema(VAO)
    .option("maxFilesPerTrigger", a.max_files)
    .parquet(f"{a.out}/scored")
    .withWatermark("event_hour", a.watermark)
    .groupBy("event_hour")
    .agg(F.collect_list(F.struct(*COT)).alias("ds"))
)

RA = T.StructType(
    list(VAO.fields)
    + [
        T.StructField("n_lan_can", T.IntegerType()),
        T.StructField("z_lan_can", T.DoubleType()),
        T.StructField("lop3", T.StringType()),
        T.StructField("a", T.BooleanType()),
        T.StructField("b", T.BooleanType()),
        T.StructField("c", T.BooleanType()),
    ]
)


def km(p, q):
    p1, p2 = math.radians(p[0]), math.radians(q[0])
    h = (
        math.sin((p2 - p1) / 2) ** 2
        + math.cos(p1) * math.cos(p2) * math.sin(math.radians(q[1] - p[1]) / 2) ** 2
    )
    return 6371 * 2 * math.asin(math.sqrt(h))


def lan_can(it):
    for pdf in it:
        ra = []
        for gio, ds in zip(pdf["event_hour"], pdf["ds"]):
            d = pd.DataFrame(list(ds))
            z = d["z"].values.astype(float)
            loc = d["location_id"].values
            n = np.zeros(len(d), dtype=int)
            m = np.full(len(d), np.nan)
            for i in range(len(d)):
                v = [
                    z[j]
                    for j in range(len(d))
                    if j != i
                    and loc[j] not in TS["tram_hong"]
                    and not np.isnan(z[j])
                    and km(TD[int(loc[i])], TD[int(loc[j])]) <= TS["R"]
                ]
                n[i] = len(v)
                if v:
                    m[i] = float(np.median(v))
            d["n_lan_can"] = n
            d["z_lan_can"] = m
            with np.errstate(invalid="ignore"):
                rong = (np.abs(m) >= TS["c"]) & (np.sign(m) == np.sign(z))
            d["lop3"] = np.where(
                n < TS["min_lan_can"], "khong_xac_dinh", np.where(rong, "dien_rong", "cuc_bo")
            )
            d["a"] = d[["ngoai_khoang", "mat_tin_hieu", "dung_yen", "nhay_vot"]].any(axis=1)
            d["b"] = d["a"] | d["z_cao"] | d["bien_thien_cao"]
            d["c"] = d[["ngoai_khoang", "mat_tin_hieu", "dung_yen"]].any(axis=1) | (
                (d["nhay_vot"] | d["z_cao"] | d["bien_thien_cao"]) & (d["lop3"] != "dien_rong")
            )
            d["event_hour"] = gio
            ra.append(d)
        if ra:
            o = pd.concat(ra, ignore_index=True)
            for c_ in ("n_raw", "n_ok", "chay_thieu", "tre_tich_luy", "n_lan_can"):
                o[c_] = o[c_].astype("int32")
            yield o[[f.name for f in RA.fields]]


w = (
    gom.mapInPandas(lan_can, RA)
    .writeStream.queryName("final")
    .format("parquet")
    .option("path", f"{a.out}/final")
    .option("checkpointLocation", f"{a.out}/chk_final")
    .outputMode("append")
)
q = (
    w.trigger(availableNow=True) if a.trigger == "availableNow" else w.trigger(processingTime=a.trigger)
).start()
q.awaitTermination()
p = q.lastProgress
if p:
    print("TIEN_DO final batchId", p["batchId"], "numInputRows", p["numInputRows"])
spark.streams.removeListener(nghe)
spark.stop()
