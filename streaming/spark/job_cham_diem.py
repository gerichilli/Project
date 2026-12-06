"""Bước 4, job 1: Kafka pm25.raw → lưới giờ theo từng cảm biến → lớp 1 (luật) + lớp 2 (z-score) → Parquet {out}/scored.

Dùng (qua submit.sh):  job_cham_diem.py --out /data/stream_out/b4 --watermark "72 hours" [--max-offsets 2000]

Một phép tính có trạng thái duy nhất (applyInPandasWithState, khoá = sensor_id) lo cả khử trùng, gộp về giờ,
phát hiện giờ thiếu (hẹn giờ theo event time) và chấm điểm. Một giờ chỉ được chốt khi watermark đã qua cuối giờ đó,
nên kết quả không phụ thuộc thứ tự đến của bản ghi, miễn bản ghi không trễ quá watermark.
"""

import argparse, json, os, pickle, sys
import pandas as pd
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.state import GroupStateTimeout

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import phat_hien_online as O

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("--topic", default="pm25.raw")
ap.add_argument("--watermark", default="72 hours")
ap.add_argument("--trigger", default="availableNow")
ap.add_argument("--max-offsets", type=int, default=2000)
ap.add_argument("--tham-so", default="/app/tham_so_bat_thuong.json")
a = ap.parse_args()
TS = json.load(open(a.tham_so))

spark = SparkSession.builder.appName("pm25-cham-diem").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.addPyFile(os.path.join(os.path.dirname(os.path.abspath(__file__)), "phat_hien_online.py"))
os.makedirs(a.out, exist_ok=True)
json.dump(
    {**vars(a), "tham_so_bat_thuong": TS},
    open(f"{a.out}/tham_so_job1.json", "w"),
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
        with open(f"{a.out}/progress_job1.jsonl", "a") as f:
            f.write(e.progress.json + "\n")


nghe = GhiTienDo()
spark.streams.addListener(nghe)

schema = T.StructType(
    [
        T.StructField("seq", T.LongType()),
        T.StructField("location_id", T.LongType()),
        T.StructField("sensor_id", T.LongType()),
        T.StructField("city", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("value", T.DoubleType()),
    ]
)
kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.environ.get("BOOTSTRAP", "kafka:9092"))
    .option("subscribe", a.topic)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", a.max_offsets)
    .option("failOnDataLoss", "true")
    .load()
)
ban_ghi = (
    kafka.select(F.from_json(F.col("value").cast("string"), schema).alias("j"))
    .select(
        "j.sensor_id",
        "j.location_id",
        "j.city",
        F.to_timestamp("j.event_time", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time"),
        "j.value",
    )
    .where(F.col("sensor_id").isNotNull() & F.col("event_time").isNotNull() & F.col("value").isNotNull())
    .withWatermark("event_time", a.watermark)
)

RA = T.StructType(
    [
        T.StructField("sensor_id", T.LongType()),
        T.StructField("location_id", T.LongType()),
        T.StructField("city", T.StringType()),
        T.StructField("event_hour", T.TimestampType()),
        T.StructField("x", T.DoubleType()),
        T.StructField("n_raw", T.IntegerType()),
        T.StructField("n_ok", T.IntegerType()),
        T.StructField("ngoai_khoang", T.BooleanType()),
        T.StructField("chay_thieu", T.IntegerType()),
        T.StructField("mat_tin_hieu", T.BooleanType()),
        T.StructField("dung_yen", T.BooleanType()),
        T.StructField("nhay_vot", T.BooleanType()),
        T.StructField("z", T.DoubleType()),
        T.StructField("z_cao", T.BooleanType()),
        T.StructField("dz", T.DoubleType()),
        T.StructField("bien_thien_cao", T.BooleanType()),
        T.StructField("tre_tich_luy", T.IntegerType()),
    ]
)
COT = [f.name for f in RA.fields]
TT = T.StructType([T.StructField("s", T.BinaryType())])


def cham(key, pdfs, state):
    st = pickle.loads(state.get[0]) if state.exists else O.moi(TS)
    for pdf in pdfs:
        et = (
            (pd.to_datetime(pdf["event_time"]) - pd.Timestamp(0)) // pd.Timedelta(seconds=1)
        ).values  # giây epoch, không phụ thuộc đơn vị của cột
        for e, v, loc, city in zip(et, pdf["value"].values, pdf["location_id"].values, pdf["city"].values):
            O.nhan(st, int(e // 3600), int(e), v, loc, city)
    wm_ms = state.getCurrentWatermarkMs()
    rows = O.chot(st, wm_ms / 1000.0, TS)
    state.update((pickle.dumps(st),))
    if O.can_hen_gio(st, TS):
        state.setTimeoutTimestamp(max((st["frontier"] + 2) * 3600 * 1000 - 1, wm_ms + 1))
    if rows:
        d = pd.DataFrame(rows)
        d["sensor_id"] = key[0]
        d["event_hour"] = pd.to_datetime(d["event_hour"], unit="s")
        yield d[COT]


scored = ban_ghi.groupBy("sensor_id").applyInPandasWithState(
    cham, RA, TT, "append", GroupStateTimeout.EventTimeTimeout
)
w = (
    scored.writeStream.queryName("scored")
    .format("parquet")
    .option("path", f"{a.out}/scored")
    .option("checkpointLocation", f"{a.out}/chk_scored")
    .outputMode("append")
)
q = (
    w.trigger(availableNow=True) if a.trigger == "availableNow" else w.trigger(processingTime=a.trigger)
).start()
q.awaitTermination()
p = q.lastProgress
if p:
    print("TIEN_DO scored batchId", p["batchId"], "numInputRows", p["numInputRows"])
spark.streams.removeListener(nghe)
spark.stop()
