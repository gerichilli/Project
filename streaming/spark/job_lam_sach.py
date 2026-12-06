"""Bước 3: Kafka pm25.raw → parse → gắn nhãn làm sạch → watermark theo event time → khử trùng → Parquet.

Dùng (qua submit.sh):
  job_lam_sach.py --out /data/stream_out/run3 --watermark "6 hours" [--max-offsets 200] [--trigger availableNow]

- Thông điệp sai schema → topic pm25.deadletter.
- Làm sạch KHÔNG xoá dòng: giữ nguyên giá trị, thêm cột status (ok / invalid) và ly_do, để tầng sau tự quyết.
- Khử trùng theo (sensor_id, event_time) trong phạm vi watermark; bản ghi có event_time <= watermark bị Spark loại.
- Ghi tiến độ từng micro-batch vào {out}/progress.jsonl (có numRowsDroppedByWatermark) để đối chiếu.
"""

import argparse, json, os
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("--topic", default="pm25.raw")
ap.add_argument("--watermark", default="6 hours")
ap.add_argument("--trigger", default="availableNow")
ap.add_argument("--max-offsets", type=int, default=200, help="trần số bản ghi mỗi micro-batch")
ap.add_argument("--nguong-tren", type=float, default=1000.0, help="ngưỡng trên vật lý, µg/m³")
ap.add_argument(
    "--no-deadletter", action="store_true", help="không chạy nhánh dead letter (dùng khi quét tham số)"
)
a = ap.parse_args()

spark = SparkSession.builder.appName("pm25-lam-sach").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
os.makedirs(a.out, exist_ok=True)
json.dump(vars(a), open(f"{a.out}/tham_so_job.json", "w"), ensure_ascii=False, indent=1)


class GhiTienDo(StreamingQueryListener):
    def onQueryStarted(self, e):
        pass

    def onQueryIdle(self, e):
        pass

    def onQueryTerminated(self, e):
        pass

    def onQueryProgress(self, e):
        if e.progress.name == "silver":
            with open(f"{a.out}/progress.jsonl", "a") as f:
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
BOOT = os.environ.get("BOOTSTRAP", "kafka:9092")
kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOT)
    .option("subscribe", a.topic)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", a.max_offsets)
    .option("failOnDataLoss", "true")
    .load()
)

parsed = (
    kafka.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw"),
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_ts"),
    )
    .withColumn("j", F.from_json("raw", schema))
    .withColumn("event_time", F.to_timestamp(F.col("j.event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
)
ok = F.col("j.sensor_id").isNotNull() & F.col("event_time").isNotNull() & F.col("j.value").isNotNull()

v = F.col("value")
ly_do = (
    F.when(v < 0, "am_hoac_co")  # âm, gồm cờ -999
    .when(v == 985, "co_985")  # giá trị cờ thấy ở EDA
    .when(v > a.nguong_tren, "vuot_nguong_vat_ly")
)
sach = (
    parsed.where(ok)
    .select(
        "j.seq",
        "j.location_id",
        "j.sensor_id",
        "j.city",
        "event_time",
        "j.value",
        "partition",
        "offset",
        "kafka_ts",
    )
    .withColumn("ly_do", ly_do)
    .withColumn("status", F.when(F.col("ly_do").isNull(), "ok").otherwise("invalid"))
    .withWatermark("event_time", a.watermark)
    .dropDuplicates(["sensor_id", "event_time"])
    .withColumn("event_hour", F.date_trunc("hour", "event_time"))
    .withColumn("event_date", F.to_date("event_time"))
)


def trig(w):
    return (
        w.trigger(availableNow=True) if a.trigger == "availableNow" else w.trigger(processingTime=a.trigger)
    )


qs = [
    trig(
        sach.writeStream.queryName("silver")
        .format("parquet")
        .option("path", f"{a.out}/silver")
        .option("checkpointLocation", f"{a.out}/chk_silver")
        .partitionBy("event_date")
        .outputMode("append")
    ).start()
]
if not a.no_deadletter:
    hong = parsed.where(~ok).select(
        F.col("key"), F.to_json(F.struct("raw", "partition", "offset", "kafka_ts")).alias("value")
    )
    qs.append(
        trig(
            hong.writeStream.queryName("deadletter")
            .format("kafka")
            .option("kafka.bootstrap.servers", BOOT)
            .option("topic", "pm25.deadletter")
            .option("checkpointLocation", f"{a.out}/chk_deadletter")
            .outputMode("append")
        ).start()
    )
if a.trigger == "availableNow":
    for q in qs:
        q.awaitTermination()
else:
    spark.streams.awaitAnyTermination()
for q in qs:
    p = q.lastProgress
    if p:
        print("TIEN_DO", q.name, "batchId", p["batchId"], "numInputRows", p["numInputRows"])
spark.streams.removeListener(nghe)
spark.stop()
