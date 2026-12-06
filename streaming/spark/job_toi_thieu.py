"""Job Spark tối thiểu: đọc Kafka pm25.raw → parse JSON theo schema cố định → ghi Parquet.
Thông điệp không parse được hoặc thiếu trường bắt buộc đi vào topic pm25.deadletter.

Dùng (qua submit.sh):  job_toi_thieu.py --out /data/stream_out/run1 [--trigger availableNow | "5 seconds"]
Ghi kèm partition, offset, kafka_ts (lúc broker nhận) để đếm đối chiếu và đo độ trễ về sau.
"""
import argparse, os
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--out", required=True)
ap.add_argument("--topic", default="pm25.raw")
ap.add_argument("--trigger", default="availableNow")
ap.add_argument("--max-offsets", type=int, default=50000, help="trần số bản ghi mỗi micro-batch")
a = ap.parse_args()

spark = SparkSession.builder.appName("pm25-job-toi-thieu").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = T.StructType([
    T.StructField("seq", T.LongType()), T.StructField("location_id", T.LongType()), T.StructField("sensor_id", T.LongType()),
    T.StructField("city", T.StringType()), T.StructField("event_time", T.StringType()), T.StructField("value", T.DoubleType()),
])
kafka = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", os.environ.get("BOOTSTRAP", "kafka:9092"))
         .option("subscribe", a.topic).option("startingOffsets", "earliest")
         .option("maxOffsetsPerTrigger", a.max_offsets).option("failOnDataLoss", "true").load())

parsed = (kafka.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("raw"),
                       "partition", "offset", F.col("timestamp").alias("kafka_ts"))
          .withColumn("j", F.from_json("raw", schema))
          .withColumn("event_time", F.to_timestamp(F.col("j.event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'")))
ok = F.col("j.sensor_id").isNotNull() & F.col("event_time").isNotNull() & F.col("j.value").isNotNull()

tot = (parsed.where(ok).select("j.seq", "j.location_id", "j.sensor_id", "j.city", "event_time", "j.value", "partition", "offset", "kafka_ts")
       .withColumn("event_date", F.to_date("event_time")))
hong = parsed.where(~ok).select(F.col("key"), F.to_json(F.struct("raw", "partition", "offset", "kafka_ts")).alias("value"))

def trig(w):
    return w.trigger(availableNow=True) if a.trigger == "availableNow" else w.trigger(processingTime=a.trigger)

q1 = trig(tot.writeStream.format("parquet").option("path", f"{a.out}/parquet").option("checkpointLocation", f"{a.out}/chk_parquet")
          .partitionBy("event_date").outputMode("append")).start()
q2 = trig(hong.writeStream.format("kafka").option("kafka.bootstrap.servers", os.environ.get("BOOTSTRAP", "kafka:9092"))
          .option("topic", "pm25.deadletter").option("checkpointLocation", f"{a.out}/chk_deadletter").outputMode("append")).start()
spark.streams.awaitAnyTermination() if a.trigger != "availableNow" else [q.awaitTermination() for q in (q1, q2)]
for q in (q1, q2):
    p = q.lastProgress
    if p: print("TIEN_DO", q.id, "batchId", p["batchId"], "numInputRows", p["numInputRows"])
