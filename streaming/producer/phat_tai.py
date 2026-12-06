"""Bộ phát tải cho bước 7: gửi thông điệp PM2.5 vào Kafka theo TỐC ĐỘ THÔNG ĐIỆP định trước (khác replay.py là theo đồng hồ dữ liệu).

Dữ liệu: bản ghi gốc nhân bản thành cảm biến ảo (--replicas), gửi đúng thứ tự event time, không gây nhiễu
(nhiễu thuộc phần kiểm tra tính đúng; ở đây chỉ đo tải).
Lịch phát --lich "2000:20,5000:20,0:300000": mỗi chặng là  tốc_độ(thông điệp/giây):số_giây ; tốc độ 0 = xả nhanh nhất có thể,
khi đó số sau dấu hai chấm là SỐ THÔNG ĐIỆP. Ghi mốc thời gian thật của từng chặng ra --nhat-ky (JSON) để đối chiếu với Spark.
"""
import argparse, json, os, time
import numpy as np, pandas as pd
from confluent_kafka import Producer

ap = argparse.ArgumentParser()
ap.add_argument("--input", default="/data/bronze/pm25_raw.parquet")
ap.add_argument("--topic", default="pm25.raw")
ap.add_argument("--bootstrap", default=os.environ.get("BOOTSTRAP", "localhost:29092"))
ap.add_argument("--city", default="hanoi"); ap.add_argument("--start", default="2024-10-01"); ap.add_argument("--end", default="2025-02-01")
ap.add_argument("--replicas", type=int, default=128)
ap.add_argument("--lich", required=True)
ap.add_argument("--nhat-ky", required=True)
ap.add_argument("--cho-file", default="", help="nếu có: soạn xong thông điệp thì chờ tới khi file này xuất hiện mới bắt đầu gửi")
a = ap.parse_args()

d = pd.read_parquet(a.input)
d = d[(d.city == a.city) & (d.event_time >= pd.Timestamp(a.start, tz="UTC")) & (d.event_time < pd.Timestamp(a.end, tz="UTC"))]
d = d.sort_values(["event_time", "sensor_id"]).reset_index(drop=True)
lich = []
for c in a.lich.split(","):
    r, s = c.split(":"); lich.append((float(r), float(s)))
can = int(sum(r * s if r > 0 else s for r, s in lich)) + 1000
n0 = len(d); R = a.replicas
assert n0 * R >= can, f"thiếu dữ liệu: có {n0 * R}, cần {can}; tăng --replicas"
# thông điệp thứ i = bản ghi gốc thứ i // R, bản sao thứ i % R; soạn ngay lúc gửi để không tốn bộ nhớ
et = d.event_time.dt.strftime("%Y-%m-%dT%H:%M:%SZ").tolist(); sen = d.sensor_id.tolist(); loc = d.location_id.tolist()
val = [float(v) for v in d.value.values]; city = a.city
MAU = '{"seq": %d, "location_id": %d, "sensor_id": %d, "city": "' + city + '", "event_time": "%s", "value": %s}'
print("đã soạn", n0, "bản ghi gốc ×", R, "=", n0 * R, "thông điệp, cần", can, flush=True)

p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 5, "batch.num.messages": 10000, "queue.buffering.max.messages": 1000000,
              "enable.idempotence": True, "acks": "all", "compression.type": "lz4"})
loi = []
def bao(err, msg):
    if err: loi.append(str(err))

def gui(i):
    g, r = divmod(i, R); s = sen[g] + r * 100_000_000; tin = MAU % (i, loc[g], s, et[g], val[g])
    while True:
        try: p.produce(a.topic, key=str(s), value=tin, callback=bao); return
        except BufferError: p.poll(0.05)

if a.cho_file:
    while not os.path.exists(a.cho_file): time.sleep(0.2)
i = 0; nk = []
for r, s in lich:
    t0 = time.time(); i0 = i
    if r > 0:
        n = int(r * s); buoc = max(1, int(r / 200))          # nhả từng cụm ~5 ms
        while i - i0 < n:
            for _ in range(min(buoc, n - (i - i0))): gui(i); i += 1
            p.poll(0)
            cho = t0 + (i - i0) / r - time.time()
            if cho > 0: time.sleep(cho)
    else:
        n = int(s)
        while i - i0 < n:
            gui(i); i += 1
            if (i - i0) % 5000 == 0: p.poll(0)
    p.flush(120); t1 = time.time()
    nk.append({"toc_do_dat": r, "tu": t0, "den": t1, "so_gui": i - i0, "toc_do_thuc": round((i - i0) / (t1 - t0), 1)})
    print(nk[-1], flush=True)
assert not loi, loi[:3]
json.dump({"tong": i, "chang": nk, "tham_so": vars(a)}, open(a.nhat_ky, "w"), ensure_ascii=False, indent=1)
