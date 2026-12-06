"""Producer phát lại dữ liệu PM2.5 lịch sử vào Kafka theo đồng hồ mô phỏng.

Mỗi bản ghi gốc có một `seq` duy nhất. Thời điểm gửi (theo đồng hồ dữ liệu) = event_time + độ trễ, trong đó:
  - bình thường: trễ 0
  - "đảo thứ tự" (--p-reorder): trễ ngắn 1..--reorder-max giờ dữ liệu → đến sau bản ghi của giờ kế tiếp
  - "trễ"        (--p-late)   : trễ dài 1..--late-max giờ dữ liệu → một phần sẽ vượt watermark
  - "trùng"      (--p-dup)    : gửi thêm một bản sao sau 0..--dup-max giờ dữ liệu
  - "hỏng"       (--n-bad)    : chèn thêm N thông điệp sai định dạng (không phải JSON hợp lệ / thiếu trường)
Tốc độ: --speed = số giờ dữ liệu phát trong 1 giây thực; 0 = phát nhanh nhất có thể.
Mọi lựa chọn ngẫu nhiên theo --seed. Đáp án (bản ghi nào trễ/trùng/đảo) ghi vào file manifest.

Ví dụ:
  replay.py --start 2024-10-01 --end 2024-11-01 --city hanoi --speed 0 --manifest /data/stream_out/run1/manifest.parquet
"""
import argparse, json, os, time
import numpy as np, pandas as pd
from confluent_kafka import Producer

ap = argparse.ArgumentParser()
ap.add_argument("--input", default="/data/bronze/pm25_raw.parquet")
ap.add_argument("--topic", default="pm25.raw")
ap.add_argument("--bootstrap", default=os.environ.get("BOOTSTRAP", "localhost:29092"))
ap.add_argument("--start"); ap.add_argument("--end"); ap.add_argument("--city")
ap.add_argument("--speed", type=float, default=0.0, help="giờ dữ liệu / giây thực; 0 = tối đa")
ap.add_argument("--p-reorder", type=float, default=0.0); ap.add_argument("--reorder-max", type=int, default=3)
ap.add_argument("--p-late", type=float, default=0.0); ap.add_argument("--late-max", type=int, default=48)
ap.add_argument("--p-dup", type=float, default=0.0); ap.add_argument("--dup-max", type=int, default=6)
ap.add_argument("--n-bad", type=int, default=0)
ap.add_argument("--replicas", type=int, default=1, help="nhân bản thành cảm biến ảo để tạo tải (bản r>0 có nhiễu ±5%)")
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--manifest", required=True)
a = ap.parse_args()
rng = np.random.default_rng(a.seed)

d = pd.read_parquet(a.input)
if a.city: d = d[d.city == a.city]
if a.start: d = d[d.event_time >= pd.Timestamp(a.start, tz="UTC")]
if a.end: d = d[d.event_time < pd.Timestamp(a.end, tz="UTC")]
d = d.sort_values(["event_time", "location_id"]).reset_index(drop=True)
if a.replicas > 1:
    ban = []
    for r in range(a.replicas):
        x = d.copy(); x["replica"] = r
        if r:
            x["sensor_id"] = x["sensor_id"] + r * 100_000_000
            ok = x["value"] > 0
            x.loc[ok, "value"] = (x.loc[ok, "value"] * rng.uniform(0.95, 1.05, ok.sum())).round(1)
        ban.append(x)
    d = pd.concat(ban, ignore_index=True)
else:
    d["replica"] = 0
n = len(d)
d["seq"] = np.arange(n, dtype="int64")

# gán nhiễu
u = rng.random(n)
loai = np.where(u < a.p_late, "late", np.where(u < a.p_late + a.p_reorder, "reorder", "none"))
tre = np.zeros(n, dtype="int64")
m = loai == "late"; tre[m] = rng.integers(1, a.late_max + 1, m.sum())
m = loai == "reorder"; tre[m] = rng.integers(1, a.reorder_max + 1, m.sum())
d["kind"] = loai; d["delay_h"] = tre; d["is_dup"] = False
dup = d[rng.random(n) < a.p_dup].copy()
dup["is_dup"] = True; dup["delay_h"] = dup["delay_h"] + rng.integers(0, a.dup_max + 1, len(dup))
gui = pd.concat([d, dup], ignore_index=True)
gui["send_sim"] = gui["event_time"] + pd.to_timedelta(gui["delay_h"], unit="h")
gui = gui.sort_values(["send_sim", "is_dup", "seq"], kind="stable").reset_index(drop=True)
gui["send_order"] = np.arange(len(gui))

p = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 20, "batch.num.messages": 10000,
              "enable.idempotence": True, "acks": "all", "compression.type": "lz4"})
loi = []
def bao(err, msg):
    if err: loi.append(str(err))

bad_at = set(rng.choice(len(gui), size=min(a.n_bad, len(gui)), replace=False).tolist()) if a.n_bad else set()
bad_mau = [b"khong phai json", b'{"sensor_id": 1, "value": "abc"}', b'{"event_time": "2024-13-45T99:00:00Z"}', b""]
t0 = time.time(); sim0 = gui["send_sim"].iloc[0]; da_gui = 0; n_bad = 0
et = gui["event_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ").values
for i, (loc, sen, city, val, seq, s_sim) in enumerate(zip(gui.location_id.values, gui.sensor_id.values, gui.city.values, gui.value.values, gui.seq.values, gui.send_sim)):
    if a.speed > 0:
        cho = (s_sim - sim0).total_seconds() / 3600 / a.speed - (time.time() - t0)
        if cho > 0:
            p.poll(0); time.sleep(cho)
    msg = json.dumps({"seq": int(seq), "location_id": int(loc), "sensor_id": int(sen), "city": city, "event_time": et[i], "value": float(val)})
    while True:
        try:
            p.produce(a.topic, key=str(sen), value=msg, callback=bao); break
        except BufferError:
            p.poll(0.5)
    if i in bad_at:
        p.produce(a.topic, key="bad", value=bad_mau[n_bad % len(bad_mau)], callback=bao); n_bad += 1
    da_gui += 1
    if da_gui % 20000 == 0: p.poll(0)
p.flush(120)
giay = time.time() - t0
assert not loi, loi[:3]

os.makedirs(os.path.dirname(a.manifest), exist_ok=True)
gui[["seq", "send_order", "location_id", "sensor_id", "event_time", "value", "kind", "delay_h", "is_dup", "replica"]].to_parquet(a.manifest, index=False)
tk = {"ban_ghi_goc": int(n), "thong_diep_hop_le_da_gui": int(len(gui)), "ban_sao_trung": int(gui.is_dup.sum()), "thong_diep_hong": int(n_bad),
      "dao_thu_tu": int((d.kind == "reorder").sum()), "tre": int((d.kind == "late").sum()),
      "tu": str(d.event_time.min()), "den": str(d.event_time.max()), "so_cam_bien": int(d.sensor_id.nunique()),
      "giay": round(giay, 2), "thong_diep_moi_giay": round(len(gui) / max(giay, 1e-9)), "tham_so": vars(a)}
json.dump(tk, open(a.manifest.replace(".parquet", ".json"), "w"), ensure_ascii=False, indent=1)
print(json.dumps(tk, ensure_ascii=False))
