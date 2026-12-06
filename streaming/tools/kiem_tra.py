"""So đầu vào (manifest của producer) với đầu ra (Parquet của Spark + topic deadletter).
Dùng: kiem_tra.py /data/stream_out/<run>     Thoát mã 0 nếu khớp, 1 nếu lệch."""
import glob, json, os, sys
import pandas as pd
from confluent_kafka import Consumer, TopicPartition

run = sys.argv[1]
man = pd.read_parquet(f"{run}/manifest.parquet"); tk = json.load(open(f"{run}/manifest.json"))
out = pd.read_parquet(f"{run}/parquet")
c = Consumer({"bootstrap.servers": os.environ.get("BOOTSTRAP", "localhost:29092"), "group.id": "kiem-tra", "enable.auto.commit": False})
def so_luong(topic):
    md = c.list_topics(topic, timeout=10).topics[topic]; tong = 0; chi_tiet = {}
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10); tong += hi - lo; chi_tiet[p] = hi - lo
    return tong, chi_tiet
raw_n, raw_p = so_luong("pm25.raw"); dl_n, _ = so_luong("pm25.deadletter")

khoa = ["seq", "location_id", "sensor_id", "event_time", "value"]
a = man[khoa].copy(); a["event_time"] = a["event_time"].dt.tz_localize(None)
b = out[khoa].copy(); b["event_time"] = pd.to_datetime(b["event_time"]).dt.tz_localize(None)
a = a.sort_values(khoa).reset_index(drop=True); b = b.sort_values(khoa).reset_index(drop=True)
kq = {
    "producer_gui_hop_le": len(man), "producer_gui_hong": tk["thong_diep_hong"],
    "kafka_pm25_raw": raw_n, "kafka_theo_partition": raw_p,
    "spark_parquet": len(out), "kafka_deadletter": dl_n,
    "seq_goc_khac_nhau_vao": int(man.seq.nunique()), "seq_goc_khac_nhau_ra": int(out.seq.nunique()),
    "ban_sao_trung_vao": int(man.is_dup.sum()), "ban_sao_trung_ra": int(len(out) - out.seq.nunique()),
    "trung_offset_o_dau_ra": int(out.duplicated(["partition", "offset"]).sum()),
    "noi_dung_giong_het": bool(len(a) == len(b) and a.equals(b)),
    "moi_cam_bien_mot_partition": bool(out.groupby("sensor_id")["partition"].nunique().max() == 1),
}
# thứ tự đến trong từng partition so với event_time: đo mức đảo/trễ thực tế mà Spark nhìn thấy
o = out.sort_values(["partition", "offset"]); o["et"] = pd.to_datetime(o["event_time"])
o["max_truoc"] = o.groupby("sensor_id")["et"].cummax().groupby(o["sensor_id"]).shift()
tre = (o["max_truoc"] - o["et"]).dt.total_seconds() / 3600
kq["ban_ghi_den_sau_ban_moi_hon_cung_cam_bien"] = int((tre > 0).sum())
kq["do_tre_gio_p50_p99_max"] = [float(tre[tre > 0].quantile(q)) for q in (.5, .99, 1)] if (tre > 0).any() else None
dat = (kq["kafka_pm25_raw"] == kq["producer_gui_hop_le"] + kq["producer_gui_hong"] and kq["spark_parquet"] == kq["producer_gui_hop_le"]
       and kq["kafka_deadletter"] == kq["producer_gui_hong"] and kq["noi_dung_giong_het"] and kq["trung_offset_o_dau_ra"] == 0
       and kq["ban_sao_trung_ra"] == kq["ban_sao_trung_vao"] and kq["moi_cam_bien_mot_partition"])
kq["DAT"] = bool(dat)
json.dump(kq, open(f"{run}/kiem_tra.json", "w"), ensure_ascii=False, indent=1, default=str)
print(json.dumps(kq, ensure_ascii=False, indent=1, default=str)); sys.exit(0 if dat else 1)
