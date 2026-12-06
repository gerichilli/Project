"""Kiểm tra bước 3: mô phỏng lại watermark + khử trùng của Spark bằng pandas rồi so với đầu ra thật.

Dùng: kiem_tra_b3.py /data/stream_out/<run> [--so-voi /data/stream_out/<run chuẩn>]
Cách mô phỏng (độc lập với Spark):
  1. Đọc lại toàn bộ topic pm25.raw (partition, offset, nội dung).
  2. Đọc ranh giới từng micro-batch từ {run}/chk_silver/offsets/<batch>.
  3. Watermark đầu batch N = max(event_time đã thấy ở các batch < N) - T. Bản ghi có event_time <= watermark bị loại.
  4. Trong các bản ghi còn lại, giữ bản đến đầu tiên của mỗi khoá (sensor_id, event_time).
Thoát mã 0 nếu đầu ra thật khớp mô phỏng và khớp dữ liệu gốc trong phạm vi watermark.
"""
import argparse, glob, json, os, re, sys
import pandas as pd
from confluent_kafka import Consumer, TopicPartition

ap = argparse.ArgumentParser(); ap.add_argument("run"); ap.add_argument("--so-voi"); ap.add_argument("--quet", default="", help="vd: 1h,3h,6h,12h,24h,48h")
a = ap.parse_args(); run = a.run
ts = json.load(open(f"{run}/tham_so_job.json"))
T = pd.Timedelta(ts["watermark"]); NGUONG = ts["nguong_tren"]; TOPIC = ts["topic"]

# 1. đọc lại topic
c = Consumer({"bootstrap.servers": os.environ.get("BOOTSTRAP", "localhost:29092"), "group.id": "kiem-tra-b3", "enable.auto.commit": False})
parts = list(c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
hi = {p: c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1] for p in parts}
c.assign([TopicPartition(TOPIC, p, 0) for p in parts])
rows = []; con = {p: hi[p] for p in parts}
while any(v > 0 for v in con.values()):
    m = c.poll(5)
    if m is None or m.error(): continue
    rows.append((m.partition(), m.offset(), m.value())); con[m.partition()] = hi[m.partition()] - m.offset() - 1
c.close()
MAU = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
tot, hong = [], 0
for p, o, raw in rows:
    try:
        j = json.loads(raw); et = j.get("event_time")
        assert j.get("sensor_id") is not None and isinstance(j.get("value"), (int, float)) and MAU.match(et)
        tot.append((p, o, j["seq"], j["sensor_id"], pd.Timestamp(et).tz_localize(None), float(j["value"])))
    except Exception:
        hong += 1
k = pd.DataFrame(tot, columns=["partition", "offset", "seq", "sensor_id", "event_time", "value"])

# 2. ranh giới batch từ checkpoint
moc = {}
# Spark chỉ giữ ~100 file offsets gần nhất (minBatchesToRetain) nên lấy thêm ranh giới từ nhật ký tiến độ
if os.path.exists(f"{run}/progress.jsonl"):
    for dong in open(f"{run}/progress.jsonl"):
        pr = json.loads(dong); eo = pr["sources"][0]["endOffset"]
        if eo and TOPIC in eo: moc[pr["batchId"]] = {int(pp): oo for pp, oo in eo[TOPIC].items()}
for f in glob.glob(f"{run}/chk_silver/offsets/*"):
    ten = os.path.basename(f)
    if ten.isdigit():
        moc[int(ten)] = {int(pp): oo for pp, oo in json.loads(open(f).read().strip().split("\n")[-1])[TOPIC].items()}
k["batch"] = -1
truoc = {p: 0 for p in parts}
for b in sorted(moc):
    for p in parts:
        k.loc[(k.partition == p) & (k.offset >= truoc[p]) & (k.offset < moc[b][p]), "batch"] = b
    truoc = moc[b]
chua_doc = int((k.batch < 0).sum())

# 3–4. mô phỏng watermark + khử trùng
k = k.sort_values(["batch", "partition", "offset"]).reset_index(drop=True)
def mo_phong_wm(T):
    """Trả (chỉ số dòng giữ, chỉ số dòng quá trễ). Spark 3.5 lọc bản ghi trễ bằng watermark của batch TRƯỚC
    (watermark for late events), còn watermark của batch hiện tại chỉ dùng để dọn trạng thái."""
    wm = pd.Timestamp(0); wm_truoc = pd.Timestamp(0); da_thay = set(); giu = []; tre = []
    nhom = dict(tuple(k[k.batch >= 0].groupby("batch", sort=True)))
    for b in sorted(moc):          # kể cả batch rỗng: Spark chạy batch không dữ liệu để đẩy watermark
        g = nhom.get(b)
        if g is not None:
            for i, st, et in zip(g.index, g.sensor_id.values, g.event_time):
                if et <= wm_truoc: tre.append(i); continue
                if (st, et) in da_thay: continue
                da_thay.add((st, et)); giu.append(i)
        wm_truoc = wm
        if g is not None: wm = max(wm, g.event_time.max() - T)
    return giu, tre
giu, tre = mo_phong_wm(T)
mp = k.loc[giu]; k["qua_tre"] = False; k.loc[tre, "qua_tre"] = True
# độ lệch thời gian giữa các partition trong cùng một batch (giờ)
tv = k[k.batch >= 0].groupby(["batch", "partition"]).event_time.median().unstack()
lech = ((tv.max(axis=1) - tv.min(axis=1)).dt.total_seconds() / 3600)

# đầu ra thật
out = pd.read_parquet(f"{run}/silver"); out["event_time"] = pd.to_datetime(out["event_time"]).dt.tz_localize(None)
man = pd.read_parquet(f"{run}/manifest.parquet"); man["event_time"] = man["event_time"].dt.tz_localize(None)
goc = man[~man.is_dup]
khoa = ["sensor_id", "event_time"]
ra = set(zip(out.partition, out.offset)); mo_phong = set(zip(mp.partition, mp.offset))

# dữ liệu gốc so với đầu ra
gop = goc.merge(out[khoa + ["value", "status", "ly_do"]], on=khoa, how="left", suffixes=("", "_ra"), indicator=True)
mat = gop[gop._merge == "left_only"]
khoa_con_song = set(zip(k[~k.qua_tre].sensor_id, k[~k.qua_tre].event_time))
mat_ngoai_du_kien = int(sum((s, e) in khoa_con_song for s, e in zip(mat.sensor_id, mat.event_time)))
co = gop[gop._merge == "both"]

# nhãn làm sạch tính lại độc lập
def nhan(v):
    return "am_hoac_co" if v < 0 else "co_985" if v == 985 else "vuot_nguong_vat_ly" if v > NGUONG else None
ky_vong = out["value"].map(nhan)
nhan_dung = bool((ky_vong.fillna("") == out["ly_do"].fillna("")).all() and ((out.status == "invalid") == ky_vong.notna()).all())

# số Spark tự báo
drop_spark = None; tien_do = {}; thieu = []
if os.path.exists(f"{run}/progress.jsonl"):
    for dong in open(f"{run}/progress.jsonl"):
        pr = json.loads(dong); tien_do[pr["batchId"]] = pr
    thieu = sorted(set(k[k.batch >= 0].batch.unique()) - set(tien_do))
    drop_spark = None if thieu else sum(sum(s.get("numRowsDroppedByWatermark", 0) for s in pr.get("stateOperators", [])) for pr in tien_do.values())

kq = {
    "watermark": ts["watermark"], "so_micro_batch": len(moc),
    "kafka_thong_diep": len(rows), "kafka_hong": hong, "kafka_hop_le": len(k), "chua_duoc_job_doc": chua_doc,
    "ban_ghi_goc": len(goc), "ban_sao_gui_vao": int(man.is_dup.sum()),
    "dau_ra_silver": len(out), "dau_ra_mo_phong": len(mp),
    "dau_ra_khop_mo_phong_tung_offset": bool(ra == mo_phong),
    "khoa_lap_o_dau_ra": int(out.duplicated(khoa).sum()),
    "dong_bi_loai_vi_qua_tre_mo_phong": len(tre), "dong_bi_loai_vi_qua_tre_spark_bao": drop_spark,
    "batch_khong_co_nhat_ky_tien_do": [int(x) for x in thieu],
    "ban_sao_bi_khu": int(len(k) - len(tre) - len(mp)),
    "ban_ghi_goc_mat": len(mat), "ty_le_mat_%": round(100 * len(mat) / len(goc), 3),
    "mat_theo_loai_gay_nhieu": mat.kind.value_counts().to_dict(),
    "mat_do_tre_gio_min_max": [float(mat.delay_h.min()), float(mat.delay_h.max())] if len(mat) else None,
    "mat_ma_khong_do_qua_tre": mat_ngoai_du_kien,
    "gia_tri_khop_ban_goc": bool((co.value == co.value_ra).all()),
    "lech_gio_giua_partition_trong_batch_p50_max": [round(float(lech.median()), 1), round(float(lech.max()), 1)],
    "nhan_lam_sach_dung": nhan_dung, "nhan": out.ly_do.fillna("ok").value_counts().to_dict(),
}
dat = (kq["dau_ra_khop_mo_phong_tung_offset"] and kq["khoa_lap_o_dau_ra"] == 0 and chua_doc == 0 and kq["mat_ma_khong_do_qua_tre"] == 0
       and kq["gia_tri_khop_ban_goc"] and nhan_dung and len(out) + len(mat) == len(goc)
       and (drop_spark is None or drop_spark == len(tre)))
n_goc = len(goc); kg = set(zip(goc.sensor_id, goc.event_time)); quet = {}
for Tq in a.quet.split(",") if a.quet else []:
    g2, t2 = mo_phong_wm(pd.Timedelta(Tq)); con = set(zip(k.loc[g2].sensor_id, k.loc[g2].event_time))
    quet[Tq] = {"dong_bi_loai": len(t2), "ban_ghi_goc_mat": n_goc - len(kg & con), "ty_le_mat_%": round(100 * (n_goc - len(kg & con)) / n_goc, 3)}
if quet: kq["quet_T_bang_mo_phong"] = quet
if a.so_voi:
    ch = pd.read_parquet(f"{a.so_voi}/silver"); ch["event_time"] = pd.to_datetime(ch["event_time"]).dt.tz_localize(None)
    x = out[khoa + ["value", "status"]].sort_values(khoa).reset_index(drop=True)
    y = ch[khoa + ["value", "status"]].sort_values(khoa).reset_index(drop=True)
    kq["so_voi_run_chuan"] = {"so_dong": [len(x), len(y)], "khoa_thieu": int(len(y.merge(x, on=khoa, how="left", indicator=True).query("_merge=='left_only'"))),
                              "khoa_thua": int(len(x.merge(y, on=khoa, how="left", indicator=True).query("_merge=='left_only'"))), "giong_het": bool(x.equals(y))}
    dat = dat and kq["so_voi_run_chuan"]["giong_het"]
kq["DAT"] = bool(dat)
json.dump(kq, open(f"{run}/kiem_tra_b3.json", "w"), ensure_ascii=False, indent=1, default=str)
print(json.dumps(kq, ensure_ascii=False, indent=1, default=str)); sys.exit(0 if dat else 1)
