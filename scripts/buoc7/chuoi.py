"""Bước 7: chạy BA job đồng thời (Kafka → job 1 → job 2 → job 3) trong lúc producer đang phát, đo độ trễ đầu-cuối của dự báo.

Dùng:  python3 scripts/buoc7/chuoi.py [--lap 3] [--speed 60] [--lai]
Độ trễ đầu-cuối của một dự báo (cảm biến, giờ) = lúc job 3 tạo dự báo − timestamp Kafka của thông điệp ĐẦU TIÊN mang giờ đó.
Tách chặng: Kafka → job 1 ghi xong batch chứa giờ đó → job 2 ghi xong → job 3 tạo dự báo. Mọi mốc đều lấy theo đồng hồ trong container.
Chỉ tính các giờ có thông điệp gửi sau khi cả ba job đã chạy. Kết quả: data/buoc7/chuoi/r{k}/so_do.json
"""
import argparse, glob, json, os, shutil, subprocess, sys, time, urllib.parse
import numpy as np, pandas as pd

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); os.chdir(GOC)
ap = argparse.ArgumentParser(); ap.add_argument("--lap", type=int, default=3); ap.add_argument("--speed", type=float, default=60); ap.add_argument("--lai", action="store_true")
ap.add_argument("--wm1", default="72 hours"); ap.add_argument("--wm2", default="7 days"); ap.add_argument("--ra", default="chuoi"); ap.add_argument("--max-files-3", type=int, default=4, help="số file job 3 đọc mỗi batch")
a = ap.parse_args()
DC = ["docker", "compose", "--profile", "tools"]; MT = {"SPARK_CORES": "2", "SPARK_DRIVER_MEM": "1g", "SPARK_MEM": "2g"}; CT = ["ds200-c1", "ds200-c2", "ds200-c3", "ds200-c-phat"]


def sh(cmd, env=None, **kw):
    return subprocess.run(cmd, env={**os.environ, **(env or {})}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, **kw)


def cho(dk, han, loi):
    t0 = time.time()
    while time.time() - t0 < han:
        if dk(): return
        time.sleep(1)
    raise RuntimeError(loi + "\n" + "\n".join(sh(["docker", "logs", "--tail", "15", c]).stdout for c in CT[:3]))


def ms(s): return pd.Timestamp(s).tz_localize(None).value / 1e9


def moc_batch(d, job):
    """batchId → lúc batch ghi xong (giây epoch) theo nhật ký tiến độ"""
    return {p["batchId"]: ms(p["timestamp"]) + p["durationMs"]["triggerExecution"] / 1000 for p in map(json.loads, open(f"{d}/progress_{job}.jsonl"))}


def doc_sink(d, sink, job):
    """đọc sink file của Spark kèm cột t = lúc batch chứa dòng đó ghi xong"""
    moc = moc_batch(d, job); da = set(); ra = []
    for b in sorted(int(os.path.basename(f).split(".")[0]) for f in glob.glob(f"{d}/{sink}/_spark_metadata/*") if os.path.basename(f).split(".")[0].isdigit() and not os.path.basename(f).startswith(".")):
        f = f"{d}/{sink}/_spark_metadata/{b}"; f = f if os.path.exists(f) else f + ".compact"
        for l in open(f).read().split("\n")[1:]:
            if not l.strip(): continue
            p = urllib.parse.unquote(json.loads(l)["path"].replace("file://", ""))[1:]
            if p in da: continue
            da.add(p); x = pd.read_parquet(p, columns=["sensor_id", "event_hour"]); x["t"] = moc.get(b, np.nan); ra.append(x)
    return pd.concat(ra, ignore_index=True)


def do(d):
    tp = pd.read_parquet(f"{d}/topic").dropna(subset=["sensor_id", "event_time"])
    tp["event_hour"] = tp.event_time.dt.floor("h"); tp["t"] = tp.kafka_ts.astype("datetime64[ns]").astype("int64") / 1e9
    gui = tp.groupby(["sensor_id", "event_hour"]).t.min().rename("t_gui").reset_index()
    s = doc_sink(d, "scored", "job1").rename(columns={"t": "t_job1"}); f = doc_sink(d, "final", "job2").rename(columns={"t": "t_job2"})
    fc = pd.concat([pd.read_parquet(x) for x in sorted(glob.glob(f"{d}/forecast/batch-*.parquet"))], ignore_index=True)
    fc["t_job3"] = fc.luc_tao.astype("datetime64[ns]").astype("int64") / 1e9
    g = fc[fc.mo_hinh == fc.mo_hinh.iloc[0]][["sensor_id", "event_hour", "t_job3"]]
    m = gui.merge(s, on=["sensor_id", "event_hour"], how="left").merge(f, on=["sensor_id", "event_hour"], how="left").merge(g, on=["sensor_id", "event_hour"], how="left")
    t_san = max(min(moc_batch(d, j).values()) for j in ("job1", "job2", "job3"))          # lúc cả ba job đều đã xong batch đầu
    on = m[(m.t_gui > t_san) & m.t_job3.notna()]
    q = lambda x: {k: round(float(np.percentile(x.dropna(), v)), 2) for k, v in (("p50", 50), ("p95", 95), ("p99", 99))} | {"max": round(float(x.max()), 2)}
    tg3 = pd.DataFrame(map(json.loads, open(f"{d}/thoi_gian_job3.jsonl")))
    bt = {j: [p["durationMs"]["triggerExecution"] / 1000 for p in map(json.loads, open(f"{d}/progress_{j}.jsonl")) if p["numInputRows"] > 0] for j in ("job1", "job2", "job3")}
    mf = json.load(open(f"{d}/manifest.json"))
    return {"thong_diep": mf["thong_diep_hop_le_da_gui"], "giay_phat": mf["giay"], "gio_cam_bien_co_tin": int(len(gui)), "ra_job1": int(m.t_job1.notna().sum()), "ra_job2": int(m.t_job2.notna().sum()),
            "co_du_bao": int(m.t_job3.notna().sum()), "du_bao_khoa_lap": int(fc.duplicated(["sensor_id", "event_hour", "mo_hinh"]).sum()), "so_gio_tinh_do_tre": int(len(on)),
            "giay_khoi_dong_ca_ba_job": round(t_san - m.t_gui.min(), 1),
            "tre_dau_cuoi_s": q(on.t_job3 - on.t_gui), "kafka_den_job1_s": q(on.t_job1 - on.t_gui), "job1_den_job2_s": q(on.t_job2 - on.t_job1), "job2_den_job3_s": q(on.t_job3 - on.t_job2),
            "batch_s_trung_vi": {j: round(float(np.median(v)), 3) for j, v in bt.items()}, "so_batch": {j: len(v) for j, v in bt.items()},
            "job3_s_tong_trung_vi": round(float(tg3.s_tong.median()), 3), "job3_gio_moi_moi_batch_trung_vi": float(tg3.gio_moi.median())}


def chay(k):
    d = f"data/buoc7/{a.ra}/r{k}"; O = "/" + d
    if os.path.exists(f"{d}/so_do.json") and not a.lai: print("bỏ qua", d); return
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d); sh(["docker", "rm", "-f"] + CT)
    r = sh(DC + ["run", "--rm", "init-topics"], {"PARTITIONS": "4"}); assert "PartitionCount: 4" in r.stdout, r.stdout[-500:]
    def bat(ten, *ts):
        r = sh(DC + ["run", "-d", "--name", ten, "spark"] + list(ts), MT); assert r.returncode == 0, r.stdout[-2000:]
    bat("ds200-c1", "spark/job_cham_diem.py", "--out", O, "--watermark", a.wm1, "--trigger", "1 second", "--max-offsets", "50000")
    cho(lambda: os.path.exists(f"{d}/chk_scored/metadata"), 180, "job 1 không lên")
    r = sh(DC + ["run", "-d", "--name", "ds200-c-phat", "producer", "producer/replay.py", "--input", "/data/bronze/pm25_raw.parquet", "--city", "hanoi", "--start", "2024-02-01", "--end", "2025-05-01",
                 "--speed", str(a.speed), "--p-reorder", "0.05", "--reorder-max", "3", "--p-late", "0.01", "--late-max", "48", "--p-dup", "0.02", "--dup-max", "6", "--n-bad", "25", "--seed", "42",
                 "--manifest", f"{O}/manifest.parquet"]); assert r.returncode == 0, r.stdout
    cho(lambda: os.path.exists(f"{d}/scored/_spark_metadata/0"), 180, "job 1 chưa ghi batch đầu")
    bat("ds200-c2", "spark/job_lan_can.py", "--out", O, "--watermark", a.wm2, "--trigger", "1 second")
    cho(lambda: os.path.exists(f"{d}/final/_spark_metadata/0"), 240, "job 2 chưa ghi batch đầu")
    bat("ds200-c3", "spark/job_du_bao.py", "--out", O, "--trigger", "1 second", "--max-files", str(a.max_files_3))
    r = sh(["docker", "wait", "ds200-c-phat"], timeout=3600); assert r.stdout.strip() == "0", sh(["docker", "logs", "--tail", "20", "ds200-c-phat"]).stdout
    mf = json.load(open(f"{d}/manifest.json")); can = mf["thong_diep_hop_le_da_gui"] + mf["thong_diep_hong"]
    cho(lambda: sum(json.loads(l)["numInputRows"] for l in open(f"{d}/progress_job1.jsonl")) >= can, 600, "job 1 chưa đọc hết")
    def yen():          # không còn file dự báo mới trong 20 giây
        fs = glob.glob(f"{d}/forecast/batch-*.parquet"); return bool(fs) and time.time() - max(os.path.getmtime(f) for f in fs) > 20
    cho(yen, 600, "job 3 chưa xong")
    song = {c: sh(["docker", "inspect", "-f", "{{.State.Running}}", c]).stdout.strip() for c in CT[:3]}
    sh(["docker", "kill"] + CT[:3]); sh(["docker", "rm", "-f"] + CT)
    r = sh(DC + ["run", "--rm", "spark", "spark/doc_topic.py", "--out", f"{O}/topic"]); assert r.returncode == 0, r.stdout[-2000:]
    o = {"lan": k, "speed": a.speed, "max_files_job3": a.max_files_3, "watermark_job1": a.wm1, "watermark_job2": a.wm2, "con_song_luc_dung": song, **do(d)}
    json.dump(o, open(f"{d}/so_do.json", "w"), ensure_ascii=False, indent=1); print(json.dumps(o, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    sh(["docker", "compose", "up", "-d", "kafka"])
    for k in range(1, a.lap + 1):
        try: chay(k)
        except Exception as e: print("LỖI lần", k, str(e)[:3000], flush=True); sh(["docker", "rm", "-f"] + CT)
    print("XONG CHUỖI", flush=True)
