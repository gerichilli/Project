"""Bước 7, RQ2: lưới số partition Kafka × số lõi Spark, mỗi cấu hình lặp lại nhiều lần. Chạy tự động, ghi số đo ra file.

Dùng:  python3 scripts/buoc7/luoi.py [--partitions 1,2,4,8] [--loi 1,2,4] [--lap 3] [--ra luoi] [--lich ...] [--lai]
Mỗi lần chạy (thư mục data/buoc7/<ra>/p{P}_c{C}_r{k}):
  1. tạo lại topic với P partition;  2. bật job làm sạch (job_lam_sach.py, trigger 1 giây) với C lõi;
  3. bộ phát tải (phat_tai.py) gửi theo thang tốc độ tăng dần rồi xả một lượng lớn;  4. chờ Spark đọc hết, dừng;
  5. tính số đo → so_do.json, xoá đầu ra Parquet và checkpoint cho nhẹ đĩa (giữ nhật ký tiến độ).
Chạy lại thì bỏ qua lần nào đã có so_do.json (trừ khi --lai). Thứ tự cấu hình được xáo theo vòng lặp để trôi dạt của máy
không dồn vào một cấu hình.
"""
import argparse, glob, json, os, shutil, subprocess, sys, time
import numpy as np, pandas as pd

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); os.chdir(GOC)
ap = argparse.ArgumentParser()
ap.add_argument("--partitions", default="1,2,4,8"); ap.add_argument("--loi", default="1,2,4"); ap.add_argument("--lap", type=int, default=3)
ap.add_argument("--ra", default="luoi")
ap.add_argument("--lich", default="5000:10,20000:10,40000:10,80000:10,120000:10,160000:10,200000:10,0:2000000", help="chặng đầu là khởi động, bị loại khỏi số đo")
ap.add_argument("--max-offsets", type=int, default=300000)
ap.add_argument("--job", default="spark/job_lam_sach.py"); ap.add_argument("--watermark", default="6 hours")
ap.add_argument("--replicas", type=int, default=192)
ap.add_argument("--lai", action="store_true"); ap.add_argument("--giu", action="store_true", help="giữ lại đầu ra Parquet và checkpoint")
a = ap.parse_args()
DC = ["docker", "compose", "--profile", "tools"]


def sh(cmd, env=None, **kw):
    return subprocess.run(cmd, env={**os.environ, **(env or {})}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, **kw)


def tien_do(d):
    try: return [json.loads(l) for l in open(f"{d}/progress.jsonl")]
    except FileNotFoundError: return []


def ms(s): return pd.Timestamp(s).tz_localize(None).value / 1e9


def do(d, max_offsets):
    """tính số đo của một lần chạy từ nhật ký tiến độ của Spark, nhật ký bộ phát và đầu ra silver"""
    nk = json.load(open(f"{d}/phat.json")); pr = [p for p in tien_do(d) if p["numInputRows"] > 0]
    topic = list(pr[0]["sources"][0]["endOffset"])[0]
    b = pd.DataFrame({"batch": [p["batchId"] for p in pr], "bat_dau": [ms(p["timestamp"]) for p in pr],
                      "ms": [p["durationMs"]["triggerExecution"] for p in pr], "n": [p["numInputRows"] for p in pr]})
    b["ket_thuc"] = b.bat_dau + b.ms / 1000
    for k in ("addBatch", "latestOffset", "queryPlanning", "walCommit", "commitOffsets"):
        b["ms_" + k] = [p["durationMs"].get(k, 0) for p in pr]
    s = pd.read_parquet(f"{d}/silver", columns=["partition", "offset", "kafka_ts"])
    s["gui"] = s.kafka_ts.astype("datetime64[ns]").astype("int64") / 1e9
    s["ket_thuc"] = np.nan
    for part, g in s.groupby("partition"):
        moc = np.array([p["sources"][0]["endOffset"][topic][str(part)] for p in pr])
        vt = np.searchsorted(moc, g.offset.values, side="right")
        s.loc[g.index, "ket_thuc"] = b.ket_thuc.values[np.minimum(vt, len(b) - 1)]
    s["tre"] = s.ket_thuc - s.gui
    q = lambda x: {k: round(float(np.percentile(x, v)), 3) for k, v in (("p50", 50), ("p95", 95), ("p99", 99))} if len(x) else {}
    chang = []
    for i, c in enumerate(nk["chang"]):
        g = s[(s.gui >= c["tu"]) & (s.gui <= c["den"])]; dai = c["den"] - c["tu"]
        xl = b[(b.ket_thuc > c["tu"]) & (b.ket_thuc <= c["den"])]
        o = {"chang": i, "toc_do_dat": c["toc_do_dat"], "toc_do_thuc": c["toc_do_thuc"], "so_gui": c["so_gui"], "so_ra": int(len(g)), "giay": round(dai, 2),
             "khoi_dong": i == 0, **q(g.tre.values)}
        if len(g):
            o["tre_max"] = round(float(g.tre.max()), 3)
            for ten, lo, hi in (("p50_dau", 0, .25), ("p50_cuoi", .75, 1)):
                h = g[(g.gui >= c["tu"] + lo * dai) & (g.gui <= c["tu"] + hi * dai)]; o[ten] = round(float(h.tre.median()), 3) if len(h) else None
            # hàng tồn cuối chặng: đã gửi tới lúc đó trừ đã xử lý xong tới lúc đó
            da_gui = sum(x["so_gui"] for x in nk["chang"][:i + 1]); o["ton_cuoi_chang"] = int(da_gui - b[b.ket_thuc <= c["den"]].n.sum())
            o["batch_ms_p50"] = float(xl.ms.median()) if len(xl) else None
            o["xu_ly_moi_giay"] = round(float(xl.n.sum() / dai), 1)
        chang.append(o)
    # năng lực xử lý: các batch đầy (đọc đúng trần maxOffsetsPerTrigger) trong pha xả, bỏ batch đầy đầu tiên
    day = b[b.n >= 0.99 * max_offsets].iloc[1:]
    nang_luc = round(float(day.n.sum() / (day.ms.sum() / 1000)), 1) if len(day) else None
    tp = {k: round(float(day["ms_" + k].sum() / day.ms.sum()), 3) for k in ("addBatch", "latestOffset", "queryPlanning", "walCommit", "commitOffsets")} if len(day) else {}
    roi = sum(st.get("numRowsDroppedByWatermark", 0) for p in pr for st in p.get("stateOperators", []))
    return {"so_gui": nk["tong"], "so_doc": int(b.n.sum()), "so_ra": int(len(s)), "khoa_lap": int(s.duplicated(["partition", "offset"]).sum()),
            "loai_boi_watermark": int(roi), "so_batch": int(len(b)), "nang_luc_tin_moi_giay": nang_luc, "so_batch_day": int(len(day)),
            "ti_trong_thoi_gian_batch_day": tp, "chang": chang}


def chay(P, C, k):
    ten = f"p{P}_c{C}_r{k}"; d = f"data/buoc7/{a.ra}/{ten}"; trong = f"/data/buoc7/{a.ra}/{ten}"
    if os.path.exists(f"{d}/so_do.json") and not a.lai: print("bỏ qua", ten, flush=True); return
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d); t0 = time.time()
    sh(["docker", "rm", "-f", "ds200-b7", "ds200-b7-tai"])
    r = sh(DC + ["run", "--rm", "init-topics"], {"PARTITIONS": str(P)}); assert "PartitionCount: %d" % P in r.stdout, r.stdout[-500:]
    r = sh(DC + ["run", "-d", "--name", "ds200-b7", "spark", a.job, "--out", trong, "--watermark", a.watermark, "--trigger", "1 second",
                 "--max-offsets", str(a.max_offsets), "--no-deadletter"], {"SPARK_CORES": str(C)}); assert r.returncode == 0, r.stdout
    r = sh(DC + ["run", "-d", "--name", "ds200-b7-tai", "producer", "producer/phat_tai.py", "--lich", a.lich, "--replicas", str(a.replicas),
                 "--nhat-ky", f"{trong}/phat.json", "--cho-file", f"{trong}/bat_dau"]); assert r.returncode == 0, r.stdout
    han = time.time() + 180
    while time.time() < han:
        if os.path.exists(f"{d}/chk_silver/metadata") and "đã soạn" in sh(["docker", "logs", "ds200-b7-tai"]).stdout: break
        time.sleep(1)
    else: raise RuntimeError("Spark hoặc bộ phát không sẵn sàng sau 180 giây\n" + sh(["docker", "logs", "--tail", "30", "ds200-b7"]).stdout)
    time.sleep(5); open(f"{d}/bat_dau", "w").close()
    r = sh(["docker", "wait", "ds200-b7-tai"], timeout=1200); assert r.stdout.strip() == "0", sh(["docker", "logs", "--tail", "20", "ds200-b7-tai"]).stdout
    tong = json.load(open(f"{d}/phat.json"))["tong"]; han = time.time() + 900
    while time.time() < han:
        if sum(p["numInputRows"] for p in tien_do(d)) >= tong: break
        if sh(["docker", "inspect", "-f", "{{.State.Running}}", "ds200-b7"]).stdout.strip() != "true":
            raise RuntimeError("Spark chết giữa chừng\n" + sh(["docker", "logs", "--tail", "40", "ds200-b7"]).stdout)
        time.sleep(1)
    else: raise RuntimeError("Spark chưa đọc hết sau 900 giây")
    time.sleep(3); sh(["docker", "kill", "ds200-b7"]); sh(["docker", "rm", "-f", "ds200-b7", "ds200-b7-tai"])
    o = {"ten": ten, "partitions": P, "loi": C, "lan": k, "job": a.job, "lich": a.lich, "max_offsets": a.max_offsets, "luc": time.strftime("%Y-%m-%d %H:%M:%S"),
         **do(d, a.max_offsets), "giay_ca_lan": round(time.time() - t0, 1)}
    json.dump(o, open(f"{d}/so_do.json", "w"), ensure_ascii=False, indent=1)
    if not a.giu:
        for x in ("silver", "chk_silver"): shutil.rmtree(f"{d}/{x}", ignore_errors=True)
    print(ten, "năng lực", o["nang_luc_tin_moi_giay"], "| p50 theo chặng", [c.get("p50") for c in o["chang"]], "| tồn", [c.get("ton_cuoi_chang") for c in o["chang"]],
          "|", o["giay_ca_lan"], "s", flush=True)


if __name__ == "__main__":
    sh(["docker", "compose", "up", "-d", "kafka"])
    Ps = [int(x) for x in a.partitions.split(",")]; Cs = [int(x) for x in a.loi.split(",")]
    for k in range(1, a.lap + 1):
        ch = [(P, C) for P in Ps for C in Cs]; np.random.default_rng(k).shuffle(ch)
        for P, C in ch:
            for thu in range(2):
                try: chay(int(P), int(C), k); break
                except Exception as e:
                    print("LỖI", P, C, k, "lần thử", thu + 1, str(e)[:1500], flush=True)
    print("XONG LƯỚI", flush=True)
