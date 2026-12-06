"""Bước 7, RQ1: giết Spark ở nhiều thời điểm rồi khởi động lại cùng checkpoint; so đầu ra với lần chạy không sự cố theo khoá.

Dùng:  python3 scripts/buoc7/khoi_phuc.py [--chi silver,scored,final,forecast] [--lai]
Bốn job được thử, mỗi job một lần chạy chuẩn và nhiều lần có sự cố (thư mục data/buoc7/kp/<job>_<kịch bản>):
  silver   job_lam_sach.py  Kafka → khử trùng + watermark → sink file;  kèm nhánh dead letter ghi ra sink Kafka
  scored   job_cham_diem.py Kafka → applyInPandasWithState (kho trạng thái) → sink file
  final    job_lan_can.py   nguồn file → gom theo giờ → sink file
  forecast job_du_bao.py    nguồn file → foreachBatch tự ghi file theo batch_id
Điểm giết (theo dõi thư mục checkpoint và sink 5 ms một lần, thấy điều kiện là `docker kill` = SIGKILL):
  commit:k   vừa commit xong batch k (giữa hai batch)
  offsets:k  batch k đã ghi offsets (đã chốt sẽ đọc gì) nhưng chưa commit
  ghi:k      batch k đang ghi sink: đã có file dữ liệu của batch nằm trong thư mục ra nhưng sink chưa ghi nhận
  meta:k     sink đã ghi nhận batch k nhưng checkpoint chưa commit
  dl:k       (riêng silver) nhánh dead letter đã ghi offsets batch k nhưng chưa commit
Trạng thái thật lúc chết được ghi lại (điều kiện chỉ là lúc ra lệnh; container chết sau đó vài chục ms).
Kết quả: data/buoc7/kp/ket_qua.json
"""
import argparse, glob, json, os, shutil, subprocess, sys, time, urllib.parse
import pandas as pd

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); os.chdir(GOC)
ap = argparse.ArgumentParser(); ap.add_argument("--chi", default="silver,scored,final,forecast"); ap.add_argument("--lai", action="store_true")
ap.add_argument("--nguon-final", default="data/stream_out/b6/final")
a = ap.parse_args()
KP = "data/buoc7/kp"; DC = ["docker", "compose", "--profile", "tools"]; TEN = "ds200-kp"


def sh(cmd, env=None, **kw):
    return subprocess.run(cmd, env={**os.environ, **(env or {})}, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, **kw)


def so_lon_nhat(d):
    try: x = [int(f.split(".")[0]) for f in os.listdir(d) if f.split(".")[0].isdigit() and not f.startswith(".") and not f.endswith(".tmp")]
    except FileNotFoundError: return -1
    return max(x) if x else -1


def file_da_ghi_nhan(sink):
    """danh sách file mà sink file của Spark đã ghi nhận trong _spark_metadata (đây là thứ Spark đọc; file ngoài danh sách là rác của batch dở)"""
    ra = set()
    for f in glob.glob(f"{sink}/_spark_metadata/*"):
        if os.path.basename(f).startswith(".") or f.endswith(".tmp"): continue
        try: dong = open(f).read().split("\n")[1:]
        except Exception: continue
        for l in dong:
            if l.strip():
                try: p = urllib.parse.unquote(json.loads(l)["path"].replace("file://", ""))
                except Exception: continue
                ra.add(p[1:] if p.startswith("/data/") else p)
    return ra


def moi_file(sink): return set(glob.glob(f"{sink}/**/part-*.parquet", recursive=True))


def trang_thai(chk, sink, loai):
    o = {"offsets": so_lon_nhat(f"{chk}/offsets"), "commits": so_lon_nhat(f"{chk}/commits")}
    if loai == "forecast":
        o["sink"] = max([int(os.path.basename(f)[6:12]) for f in glob.glob(f"{sink}/batch-*.parquet")] or [-1]); o["file_dang_ghi"] = len(glob.glob(f"{sink}/.tam-*"))
    else:
        o["sink"] = so_lon_nhat(f"{sink}/_spark_metadata"); o["file_chua_ghi_nhan"] = len(moi_file(sink) - file_da_ghi_nhan(sink))
    return o


def cho_va_giet(d, cfg, dk, han=600):
    kieu, k = dk.split(":"); k = int(k); chk = f"{d}/{cfg['chk']}"; sink = f"{d}/{cfg['sink']}"; t0 = time.time(); kip = False
    while time.time() - t0 < han:
        if kieu == "dl": of, co = so_lon_nhat(f"{d}/chk_deadletter/offsets"), so_lon_nhat(f"{d}/chk_deadletter/commits")
        else: of, co = so_lon_nhat(f"{chk}/offsets"), so_lon_nhat(f"{chk}/commits")
        if kieu == "commit": dat = co >= k
        elif kieu in ("offsets", "dl"): dat = of >= k and co < of
        elif kieu == "ghi":
            dat = False
            if of >= k and co < of:
                if cfg["loai"] == "forecast": dat = bool(glob.glob(f"{sink}/.tam-*"))
                else: dat = so_lon_nhat(f"{sink}/_spark_metadata") < of and bool(moi_file(sink) - file_da_ghi_nhan(sink))
        elif kieu == "meta":
            sk = max([int(os.path.basename(f)[6:12]) for f in glob.glob(f"{sink}/batch-*.parquet")] or [-1]) if cfg["loai"] == "forecast" else so_lon_nhat(f"{sink}/_spark_metadata")
            dat = sk >= k and co < sk
        if dat: kip = True; break
        if sh(["docker", "inspect", "-f", "{{.State.Running}}", TEN]).stdout.strip() != "true" and time.time() - t0 > 5: break
        time.sleep(0.005)
    sh(["docker", "kill", TEN]); time.sleep(0.5)
    tt = trang_thai(chk, sink, cfg["loai"]); tt["kip_dieu_kien"] = kip
    if cfg["loai"] == "silver": tt["dl_offsets"] = so_lon_nhat(f"{d}/chk_deadletter/offsets"); tt["dl_commits"] = so_lon_nhat(f"{d}/chk_deadletter/commits")
    sh(["docker", "rm", "-f", TEN]); return tt


def chay_job(d, cfg, nen):
    sh(["docker", "rm", "-f", TEN])
    r = sh(DC + ["run"] + (["-d"] if nen else ["--rm"]) + ["--name", TEN, "spark", cfg["job"], "--out", "/" + d] + cfg["tham_so"])
    assert r.returncode == 0, r.stdout[-3000:]
    return r


def so_dead_letter():
    r = sh(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092", "--topic", "pm25.deadletter"])
    return sum(int(l.split(":")[2]) for l in r.stdout.strip().split("\n") if l.count(":") == 2)


def doc(d, cfg, cach):
    sink = f"{d}/{cfg['sink']}"
    if cfg["loai"] == "forecast": fs = sorted(glob.glob(f"{sink}/batch-*.parquet"))
    else: fs = sorted(file_da_ghi_nhan(sink)) if cach == "nhat_ky" else sorted(moi_file(sink))
    ds = []; hong = 0
    for f in fs:
        try: ds.append(pd.read_parquet(f))
        except Exception: hong += 1          # file bị cắt cụt vì Spark chết giữa lúc ghi
    doc.hong = hong; x = pd.concat(ds, ignore_index=True)
    return x.drop(columns=[c for c in ("batch_id", "luc_tao", "partition", "offset", "kafka_ts") if c in x]), len(fs)


def so_sanh(chuan, thu, khoa):
    cot = [c for c in chuan.columns if c not in khoa]
    o = {"dong_chuan": len(chuan), "dong": len(thu), "khoa_lap": int(thu.duplicated(khoa).sum())}
    m = chuan.merge(thu.drop_duplicates(khoa), on=khoa, how="outer", suffixes=("_a", "_b"), indicator=True)
    o["khoa_thieu"] = int((m._merge == "left_only").sum()); o["khoa_thua"] = int((m._merge == "right_only").sum())
    ca = m[m._merge == "both"]; khac = 0
    for c in cot:
        x, y = ca[c + "_a"], ca[c + "_b"]; khac += int((~((x == y) | (x.isna() & y.isna()))).sum())
    o["o_khac_gia_tri"] = khac; o["dat"] = o["dong"] == o["dong_chuan"] and not (o["khoa_lap"] or o["khoa_thieu"] or o["khoa_thua"] or khac)
    return o


CFG = {
    "silver": {"loai": "silver", "job": "spark/job_lam_sach.py", "tham_so": ["--watermark", "6 hours", "--max-offsets", "200"], "chk": "chk_silver", "sink": "silver",
               "khoa": ["sensor_id", "event_time"], "kich_ban": [["commit:5"], ["offsets:20"], ["ghi:35"], ["meta:50"], ["dl:30"], ["ghi:10", "commit:40", "ghi:60"]]},
    "scored": {"loai": "file", "job": "spark/job_cham_diem.py", "tham_so": ["--watermark", "72 hours", "--max-offsets", "200"], "chk": "chk_scored", "sink": "scored",
               "khoa": ["sensor_id", "event_hour"], "kich_ban": [["commit:8"], ["offsets:25"], ["ghi:40"], ["meta:55"], ["ghi:15", "offsets:45"]]},
    "final": {"loai": "file", "job": "spark/job_lan_can.py", "tham_so": ["--max-files", "4"], "chk": "chk_final", "sink": "final",
              "khoa": ["sensor_id", "event_hour"], "kich_ban": [["commit:3"], ["ghi:8"], ["meta:12"]]},
    "forecast": {"loai": "forecast", "job": "spark/job_du_bao.py", "tham_so": [], "chk": "chk_forecast", "sink": "forecast",
                 "khoa": ["sensor_id", "event_hour", "mo_hinh"], "kich_ban": [["commit:5"], ["offsets:20"], ["ghi:35"], ["meta:50"], ["ghi:10", "ghi:30", "meta:45"]]},
}


def chuan_bi(d, loai):
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    if loai == "final": shutil.copytree(f"{KP}/scored_chuan/scored", f"{d}/scored", copy_function=shutil.copy2, ignore=shutil.ignore_patterns("_spark_metadata"))     # bỏ nhật ký sink cũ (nó trỏ đường dẫn tuyệt đối về thư mục gốc); giữ nguyên giờ sửa file để thứ tự đọc giống nhau
    if loai == "forecast": shutil.copytree(a.nguon_final, f"{d}/final", copy_function=shutil.copy2, ignore=shutil.ignore_patterns("_spark_metadata"))


def main():
    os.makedirs(KP, exist_ok=True); kq_file = f"{KP}/ket_qua.json"
    KQ = json.load(open(kq_file)) if os.path.exists(kq_file) and not a.lai else {}
    chi = a.chi.split(",")
    if "silver" in chi or "scored" in chi:
        sh(["docker", "compose", "up", "-d", "kafka"])
        if True:          # luôn nạp lại topic (cùng seed nên cùng nội dung, cùng offset) vì thí nghiệm khác có thể đã tạo lại topic
            r = sh(DC + ["run", "--rm", "init-topics"], {"PARTITIONS": "4"}); assert "PartitionCount: 4" in r.stdout, r.stdout[-500:]
            r = sh(DC + ["run", "--rm", "producer", "producer/replay.py", "--city", "hanoi", "--start", "2024-10-01", "--end", "2024-11-01", "--speed", "0",
                         "--p-reorder", "0.05", "--reorder-max", "3", "--p-late", "0.01", "--late-max", "48", "--p-dup", "0.02", "--dup-max", "6", "--n-bad", "500",
                         "--seed", "42", "--manifest", f"/{KP}/manifest.parquet"]); assert r.returncode == 0, r.stdout[-2000:]
        print("dữ liệu thử:", open(f"{KP}/manifest.json").read()[:300], flush=True)
    for loai in chi:
        cfg = CFG[loai]; d0 = f"{KP}/{loai}_chuan"; KQ.setdefault(loai, {})
        if "chuan" not in KQ[loai]:
            chuan_bi(d0, loai); dl0 = so_dead_letter() if loai == "silver" else 0; t0 = time.time(); chay_job(d0, cfg, False)
            x, nf = doc(d0, cfg, "nhat_ky"); y, nf2 = doc(d0, cfg, "thu_muc")
            KQ[loai]["chuan"] = {"dong": len(x), "khoa_lap": int(x.duplicated(cfg["khoa"]).sum()), "so_file": nf, "so_file_trong_thu_muc": nf2, "so_batch": so_lon_nhat(f"{d0}/{cfg['chk']}/commits") + 1,
                                 "giay": round(time.time() - t0, 1), **({"dead_letter_them": so_dead_letter() - dl0} if loai == "silver" else {})}
            print(loai, "chuẩn", KQ[loai]["chuan"], flush=True); json.dump(KQ, open(kq_file, "w"), ensure_ascii=False, indent=1)
        chuan, _ = doc(d0, cfg, "nhat_ky")
        if loai == "forecast":          # đối chiếu thêm với dự báo đã có của bước 6 (chạy trên cùng kho)
            b6 = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(os.path.dirname(a.nguon_final) + "/forecast/batch-*.parquet"))]).drop(columns=["batch_id", "luc_tao"])
            KQ[loai]["chuan_so_voi_buoc6"] = so_sanh(b6, chuan, cfg["khoa"])
        for kb in cfg["kich_ban"]:
            ten = "+".join(kb).replace(":", ""); d = f"{KP}/{loai}_{ten}"
            if ten in KQ[loai]: continue
            chuan_bi(d, loai); dl0 = so_dead_letter() if loai == "silver" else 0; chet = []
            for dk in kb:
                chay_job(d, cfg, True); chet.append({"dieu_kien": dk, **cho_va_giet(d, cfg, dk)})
            chay_job(d, cfg, False)          # lần cuối chạy tới hết
            x, nf = doc(d, cfg, "nhat_ky"); o = {"luc_chet": chet, "theo_nhat_ky_sink": so_sanh(chuan, x, cfg["khoa"]), "so_batch": so_lon_nhat(f"{d}/{cfg['chk']}/commits") + 1}
            if cfg["loai"] != "forecast":
                y, nf2 = doc(d, cfg, "thu_muc"); o["doc_thang_thu_muc"] = so_sanh(chuan, y, cfg["khoa"]); o["file_rac"] = nf2 - nf; o["file_rac_khong_doc_duoc"] = doc.hong
            if loai == "silver": o["dead_letter_them"] = so_dead_letter() - dl0; o["dead_letter_lap"] = o["dead_letter_them"] - KQ[loai]["chuan"]["dead_letter_them"]
            KQ[loai][ten] = o; json.dump(KQ, open(kq_file, "w"), ensure_ascii=False, indent=1)
            print(loai, ten, "| chết:", [(c["dieu_kien"], c["kip_dieu_kien"], c["offsets"], c["commits"], c["sink"]) for c in chet], "| theo nhật ký:", o["theo_nhat_ky_sink"]["dat"],
                  "| đọc thẳng:", o.get("doc_thang_thu_muc", {}).get("dat"), "| rác:", o.get("file_rac"), "| DL lặp:", o.get("dead_letter_lap"), flush=True)
            if o["theo_nhat_ky_sink"]["dat"] and loai != "scored": shutil.rmtree(d, ignore_errors=True)
    print("XONG KHÔI PHỤC", flush=True)


if __name__ == "__main__": main()
