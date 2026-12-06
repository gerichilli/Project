"""Bước 7: gom mọi so_do.json của lưới, chuỗi ba job và thí nghiệm khôi phục → data/buoc7/tong_hop.json + hình hinh/buoc7/*.png

Dùng: python3 scripts/buoc7/tong_hop.py
Throughput bền vững của một lần chạy = mức phát cao nhất mà ở đó VÀ ở mọi mức thấp hơn hệ thống còn theo kịp:
  độ trễ trung vị của phần tư cuối chặng không cao hơn phần tư đầu quá 0,5 giây (không dồn hàng) và không quá 3 giây.
"""
import glob, json, os
import numpy as np, pandas as pd, matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))); os.chdir(GOC); os.makedirs("hinh/buoc7", exist_ok=True)
MAU = {1: "#9aa5b1", 2: "#2563eb", 4: "#d97706"}


def theo_kip(c): return c.get("p50_cuoi") is not None and c["p50_cuoi"] - c["p50_dau"] <= 0.5 and c["p50_cuoi"] <= 3.0


dong = []; chang = []
for f in sorted(glob.glob("data/buoc7/luoi/*/so_do.json")):
    o = json.load(open(f)); ben = 0
    for c in o["chang"]:
        if c["khoi_dong"] or c["toc_do_dat"] == 0: continue
        chang.append({"partitions": o["partitions"], "loi": o["loi"], "lan": o["lan"], "toc_do": c["toc_do_dat"], "toc_do_thuc": c["toc_do_thuc"], "theo_kip": theo_kip(c),
                      **{k: c.get(k) for k in ("p50", "p95", "p99", "tre_max", "p50_dau", "p50_cuoi", "ton_cuoi_chang", "batch_ms_p50")}})
    for c in [x for x in chang if (x["partitions"], x["loi"], x["lan"]) == (o["partitions"], o["loi"], o["lan"])]:
        if c["theo_kip"]: ben = c["toc_do"]
        else: break
    dong.append({"partitions": o["partitions"], "loi": o["loi"], "lan": o["lan"], "nang_luc": o["nang_luc_tin_moi_giay"], "so_batch_day": o["so_batch_day"], "ben_vung": ben,
                 "so_gui": o["so_gui"], "so_ra": o["so_ra"], "loai_boi_watermark": o["loai_boi_watermark"], "khoa_lap": o["khoa_lap"], "addBatch": o["ti_trong_thoi_gian_batch_day"].get("addBatch")})
L = pd.DataFrame(dong); C = pd.DataFrame(chang); TH = {}
if len(L):
    g = L.groupby(["partitions", "loi"])
    bang = g.agg(so_lan=("lan", "count"), nang_luc_tb=("nang_luc", "mean"), nang_luc_min=("nang_luc", "min"), nang_luc_max=("nang_luc", "max"),
                 ben_vung_min=("ben_vung", "min"), ben_vung_trung_vi=("ben_vung", "median"), ben_vung_max=("ben_vung", "max")).reset_index()
    bang["nang_luc_cv_pct"] = (g.nang_luc.std().values / g.nang_luc.mean().values * 100)
    goc = bang[(bang.partitions == 1) & (bang.loi == 1)].nang_luc_tb
    if len(goc): bang["tang_toc_so_voi_1x1"] = bang.nang_luc_tb / goc.iloc[0]
    tre = C.groupby(["partitions", "loi", "toc_do"]).agg(p50=("p50", "median"), p95=("p95", "median"), p99=("p99", "median"), p99_xau_nhat=("p99", "max"), so_lan_theo_kip=("theo_kip", "sum"), so_lan=("lan", "count")).reset_index()
    TH["luoi"] = {"so_lan_chay": int(len(L)), "tong_thong_diep": int(L.so_gui.sum()), "tong_ra": int(L.so_ra.sum()), "tong_loai_boi_watermark": int(L.loai_boi_watermark.sum()), "tong_khoa_lap": int(L.khoa_lap.sum()),
                  "bang": json.loads(bang.round(2).to_json(orient="records")), "do_tre": json.loads(tre.round(3).to_json(orient="records")), "tung_lan": json.loads(L.round(1).to_json(orient="records"))}
    Ps = sorted(L.partitions.unique()); Cs = sorted(L.loi.unique())
    # hình 1: năng lực xử lý và throughput bền vững
    fig, ax = plt.subplots(1, 2, figsize=(11, 4)); w = .26; x = np.arange(len(Ps))
    for i, c in enumerate(Cs):
        b = bang[bang.loi == c].set_index("partitions").reindex(Ps)
        ax[0].bar(x + (i - (len(Cs) - 1) / 2) * w, b.nang_luc_tb / 1000, w, color=MAU[c], label=f"{c} lõi")
        for j, P in enumerate(Ps):
            v = L[(L.partitions == P) & (L.loi == c)].nang_luc / 1000; ax[0].plot([x[j] + (i - (len(Cs) - 1) / 2) * w] * len(v), v, "k.", ms=4)
        ax[1].plot(x, b.ben_vung_trung_vi / 1000, "o-", color=MAU[c], label=f"{c} lõi")
        ax[1].fill_between(x, b.ben_vung_min / 1000, b.ben_vung_max / 1000, color=MAU[c], alpha=.15)
    ax[0].set_title("Năng lực xử lý khi có hàng tồn (cột: trung bình, chấm: từng lần)"); ax[0].set_ylabel("nghìn thông điệp/giây")
    ax[1].set_title("Throughput bền vững (trung vị, dải min–max của 3 lần)"); ax[1].set_ylabel("nghìn thông điệp/giây")
    for a_ in ax: a_.set_xticks(x); a_.set_xticklabels(Ps); a_.set_xlabel("số partition Kafka"); a_.grid(axis="y", alpha=.3); a_.legend(frameon=False)
    plt.tight_layout(); plt.savefig("hinh/buoc7/throughput.png", dpi=150); plt.close()
    # hình 2: độ trễ theo mức tải, mỗi ô một số partition
    fig, ax = plt.subplots(1, len(Ps), figsize=(3.4 * len(Ps), 3.8), sharey=True)
    for a_, P in zip(np.atleast_1d(ax), Ps):
        for c in Cs:
            t = tre[(tre.partitions == P) & (tre.loi == c)]
            a_.plot(t.toc_do / 1000, t.p50, "o-", color=MAU[c], label=f"{c} lõi, p50"); a_.plot(t.toc_do / 1000, t.p99, "x--", color=MAU[c], lw=1, label=f"{c} lõi, p99")
        a_.set_yscale("log"); a_.set_title(f"{P} partition"); a_.set_xlabel("tải (nghìn thông điệp/giây)"); a_.grid(alpha=.3, which="both")
    np.atleast_1d(ax)[0].set_ylabel("độ trễ đầu-cuối (giây, thang log)"); np.atleast_1d(ax)[-1].legend(frameon=False, fontsize=7)
    plt.tight_layout(); plt.savefig("hinh/buoc7/do_tre.png", dpi=150); plt.close()

for ten in sorted(set(os.path.basename(os.path.dirname(os.path.dirname(f))) for f in glob.glob("data/buoc7/chuoi*/r*/so_do.json"))):
    rs = [json.load(open(f)) for f in sorted(glob.glob(f"data/buoc7/{ten}/r*/so_do.json"))]
    tv = lambda k, q: round(float(np.median([r[k][q] for r in rs])), 2)
    TH[ten] = {"so_lan": len(rs), "max_files_job3": rs[0].get("max_files_job3", 4), "speed": rs[0]["speed"],
               **{k: {q: tv(k, q) for q in ("p50", "p95", "p99", "max")} for k in ("tre_dau_cuoi_s", "kafka_den_job1_s", "job1_den_job2_s", "job2_den_job3_s")},
               "tre_dau_cuoi_p50_tung_lan": [r["tre_dau_cuoi_s"]["p50"] for r in rs], "tre_dau_cuoi_p99_tung_lan": [r["tre_dau_cuoi_s"]["p99"] for r in rs],
               "co_du_bao_tung_lan": [r["co_du_bao"] for r in rs], "du_bao_khoa_lap": [r["du_bao_khoa_lap"] for r in rs],
               "batch_s_trung_vi": {j: round(float(np.median([r["batch_s_trung_vi"][j] for r in rs])), 3) for j in ("job1", "job2", "job3")},
               "job3_gio_moi_moi_batch": float(np.median([r["job3_gio_moi_moi_batch_trung_vi"] for r in rs]))}
ch = [k for k in TH if k.startswith("chuoi")]
if ch:
    fig, ax = plt.subplots(figsize=(7.5, 0.9 + 0.7 * len(ch))); day = np.zeros(len(ch))
    for k, t, m in (("kafka_den_job1_s", "Kafka → job 1 ghi xong", "#9aa5b1"), ("job1_den_job2_s", "job 1 → job 2 ghi xong", "#2563eb"), ("job2_den_job3_s", "job 2 → job 3 có dự báo", "#d97706")):
        v = np.array([TH[c][k]["p50"] for c in ch]); ax.barh(range(len(ch)), v, left=day, color=m, label=t); day += v
    ax.set_yticks(range(len(ch))); ax.set_yticklabels([f"job 3 đọc {TH[c]['max_files_job3']} file/batch" for c in ch]); ax.set_xlabel("độ trễ trung vị từng chặng (giây thực)"); ax.set_xscale("log")
    ax.legend(frameon=False, fontsize=8, ncol=3, loc="upper center", bbox_to_anchor=(.5, 1.35)); ax.grid(axis="x", alpha=.3, which="both")
    plt.tight_layout(); plt.savefig("hinh/buoc7/do_tre_chuoi.png", dpi=150); plt.close()

if os.path.exists("data/buoc7/kp/ket_qua.json"):
    K = json.load(open("data/buoc7/kp/ket_qua.json")); kp = []
    for job, v in K.items():
        for ten, o in v.items():
            if "luc_chet" not in o: continue
            kp.append({"job": job, "kich_ban": ten, "so_lan_giet": len(o["luc_chet"]),
                       "trang_thai_luc_chet": "; ".join(f"offsets {c['offsets']}, commits {c['commits']}, sink {c['sink']}, file dở {c.get('file_chua_ghi_nhan', c.get('file_dang_ghi'))}" for c in o["luc_chet"]),
                       "dong_chuan": o["theo_nhat_ky_sink"]["dong_chuan"], "dong": o["theo_nhat_ky_sink"]["dong"], "khoa_thieu": o["theo_nhat_ky_sink"]["khoa_thieu"], "khoa_thua": o["theo_nhat_ky_sink"]["khoa_thua"],
                       "khoa_lap": o["theo_nhat_ky_sink"]["khoa_lap"], "o_khac": o["theo_nhat_ky_sink"]["o_khac_gia_tri"], "dat": o["theo_nhat_ky_sink"]["dat"],
                       "file_rac": o.get("file_rac"), "file_rac_hong": o.get("file_rac_khong_doc_duoc"), "khoa_lap_neu_doc_thang": (o.get("doc_thang_thu_muc") or {}).get("khoa_lap"), "dead_letter_lap": o.get("dead_letter_lap")})
    TH["khoi_phuc"] = {"chuan": {j: v.get("chuan") for j, v in K.items()}, "forecast_chuan_so_voi_buoc6": K.get("forecast", {}).get("chuan_so_voi_buoc6"), "kich_ban": kp,
                       "so_kich_ban": len(kp), "so_dat": int(sum(k["dat"] for k in kp)), "so_lan_giet": int(sum(k["so_lan_giet"] for k in kp))}
json.dump(TH, open("data/buoc7/tong_hop.json", "w"), ensure_ascii=False, indent=1)
if "luoi" in TH:
    print(pd.DataFrame(TH["luoi"]["bang"]).to_string(index=False)); print(pd.DataFrame(TH["luoi"]["do_tre"]).to_string(index=False))
for c in ch: print(c, json.dumps(TH[c], ensure_ascii=False))
if "khoi_phuc" in TH: print(pd.DataFrame(TH["khoi_phuc"]["kich_ban"]).drop(columns=["trang_thai_luc_chet"]).to_string(index=False))
