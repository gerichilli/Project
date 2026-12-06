"""Bước 8, demo: phát lại đợt ô nhiễm THẬT ở Hà Nội (17–20/01/2025) cùng ba lỗi cảm biến CHÈN VÀO, chạy cả chuỗi
Kafka → job 1 (lớp 1, 2) → job 2 (lớp 3) → job 3 (dự báo) và in cảnh báo ra màn hình ngay khi job 2 chốt.

Dùng:  python3 scripts/buoc8/demo.py [--speed 20] [--ra run] [--chi-tong-ket]
Ra:    data/demo/pm25_demo.parquet (dữ liệu đã chèn), data/demo/nhan.json (đáp án),
       data/demo/<ra>/ (đầu ra của ba job), data/demo/<ra>/ket_qua.json, hinh/buoc8/demo*.png

Ba lỗi chèn (thời điểm cố định, chọn TRƯỚC khi chạy):
  B  gai +250 µg/m³ trong 1 giờ, trạm Đại sứ quán, 13/01 13:00 (giờ VN) — ngày bình thường
  C  gai +250 µg/m³ trong 1 giờ, trạm Đào Duy Từ, 19/01 23:00 — đúng đỉnh đợt ô nhiễm thật
  D  đứng yên 12 giờ, trạm An Khánh, từ 22/01 07:00
Ca A là dữ liệu thật không sửa: đợt ô nhiễm 17–20/01/2025, trong đó trạm Vân Hà có bước nhảy thật lúc 20/01 00:00.
"""

import argparse, glob, json, os, shutil, subprocess, sys, time, urllib.parse
import numpy as np, pandas as pd

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.chdir(GOC)
ap = argparse.ArgumentParser()
ap.add_argument("--speed", type=float, default=20, help="giờ dữ liệu mỗi giây thực")
ap.add_argument("--ra", default="run")
ap.add_argument("--chi-tong-ket", action="store_true", help="không chạy lại, chỉ tổng kết và vẽ hình")
a = ap.parse_args()
TU, DEN = "2024-12-10", "2025-02-08"  # phát lại; 5 tuần đầu để bộ phát hiện có đủ lịch sử 14 ngày
XEM_TU, XEM_DEN = "2025-01-10", "2025-01-26"  # khoảng in ra màn hình và vẽ hình (UTC)
VN = pd.Timedelta(hours=7)
H = pd.Timedelta(hours=1)
CHEN = [
    {"ca": "B", "loai": "gai", "location_id": 7441, "luc": "2025-01-13 06:00", "gio": 1, "cong": 250.0},
    {"ca": "C", "loai": "gai", "location_id": 2161296, "luc": "2025-01-19 16:00", "gio": 1, "cong": 250.0},
    {"ca": "D", "loai": "dung_yen", "location_id": 2161290, "luc": "2025-01-22 00:00", "gio": 12},
]
THAT = {
    "ca": "A",
    "loai": "o_nhiem_that",
    "tu": "2025-01-17 00:00",
    "den": "2025-01-21 00:00",
    "buoc_nhay_that": {"location_id": 2161320, "luc": "2025-01-19 17:00"},
}
D0 = "data/demo"
D = f"{D0}/{a.ra}"
O = "/" + D
DC = ["docker", "compose", "--profile", "tools"]
MT = {"SPARK_CORES": "2", "SPARK_DRIVER_MEM": "1g", "SPARK_MEM": "2g"}
CT = ["ds200-d1", "ds200-d2", "ds200-d3", "ds200-d-phat"]
TEN = {int(r.location_id): r["name"] for _, r in pd.read_csv("data/silver/tram.csv").iterrows()}
TEN[7441] = "Đại sứ quán Mỹ"
HONG = 2161306


def sh(cmd, env=None, **kw):
    return subprocess.run(
        cmd,
        env={**os.environ, **(env or {})},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        **kw,
    )


def chuan_bi():
    b = pd.read_parquet("data/bronze/pm25_raw.parquet")
    d = b[
        (b.city == "hanoi")
        & (b.event_time >= pd.Timestamp(TU, tz="UTC"))
        & (b.event_time < pd.Timestamp(DEN, tz="UTC"))
    ].copy()
    nhan = []
    for c in CHEN:
        t0 = pd.Timestamp(c["luc"], tz="UTC")
        m = (d.location_id == c["location_id"]) & (d.event_time >= t0) & (d.event_time < t0 + c["gio"] * H)
        g = d[m].sort_values("event_time")
        assert len(g) >= max(1, c["gio"] - 2) and ((g.value >= 0) & (g.value <= 1000)).all(), (c, len(g))
        if c["loai"] == "gai":
            d.loc[m, "value"] = d.loc[m, "value"] + c["cong"]
        else:
            d.loc[m, "value"] = float(g.value.iloc[0])
        nhan.append(
            {
                **c,
                "sensor_id": int(g.sensor_id.iloc[0]),
                "tram": TEN[c["location_id"]],
                "goc": [float(v) for v in g.value],
                "sau": [float(v) for v in d.loc[g.index, "value"]],
            }
        )
    os.makedirs(D0, exist_ok=True)
    d.to_parquet(f"{D0}/pm25_demo.parquet", index=False)
    json.dump(
        {
            "phat_lai": [TU, DEN],
            "that": THAT,
            "chen": nhan,
            "so_ban_ghi": int(len(d)),
            "so_cam_bien": int(d.sensor_id.nunique()),
        },
        open(f"{D0}/nhan.json", "w"),
        ensure_ascii=False,
        indent=1,
    )
    print(f"đã chuẩn bị {len(d)} bản ghi, {d.sensor_id.nunique()} cảm biến; chèn {len(nhan)} lỗi", flush=True)


def file_sink(sink):
    """file mà sink của Spark đã ghi nhận (chỉ những file này mới là dữ liệu đã chốt)"""
    ra = set()
    for f in glob.glob(f"{sink}/_spark_metadata/*"):
        if os.path.basename(f).startswith(".") or f.endswith(".tmp"):
            continue
        try:
            dong = open(f).read().split("\n")[1:]
        except Exception:
            continue
        for l in dong:
            if l.strip():
                try:
                    p = urllib.parse.unquote(json.loads(l)["path"].replace("file://", ""))
                except Exception:
                    continue
                ra.add(p[1:] if p.startswith("/data/") else p)
    return ra


def co(r):
    return "+".join(
        k for k in ("ngoai_khoang", "mat_tin_hieu", "dung_yen", "nhay_vot", "z_cao", "bien_thien_cao") if r[k]
    )


def ket_luan(r):
    if r["c"]:
        return (
            "BẤT THƯỜNG CỤC BỘ → báo lỗi cảm biến / nguồn cục bộ"
            if r["lop3"] != "khong_xac_dinh"
            else "BẤT THƯỜNG, không đủ trạm lân cận để phân loại"
        )
    return "diện rộng → KHÔNG báo lỗi cảm biến"


class ManHinh:
    """in dần: mỗi ngày dữ liệu một dòng tình hình thành phố, mỗi cảnh báo một dòng"""

    def __init__(self):
        self.da = set()
        self.ngay = None
        self.dem = []

    def cap_nhat(self):
        moi = sorted(file_sink(f"{D}/final") - self.da)
        if not moi:
            return
        self.da |= set(moi)
        try:
            x = pd.concat([pd.read_parquet(f) for f in moi], ignore_index=True)
        except Exception:
            self.da -= set(moi)
            return
        x = x[(x.event_hour >= XEM_TU) & (x.event_hour < XEM_DEN) & (x.location_id != HONG)].sort_values(
            ["event_hour", "sensor_id"]
        )
        self.dem.append(x)
        for gio, g in x.groupby("event_hour"):
            v = gio + VN
            if v.hour == 12:
                tb = g.x.median()
                k = int((g.z >= 2).sum())
                print(
                    f"  {v:%d/%m %H:%M}  trung vị thành phố {tb:6.1f} µg/m³ | {g.x.notna().sum():2d} trạm có số | {k:2d} trạm z ≥ 2   {'█' * int(min(tb, 200) / 5)}",
                    flush=True,
                )
            for _, r in g[g.b & ~g.mat_tin_hieu].iterrows():
                print(
                    f"⚠ {v:%d/%m %H:%M}  {TEN.get(int(r.location_id), r.location_id):<22} {r.x:6.1f} µg/m³  cờ: {co(r):<24} z lân cận {r.z_lan_can:5.2f} ({int(r.n_lan_can)} trạm) → {ket_luan(r)}",
                    flush=True,
                )


def chay():
    shutil.rmtree(D, ignore_errors=True)
    os.makedirs(D)
    sh(["docker", "rm", "-f"] + CT)
    sh(["docker", "compose", "up", "-d", "kafka"])
    r = sh(DC + ["run", "--rm", "init-topics"], {"PARTITIONS": "4"})
    assert "PartitionCount: 4" in r.stdout, r.stdout[-500:]

    def bat(ten, *ts):
        r = sh(DC + ["run", "-d", "--name", ten, "spark"] + list(ts), MT)
        assert r.returncode == 0, r.stdout[-2000:]

    def cho(dk, han, loi, lam=None):
        t0 = time.time()
        while time.time() - t0 < han:
            if dk():
                return
            if lam:
                lam()
            time.sleep(1)
        raise RuntimeError(
            loi + "\n" + "\n".join(sh(["docker", "logs", "--tail", "15", c]).stdout for c in CT[:3])
        )

    print("khởi động job 1 (làm sạch, lưới giờ, luật, z-score)…", flush=True)
    bat(
        "ds200-d1",
        "spark/job_cham_diem.py",
        "--out",
        O,
        "--watermark",
        "72 hours",
        "--trigger",
        "1 second",
        "--max-offsets",
        "50000",
    )
    cho(lambda: os.path.exists(f"{D}/chk_scored/metadata"), 180, "job 1 không lên")
    print(f"producer bắt đầu phát lại {TU} → {DEN} với tốc độ {a.speed:g} giờ dữ liệu mỗi giây", flush=True)
    r = sh(
        DC
        + [
            "run",
            "-d",
            "--name",
            "ds200-d-phat",
            "producer",
            "producer/replay.py",
            "--input",
            f"/{D0}/pm25_demo.parquet",
            "--city",
            "hanoi",
            "--start",
            TU,
            "--end",
            DEN,
            "--speed",
            str(a.speed),
            "--p-reorder",
            "0.05",
            "--reorder-max",
            "3",
            "--p-late",
            "0.01",
            "--late-max",
            "48",
            "--p-dup",
            "0.02",
            "--dup-max",
            "6",
            "--n-bad",
            "25",
            "--seed",
            "42",
            "--manifest",
            f"{O}/manifest.parquet",
        ]
    )
    assert r.returncode == 0, r.stdout
    cho(lambda: os.path.exists(f"{D}/scored/_spark_metadata/0"), 240, "job 1 chưa ghi batch đầu")
    print("khởi động job 2 (đối chiếu trạm lân cận) và job 3 (dự báo)…", flush=True)
    bat("ds200-d2", "spark/job_lan_can.py", "--out", O, "--watermark", "7 days", "--trigger", "1 second")
    cho(lambda: os.path.exists(f"{D}/final/_spark_metadata/0"), 600, "job 2 chưa ghi batch đầu")
    bat("ds200-d3", "spark/job_du_bao.py", "--out", O, "--trigger", "1 second", "--max-files", "64")
    mh = ManHinh()
    print("\n──────── cảnh báo theo thứ tự hệ thống chốt (giờ Việt Nam) ────────", flush=True)
    cho(
        lambda: sh(["docker", "inspect", "-f", "{{.State.Running}}", "ds200-d-phat"]).stdout.strip()
        != "true",
        3600,
        "producer chưa xong",
        mh.cap_nhat,
    )
    assert sh(["docker", "inspect", "-f", "{{.State.ExitCode}}", "ds200-d-phat"]).stdout.strip() == "0", sh(
        ["docker", "logs", "--tail", "20", "ds200-d-phat"]
    ).stdout
    mf = json.load(open(f"{D}/manifest.json"))
    can = mf["thong_diep_hop_le_da_gui"] + mf["thong_diep_hong"]
    cho(
        lambda: sum(json.loads(l)["numInputRows"] for l in open(f"{D}/progress_job1.jsonl")) >= can,
        600,
        "job 1 chưa đọc hết",
        mh.cap_nhat,
    )

    def yen():
        fs = glob.glob(f"{D}/forecast/batch-*.parquet") + list(file_sink(f"{D}/final"))
        return bool(fs) and time.time() - max(os.path.getmtime(f) for f in fs) > 20

    cho(yen, 600, "job 2, 3 chưa xong", mh.cap_nhat)
    mh.cap_nhat()
    sh(["docker", "kill"] + CT[:3])
    sh(["docker", "rm", "-f"] + CT)
    print("──────── hết luồng ────────\n", flush=True)


def tong_ket():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt, matplotlib.dates as md

    nhan = json.load(open(f"{D0}/nhan.json"))
    mf = json.load(open(f"{D}/manifest.json"))
    f = pd.concat([pd.read_parquet(p) for p in sorted(file_sink(f"{D}/final"))], ignore_index=True)
    fc = pd.concat(
        [pd.read_parquet(p) for p in sorted(glob.glob(f"{D}/forecast/batch-*.parquet"))], ignore_index=True
    )
    assert (
        f.duplicated(["sensor_id", "event_hour"]).sum() == 0
        and fc.duplicated(["sensor_id", "event_hour", "mo_hinh"]).sum() == 0
    )
    f = f[f.location_id != HONG]
    x = f[(f.event_hour >= XEM_TU) & (f.event_hour < XEM_DEN)].copy()
    gt = x[x.b & ~x.mat_tin_hieu]  # giờ bị gắn cờ theo giá trị hoặc đứng yên (mất tín hiệu thống kê riêng)
    cot = [
        "location_id",
        "event_hour",
        "x",
        "ngoai_khoang",
        "mat_tin_hieu",
        "dung_yen",
        "nhay_vot",
        "z_cao",
        "bien_thien_cao",
        "z",
        "n_lan_can",
        "z_lan_can",
        "lop3",
        "b",
        "c",
    ]

    def dong(g):
        return json.loads(
            g[cot]
            .assign(event_hour=g.event_hour.dt.strftime("%Y-%m-%d %H:%M"), tram=g.location_id.map(TEN))
            .round(3)
            .to_json(orient="records", force_ascii=False)
        )

    KQ = {
        "tham_so": {
            "speed": a.speed,
            "phat_lai": [TU, DEN],
            "watermark_job1": "72 hours",
            "watermark_job2": "7 days",
        },
        "thong_diep": mf["thong_diep_hop_le_da_gui"],
        "thong_diep_hong": mf["thong_diep_hong"],
        "giay_phat": mf["giay"],
        "dong_final": int(len(f)),
        "final_den": str(f.event_hour.max()),
        "du_bao": int(len(fc)),
        "ca": {},
    }
    # ca A: đợt ô nhiễm thật
    A = x[(x.event_hour >= THAT["tu"]) & (x.event_hour < THAT["den"])]
    chen_gio = set()
    for c in nhan["chen"]:
        t0 = pd.Timestamp(c["luc"])
        chen_gio |= {(c["sensor_id"], t0 + i * H) for i in range(-1, c["gio"] + 4)}
    Ag = A[A.b & ~A.mat_tin_hieu]
    Ag = Ag[[(s, t) not in chen_gio for s, t in zip(Ag.sensor_id, Ag.event_hour)]]
    tv = A.groupby("event_hour").x.median()
    KQ["ca"]["A"] = {
        "mo_ta": "đợt ô nhiễm thật 17–20/01/2025 (UTC), dữ liệu không sửa",
        "gio_cam_bien": int(len(A)),
        "co_gia_tri": int(A.x.notna().sum()),
        "trung_vi_thanh_pho_cao_nhat": round(float(tv.max()), 1),
        "luc_cao_nhat_utc": str(tv.idxmax()),
        "gia_tri_cao_nhat": round(float(A.x.max()), 1),
        "gio_cam_bien_z_tu_2": int((A.z >= 2).sum()),
        "lop3": A.lop3.value_counts().to_dict(),
        "gio_gan_co_gia_tri_ngoai_loi_chen": int(len(Ag)),
        "trong_do_bao_loi_cam_bien": int(Ag.c.sum()),
        "chi_tiet": dong(Ag),
        "mat_tin_hieu_gio": int(A.mat_tin_hieu.sum()),
    }
    # các ca chèn
    for c in nhan["chen"]:
        t0 = pd.Timestamp(c["luc"])
        g = x[
            (x.sensor_id == c["sensor_id"])
            & (x.event_hour >= t0 - H)
            & (x.event_hour < t0 + (c["gio"] + 3) * H)
        ].sort_values("event_hour")
        trong = g[(g.event_hour >= t0) & (g.event_hour < t0 + c["gio"] * H)]
        KQ["ca"][c["ca"]] = {
            "mo_ta": f"{c['loai']} tại {c['tram']}, {c['luc']} UTC, {c['gio']} giờ",
            "gio_trong_loi": int(len(trong)),
            "gio_gan_co_b": int(trong.b.sum()),
            "gio_bao_c": int(trong.c.sum()),
            "bat_duoc": bool(trong.c.any()),
            "bao_lai_sau_khi_het_loi": int(g[g.event_hour >= t0 + c["gio"] * H].c.sum()),
            "chi_tiet": dong(g),
        }
    # dự báo tại trạm Đại sứ quán qua đợt ô nhiễm
    thuc = f[f.sensor_id == 21632].set_index("event_hour").x.sort_index()
    db = {}
    for mh_, g in fc[fc.sensor_id == 21632].groupby("mo_hinh"):
        g = g.set_index("event_hour").sort_index()
        e = {}
        for h in (1, 6, 24):
            p = g[f"p_{h}"]
            p.index = p.index + h * H
            y = thuc.reindex(p.index)
            ps = g.x0.copy()
            ps.index = ps.index + h * H
            m = (
                (p.index >= pd.Timestamp(XEM_TU))
                & (p.index < pd.Timestamp(XEM_DEN))
                & y.notna().values
                & p.notna().values
            )
            e[f"+{h}h"] = {
                "n": int(m.sum()),
                "rmse": round(float(np.sqrt(((p[m] - y[m]) ** 2).mean())), 2),
                "rmse_persistence": round(float(np.sqrt(((ps[m] - y[m]) ** 2).mean())), 2),
            }
        db[mh_] = e
    KQ["du_bao_dai_su_quan_10_25_01"] = db
    # cả cửa sổ xem: giờ bị báo (c) thuộc lỗi chèn, giá trị ngoài khoảng có thật, hay bước nhảy có thật
    la_chen = np.array([(s, t) in chen_gio for s, t in zip(gt.sensor_id, gt.event_hour)])
    KQ["cua_so_10_25_01"] = {
        "gio_cam_bien": int(len(x)),
        "gio_gan_co_khong_ke_mat_tin_hieu": int(len(gt)),
        "bao_cuc_bo": int(gt.c.sum()),
        "xep_dien_rong": int((~gt.c).sum()),
        "bao_thuoc_loi_chen": int((gt.c & la_chen).sum()),
        "bao_ngoai_khoang_co_that": int((gt.c & ~la_chen & gt.ngoai_khoang).sum()),
        "bao_buoc_nhay_co_that": int((gt.c & ~la_chen & ~gt.ngoai_khoang).sum()),
        "khong_xac_dinh_trong_so_bao": int((gt.c & (gt.lop3 == "khong_xac_dinh")).sum()),
        "mat_tin_hieu_gio": int(x.mat_tin_hieu.sum()),
        "buoc_nhay_co_that": dong(gt[gt.c & ~la_chen & ~gt.ngoai_khoang].sort_values("event_hour")),
    }
    json.dump(KQ, open(f"{D}/ket_qua.json", "w"), ensure_ascii=False, indent=1)

    # ───── hình ─────
    os.makedirs("hinh/buoc8", exist_ok=True)
    goc = pd.read_parquet("data/bronze/pm25_raw.parquet")
    goc = goc[goc.city == "hanoi"].assign(t=lambda d: d.event_time.dt.tz_localize(None).dt.floor("h"))
    x["vn"] = x.event_hour + VN
    MAUC = {"B": "#dc2626", "C": "#dc2626", "D": "#7c3aed"}
    fig = plt.figure(figsize=(13, 9))
    gs = fig.add_gridspec(3, 3, height_ratios=[1.25, 1, 1])
    ax = fig.add_subplot(gs[0, :])
    for s, g in x.groupby("sensor_id"):
        g = g.sort_values("vn")
        ax.plot(g.vn, g.x, color="#9aa5b1", lw=0.6, alpha=0.7)
    tvx = x.groupby("vn").x.median()
    ax.plot(tvx.index, tvx.values, color="#111827", lw=2, label="trung vị thành phố")
    ax.axvspan(
        pd.Timestamp(THAT["tu"]) + VN,
        pd.Timestamp(THAT["den"]) + VN,
        color="#f59e0b",
        alpha=0.12,
        label="ca A: đợt ô nhiễm thật",
    )
    cc = gt[gt.c]
    dr = gt[~gt.c]
    ax.scatter(
        cc.event_hour + VN,
        cc.x,
        s=46,
        marker="v",
        color="#dc2626",
        zorder=5,
        label=f"báo bất thường cục bộ ({len(cc)} giờ)",
    )
    ax.scatter(
        dr.event_hour + VN,
        dr.x,
        s=60,
        marker="o",
        facecolors="none",
        edgecolors="#2563eb",
        lw=1.8,
        zorder=5,
        label=f"gắn cờ nhưng lớp 3 xếp diện rộng ({len(dr)} giờ)",
    )
    for c in nhan["chen"]:
        t = pd.Timestamp(c["luc"]) + VN
        ax.annotate(
            c["ca"],
            (t, max(c["sau"])),
            xytext=(9, -4),
            textcoords="offset points",
            ha="left",
            fontsize=13,
            fontweight="bold",
            color=MAUC[c["ca"]],
        )
    ax.set_ylim(0, 430)
    ax.set_ylabel("PM2.5 (µg/m³)")
    ax.set_title("Hà Nội 10–25/01/2025 phát lại qua hệ thống: mỗi đường xám là một trạm (giờ Việt Nam)")
    ax.legend(frameon=False, ncol=4, fontsize=8, loc="upper left")
    ax.xaxis.set_major_formatter(md.DateFormatter("%d/%m"))
    ax.grid(alpha=0.25)

    def can(axz, loc, t0, truoc, sau, ten):
        t0 = pd.Timestamp(t0)
        g = x[
            (x.location_id == loc) & (x.event_hour >= t0 - truoc * H) & (x.event_hour <= t0 + sau * H)
        ].sort_values("vn")
        k = (
            x[(x.location_id != loc) & (x.event_hour >= t0 - truoc * H) & (x.event_hour <= t0 + sau * H)]
            .groupby("vn")
            .x.median()
        )
        o = goc[(goc.location_id == loc) & (goc.t >= t0 - truoc * H) & (goc.t <= t0 + sau * H)].sort_values(
            "t"
        )
        axz.plot(k.index, k.values, color="#111827", lw=1.5, label="trung vị các trạm khác")
        axz.plot(o.t + VN, o.value, color="#9aa5b1", lw=1, ls="--", label="trạm này, số gốc")
        axz.plot(g.vn, g.x, color="#2563eb", lw=1.5, marker=".", label="trạm này, số hệ thống nhận")
        gc = g[g.c]
        gd = g[g.b & ~g.c]
        if len(gc):
            axz.scatter(gc.vn, gc.x, s=60, marker="v", color="#dc2626", zorder=5, label="báo cục bộ")
        if len(gd):
            axz.scatter(
                gd.vn,
                gd.x,
                s=80,
                marker="o",
                facecolors="none",
                edgecolors="#2563eb",
                lw=2,
                zorder=5,
                label="xếp diện rộng",
            )
        axz.set_title(ten, fontsize=9)
        axz.xaxis.set_major_formatter(md.DateFormatter("%d/%m\n%Hh"))
        axz.grid(alpha=0.25)
        axz.legend(frameon=False, fontsize=6.5)
        axz.tick_params(labelsize=7)

    can(
        fig.add_subplot(gs[1, 0]),
        THAT["buoc_nhay_that"]["location_id"],
        THAT["buoc_nhay_that"]["luc"],
        10,
        10,
        "Ca A: bước nhảy thật ở Vân Hà giữa đợt ô nhiễm",
    )
    for i, c in enumerate(nhan["chen"]):
        can(
            fig.add_subplot(gs[1 + (i + 1) // 3, (i + 1) % 3]),
            c["location_id"],
            c["luc"],
            8,
            c["gio"] + 8,
            f"Ca {c['ca']}: {'gai +250' if c['loai'] == 'gai' else 'đứng yên 12 giờ'} chèn vào trạm {c['tram']}",
        )
    axf = fig.add_subplot(gs[2, 1:])
    y = thuc[(thuc.index >= XEM_TU) & (thuc.index < XEM_DEN)]
    axf.plot(y.index + VN, y.values, color="#111827", lw=1.5, label="đo được (sau làm sạch)")
    g = fc[(fc.sensor_id == 21632) & (fc.mo_hinh == "mang_tram")].set_index("event_hour").sort_index()
    for h, m in ((6, "#2563eb"), (24, "#d97706")):
        p = g[f"p_{h}"]
        p.index = p.index + h * H + VN
        p = p[(p.index >= pd.Timestamp(XEM_TU) + VN) & (p.index < pd.Timestamp(XEM_DEN) + VN)]
        axf.plot(p.index, p.values, color=m, lw=1, label=f"dự báo trước {h} giờ (mang_tram)")
    axf.set_title("Dự báo trong luồng tại trạm Đại sứ quán qua đợt ô nhiễm", fontsize=9)
    axf.xaxis.set_major_formatter(md.DateFormatter("%d/%m"))
    axf.grid(alpha=0.25)
    axf.legend(frameon=False, fontsize=7)
    axf.set_ylabel("PM2.5 (µg/m³)")
    plt.tight_layout()
    plt.savefig("hinh/buoc8/demo.png", dpi=150)
    plt.close()
    print(
        json.dumps(
            {k: {kk: vv for kk, vv in v.items() if kk != "chi_tiet"} for k, v in KQ["ca"].items()},
            ensure_ascii=False,
            indent=1,
        )
    )
    print("dự báo:", json.dumps(db, ensure_ascii=False))
    print("đã ghi", f"{D}/ket_qua.json", "và hinh/buoc8/demo.png")


if __name__ == "__main__":
    if not a.chi_tong_ket:
        chuan_bi()
        try:
            chay()
        except Exception as e:
            print("LỖI", str(e)[:3000], flush=True)
            sh(["docker", "rm", "-f"] + CT)
            sys.exit(1)
    tong_ket()
