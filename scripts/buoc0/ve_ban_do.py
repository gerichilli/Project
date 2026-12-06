"""Vẽ bản đồ trạm PM2.5 quanh Hà Nội và TP.HCM từ data/tram_lan_can_openaq.json.
Chạy: python3 scripts/buoc0/ve_ban_do.py  →  hinh/ban_do_tram.png"""
import json, math, os, datetime as d
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.makedirs(os.path.join(GOC, "hinh"), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
tram = json.load(open(os.path.join(GOC, "data", "tram_lan_can_openaq.json"), encoding="utf-8"))
TAM = {"Ha Noi": (21.0219, 105.8188, 7441, "Hà Nội"), "TP.HCM": (10.7828, 106.7000, 7440, "TP.HCM")}
fig, axs = plt.subplots(1, 2, figsize=(13, 7))
for ax, (tp, ds) in zip(axs, tram.items()):
    lat0, lon0, chinh, ten = TAM[tp]
    kx = 111 * math.cos(math.radians(lat0))
    nhom = {"Trạm chính (ngoại giao Mỹ)": [], "Trạm chuẩn, chạy từ 60 ngày": [], "Cảm biến giá rẻ, chạy từ 60 ngày": [], "Chạy dưới 60 ngày hoặc không rõ": []}
    for t in ds:
        x, y = (t["lon"] - lon0) * kx, (t["lat"] - lat0) * 111
        ngay = (d.date.fromisoformat(t["cuoi"]) - d.date.fromisoformat(t["dau"])).days if t["dau"] and t["cuoi"] else 0
        if t["id"] == chinh: k = "Trạm chính (ngoại giao Mỹ)"
        elif ngay < 60 or t["id"] in (2539, 2446): k = "Chạy dưới 60 ngày hoặc không rõ" if ngay < 60 else None
        elif t["tram_chuan"]: k = "Trạm chuẩn, chạy từ 60 ngày"
        else: k = "Cảm biến giá rẻ, chạy từ 60 ngày"
        if k: nhom[k].append((x, y))
    kieu = [("*", "#c0392b", 260), ("o", "#1f77b4", 55), ("s", "#e67e22", 55), ("x", "#999999", 30)]
    for (k, p), (m, c, s) in zip(nhom.items(), kieu):
        if p: ax.scatter(*zip(*p), marker=m, c=c, s=s, label=f"{k} ({len(p)})", zorder=3, linewidths=1.2)
    for r in (10, 25, 50):
        ax.add_patch(plt.Circle((0, 0), r, fill=False, ls="--", lw=0.8, color="#666"))
        ax.text(0, r + 0.8, f"{r} km", ha="center", fontsize=8, color="#444")
    ax.set_xlim(-55, 55); ax.set_ylim(-55, 55); ax.set_aspect("equal"); ax.grid(alpha=0.25)
    ax.set_title(f"{ten}: {len(ds)} trạm PM2.5 trong 50 km"); ax.set_xlabel("km về phía đông của trạm chính"); ax.set_ylabel("km về phía bắc của trạm chính")
    ax.legend(loc="lower left", fontsize=8, framealpha=0.9)
fig.suptitle("Trạm đo PM2.5 trên OpenAQ (API v3, lấy ngày 01/12/2026)", fontsize=12)
fig.tight_layout(rect=(0, 0.01, 1, 0.96))
dich = os.path.join(GOC, "hinh", "ban_do_tram.png"); fig.savefig(dich, dpi=160); print(dich)
