"""Hình cho bước 5 từ data/forecast/ket_qua.json và du_bao_test.parquet."""
import json, os
import numpy as np, pandas as pd, matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.makedirs(os.path.join(GOC, "hinh/buoc5"), exist_ok=True)   # tự tạo thư mục đầu ra khi chạy trên máy mới
K = json.load(open(f"{GOC}/data/forecast/ket_qua.json")); H = [1, 6, 24]; TP = {"hanoi": "Hà Nội (test 2024)", "hcmc": "TP.HCM (test 2021)"}
fig, ax = plt.subplots(1, 2, figsize=(10, 3.8), sharey=True)
for a, c in zip(ax, TP):
    p = [K["test"]["%s_h%d" % (c, h)]["persistence"]["RMSE"] for h in H]; m = [K["test"]["%s_h%d" % (c, h)]["lightgbm"]["RMSE"] for h in H]
    x = np.arange(3); a.bar(x - .2, p, .4, label="Persistence", color="#9aa5b1"); a.bar(x + .2, m, .4, label="LightGBM", color="#2563eb")
    for i, h in enumerate(H): a.text(i + .2, m[i] + .4, "skill %.0f%%" % (100 * K["test"]["%s_h%d" % (c, h)]["skill_rmse"]), ha="center", fontsize=9)
    a.set_xticks(x); a.set_xticklabels(["+%dh" % h for h in H]); a.set_title(TP[c]); a.grid(axis="y", alpha=.3)
ax[0].set_ylabel("RMSE (µg/m³)"); ax[0].legend(frameon=False); plt.tight_layout(); plt.savefig(f"{GOC}/hinh/buoc5/rmse_theo_moc.png", dpi=150); plt.close()

fig, ax = plt.subplots(figsize=(7, 3.8)); ten = {"tho": "Thô", "sach": "Sạch (luật bước 3)", "sach_co": "Sạch + cờ làm đặc trưng", "sach_loc": "Sạch + bỏ giờ bị cờ"}
x = np.arange(3); w = .19
for i, (pb, t) in enumerate(ten.items()): ax.bar(x + (i - 1.5) * w, [K["boc_tach_du_lieu"]["%s_h%d" % (pb, h)]["moi_dich"]["RMSE"] for h in H], w, label=t)
ax.plot(x, [K["boc_tach_du_lieu"]["sach_h%d" % h]["persistence"]["RMSE"] for h in H], "k_", ms=40, label="Persistence")
ax.set_xticks(x); ax.set_xticklabels(["+%dh" % h for h in H]); ax.set_ylabel("RMSE test (µg/m³)"); ax.legend(frameon=False, fontsize=8); ax.grid(axis="y", alpha=.3)
plt.tight_layout(); plt.savefig(f"{GOC}/hinh/buoc5/tho_so_voi_sach.png", dpi=150); plt.close()

d = pd.read_parquet(f"{GOC}/data/forecast/du_bao_test.parquet"); d = d[(d.city == "hanoi") & (d.event_hour >= "2024-11-20") & (d.event_hour < "2024-12-11")]
fig, ax = plt.subplots(3, 1, figsize=(10, 6.5), sharex=True)
for a, h in zip(ax, H):
    t = d.event_hour + pd.Timedelta(hours=h + 7)
    a.plot(t, d["t_%d" % h], color="k", lw=1, label="Thực tế"); a.plot(t, d.x0, color="#9aa5b1", lw=1, label="Persistence"); a.plot(t, d["p_%d" % h], color="#2563eb", lw=1.2, label="LightGBM")
    a.set_ylabel("+%dh" % h); a.grid(alpha=.3)
ax[0].legend(frameon=False, ncol=3, fontsize=8); ax[0].set_title("Hà Nội, trạm Đại sứ quán, 20/11–10/12/2024 (giờ VN): dự báo so với thực tế"); plt.tight_layout(); plt.savefig(f"{GOC}/hinh/buoc5/vi_du_ha_noi.png", dpi=150)
