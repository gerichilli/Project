"""Bước 4a: chèn lỗi tổng hợp có nhãn vào dữ liệu Hà Nội 02/2024–04/2025 (seed cố định).

Chạy:  python3 scripts/buoc4/chen_loi.py [--seed 42] [--moi-loai 40] [--dien-rong 10]
Vào:   data/bronze/pm25_raw.parquet
Ra:    data/inject/pm25_raw_inj.parquet   (cùng schema với bronze, dùng làm --input cho producer)
       data/inject/nhan_su_kien.parquet   (mỗi dòng một sự kiện chèn)
       data/inject/nhan_diem.parquet      (mỗi dòng một giờ-cảm biến bị ảnh hưởng)
       data/inject/chen_loi.json          (thống kê)

Loại lỗi cảm biến (chèn vào MỘT cảm biến):
  nhay_vot     1–2 giờ, cộng thêm 60–300 µg/m³
  dung_yen     6–24 giờ, giữ nguyên giá trị giờ đầu
  mat_tin_hieu 3–24 giờ, xoá bản ghi
  troi_dan     24–72 giờ, cộng độ lệch tăng tuyến tính tới ±30–120 µg/m³
  nhieu_lon    6–24 giờ, nhân với exp(N(0, σ)), σ 0,5–1,0
Mẫu âm (KHÔNG phải lỗi cảm biến):
  dien_rong    8–36 giờ, nhân mọi cảm biến trong thành phố với hệ số 1,8–3,0 (dốc lên/xuống 3 giờ)
"""
import argparse, json, os
import numpy as np, pandas as pd

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ap = argparse.ArgumentParser()
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--moi-loai", type=int, default=40, help="số sự kiện mỗi loại lỗi, mỗi tập")
ap.add_argument("--dien-rong", type=int, default=10, help="số sự kiện diện rộng mỗi tập")
a = ap.parse_args()
rng = np.random.default_rng(a.seed)

TAP = {"val": ("2024-02-01", "2024-10-01"), "test": ("2024-10-01", "2025-03-01")}
HONG_THAT = 2161306      # Minh Khai: hỏng thật, không chèn, không chấm
DEM = 24                 # giờ đệm giữa hai sự kiện trên cùng cảm biến
H = pd.Timedelta(hours=1)

b = pd.read_parquet(f"{GOC}/data/bronze/pm25_raw.parquet")
b = b[(b.city == "hanoi") & (b.event_time >= "2024-02-01") & (b.event_time < "2025-05-01")].copy()
b["event_time"] = b["event_time"].dt.tz_localize(None)
b = b.sort_values(["sensor_id", "event_time"]).reset_index(drop=True)
b["goc"] = b["value"]
hop_le = (b.value >= 0) & (b.value <= 1000) & (b.value != 985)
cam_bien = sorted(set(b.sensor_id) - set(b[b.location_id == HONG_THAT].sensor_id))
# chỉ số nhanh: (sensor, giờ) -> vị trí dòng, chỉ cho giờ hợp lệ
vt = {(s, t): i for i, s, t, ok in zip(b.index, b.sensor_id.values, b.event_time, hop_le) if ok}
ban = {}                  # (sensor, giờ) đã bị chiếm bởi sự kiện hoặc vùng đệm
su_kien, diem, xoa = [], [], []


def gio(t0, n): return [t0 + i * H for i in range(n)]


def chiem(s, t0, n):
    for t in gio(t0 - DEM * H, n + 2 * DEM): ban[(s, t)] = True


def dat_duoc(s, t0, n):
    """mọi giờ của sự kiện có dữ liệu hợp lệ, không đụng sự kiện khác, và có ≥48 giờ hợp lệ trong 72 giờ trước"""
    if any((s, t) not in vt or (s, t) in ban for t in gio(t0, n)): return False
    if any((s, t) in ban for t in gio(t0 - DEM * H, DEM)) or any((s, t) in ban for t in gio(t0 + n * H, DEM)): return False
    return sum((s, t) in vt for t in gio(t0 - 72 * H, 72)) >= 48


# 1. sự kiện diện rộng trước (để lỗi cảm biến tránh ra)
for tap, (d, c) in TAP.items():
    d, c = pd.Timestamp(d), pd.Timestamp(c); n_gio = int((c - d) / H); dat = 0; thu = 0
    while dat < a.dien_rong and thu < 5000:
        thu += 1
        n = int(rng.integers(8, 37)); t0 = d + int(rng.integers(72, n_gio - n - 24)) * H
        gs = gio(t0, n)
        co = [s for s in cam_bien if sum((s, t) in vt for t in gs) >= n * 0.8]
        if len(co) < 5 or any((0, t) in ban for t in gio(t0 - DEM * H, n + 2 * DEM)): continue
        f = float(rng.uniform(1.8, 3.0)); eid = len(su_kien)
        doc = np.minimum(1, np.minimum(np.arange(1, n + 1), np.arange(n, 0, -1)) / 3.0)   # dốc lên/xuống 3 giờ
        for s in sorted(set(b.sensor_id)):
            for t, k in zip(gs, doc):
                i = vt.get((s, t))
                if i is not None:
                    b.at[i, "value"] = round(b.at[i, "value"] * (1 + (f - 1) * k), 2)
                    if s in cam_bien: diem.append((s, t, "dien_rong", eid))
        for t in gio(t0 - DEM * H, n + 2 * DEM):
            ban[(0, t)] = True
            for s in cam_bien: ban[(s, t)] = True
        su_kien.append((eid, tap, "dien_rong", 0, t0, t0 + n * H, json.dumps({"he_so": round(f, 2), "so_cam_bien": len(co)})))
        dat += 1

# 2. lỗi cảm biến
DO_DAI = {"nhay_vot": (1, 3), "dung_yen": (6, 25), "mat_tin_hieu": (3, 25), "troi_dan": (24, 73), "nhieu_lon": (6, 25)}
for tap, (d, c) in TAP.items():
    d, c = pd.Timestamp(d), pd.Timestamp(c); n_gio = int((c - d) / H)
    for loai, (lo, hi) in DO_DAI.items():
        dat = 0; thu = 0
        while dat < a.moi_loai and thu < 200000:
            thu += 1
            s = int(rng.choice(cam_bien)); n = int(rng.integers(lo, hi)); t0 = d + int(rng.integers(72, n_gio - n - 24)) * H
            if not dat_duoc(s, t0, n): continue
            gs = gio(t0, n); idx = [vt[(s, t)] for t in gs]; v = b.loc[idx, "value"].values.astype(float); ts = {}
            if loai == "nhay_vot":
                A = float(rng.uniform(60, 300)); moi = v + A; ts = {"cong": round(A, 1)}
            elif loai == "dung_yen":
                moi = np.full(n, v[0]); ts = {"gia_tri": float(v[0])}
            elif loai == "troi_dan":
                D = float(rng.uniform(30, 120)) * (1 if rng.random() < 0.7 else -1)
                moi = np.clip(v + D * np.arange(1, n + 1) / n, 0, None); ts = {"lech_cuoi": round(D, 1)}
            elif loai == "nhieu_lon":
                sg = float(rng.uniform(0.5, 1.0)); moi = v * np.exp(rng.normal(0, sg, n)); ts = {"sigma": round(sg, 2)}
            eid = len(su_kien)
            if loai == "mat_tin_hieu": xoa += idx
            else: b.loc[idx, "value"] = np.round(moi, 2)
            diem += [(s, t, loai, eid) for t in gs]
            chiem(s, t0, n); ts["do_dai"] = n
            su_kien.append((eid, tap, loai, s, t0, t0 + n * H, json.dumps(ts))); dat += 1
        assert dat == a.moi_loai, (tap, loai, dat)

ra = b.drop(index=xoa).drop(columns="goc")
ra["event_time"] = ra["event_time"].dt.tz_localize("UTC")
os.makedirs(f"{GOC}/data/inject", exist_ok=True)
ra.to_parquet(f"{GOC}/data/inject/pm25_raw_inj.parquet", index=False)
sk = pd.DataFrame(su_kien, columns=["event_id", "tap", "loai", "sensor_id", "bat_dau", "ket_thuc", "tham_so"])
dm = pd.DataFrame(diem, columns=["sensor_id", "event_hour", "loai", "event_id"])
sk.to_parquet(f"{GOC}/data/inject/nhan_su_kien.parquet", index=False); dm.to_parquet(f"{GOC}/data/inject/nhan_diem.parquet", index=False)
tk = {"seed": a.seed, "ban_ghi_goc": int(len(b)), "ban_ghi_sau_chen": int(len(ra)), "ban_ghi_bi_xoa": len(xoa),
      "ban_ghi_bi_sua": int((b.drop(index=xoa).value != b.drop(index=xoa).goc).sum()),
      "su_kien": sk.groupby(["tap", "loai"]).size().unstack(0).to_dict(), "gio_bi_anh_huong": dm.groupby("loai").size().to_dict(),
      "so_cam_bien_duoc_chen": len(cam_bien), "tap": TAP}
json.dump(tk, open(f"{GOC}/data/inject/chen_loi.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(tk, ensure_ascii=False, indent=1))
