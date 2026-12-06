"""Bước 4b: dò tham số trên tập validation (02–09/2024) rồi khoá vào streaming/tham_so_bat_thuong.json.

Chạy: python3 scripts/buoc4/do_tham_so.py
Thứ tự: (1) D của luật nhảy vọt trên lớp a; (2) chế độ, W, ngưỡng z, sàn MAD trên lớp b;
        (3) R và c trên lớp c. Tiêu chí chọn ở cả ba bước: F1 mức điểm + F1 mức sự kiện. Tập test không được đụng tới ở đây.
"""
import itertools, json, os, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import phat_hien_batch as B

GOC = B.GOC
def nap():
    inj = pd.read_parquet(f"{GOC}/data/inject/pm25_raw_inj.parquet")
    b = pd.read_parquet(f"{GOC}/data/bronze/pm25_raw.parquet")
    b = b[(b.city == "hanoi") & (b.event_time >= "2024-02-01") & (b.event_time < "2025-05-01")]
    return inj, b

if __name__ == "__main__":
    inj, goc = nap(); ts = dict(B.MAC_DINH)
    luoi = B.luoi_gio(inj, ts); nen = B.luoi_gio(goc, ts); td = B.toa_do(); bang = {"D": [], "lop2": [], "lop3": []}

    def f1(ts, cot):
        sc = B.canh_bao(B.lop3(B.cham_lop12(luoi, ts), ts, td)); d, sk = B.chuan_bi_cham(sc, nen, "val", ts)
        return B.cham_diem(d, sk, cot)

    for D in (80, 100, 130, 150, 200):
        k = f1({**ts, "D": D}, "a"); bang["D"].append({"D": D, **k["diem"], "F1_su_kien": k["su_kien"]["F1"]})
    ts["D"] = max(bang["D"], key=lambda r: r["F1"] + r["F1_su_kien"])["D"]
    print(pd.DataFrame(bang["D"]).to_string(index=False)); print("→ D =", ts["D"])

    ts["mad_san"] = 0.2      # dò sơ bộ: 0,05 / 0,1 / 0,2 gần như không khác nhau, 0,2 nhỉnh hơn
    for che_do, W in [("truot", 24), ("truot", 72), ("truot", 168), ("cung_gio", 0)]:
        for Wd in (72, 168):
            for san in (0.05, 0.1):
                t0 = {**ts, "che_do": che_do, "W": W or ts["W"], "W_dz": Wd, "san_dz": san}
                sc0 = B.lop3(B.cham_lop12(luoi, t0), t0, td)        # z, dz không phụ thuộc ngưỡng: tính một lần
                for ng in (5.0, 7.0, 10.0):
                    for nd in (6.0, 8.0, 10.0, 15.0):
                        t1 = {**t0, "nguong_z": ng, "nguong_dz": nd}; sc = sc0.copy()
                        sc["z_cao"] = sc["z"].abs().fillna(0) >= ng; sc["bien_thien_cao"] = sc["dz"].abs().fillna(0) >= nd
                        d, sk = B.chuan_bi_cham(B.canh_bao(sc), nen, "val", t1); k = B.cham_diem(d, sk, "b")
                        bang["lop2"].append({"che_do": che_do, "W": W, "W_dz": Wd, "san_dz": san, "nguong_z": ng, "nguong_dz": nd, **k["diem"], "F1_su_kien": k["su_kien"]["F1"]})
    l2 = pd.DataFrame(bang["lop2"]); l2["tong_F1"] = l2.F1 + l2.F1_su_kien; l2 = l2.sort_values("tong_F1", ascending=False)
    print(l2.head(12).to_string(index=False))
    tot = l2.iloc[0]; ts.update(che_do=tot.che_do, W=int(tot.W) or ts["W"], nguong_z=float(tot.nguong_z), W_dz=int(tot.W_dz), san_dz=float(tot.san_dz), nguong_dz=float(tot.nguong_dz))
    print("→", {k: ts[k] for k in ("che_do", "W", "mad_san", "nguong_z", "W_dz", "san_dz", "nguong_dz")})

    sc12 = B.cham_lop12(luoi, ts)
    for R in (10, 15, 25):
        scR = B.lop3(sc12, {**ts, "R": R}, td)
        for c in (0.5, 1.0, 1.5, 2.0, 3.0):
            t1 = {**ts, "R": R, "c": c}; d, sk = B.chuan_bi_cham(B.canh_bao(B.phan_loai(scR.copy(), t1)), nen, "val", t1); k = B.cham_diem(d, sk, "c")
            kx = (d[d.cham & d.b].lop3 == "khong_xac_dinh").mean()
            bang["lop3"].append({"R_km": R, "c": c, **k["diem"], "F1_su_kien": k["su_kien"]["F1"], "bao_nham_dien_rong": k["bao_nham_trong_dien_rong"]["ty_le"], "khong_xac_dinh": round(float(kx), 3)})
    l3 = pd.DataFrame(bang["lop3"]); l3["tong_F1"] = l3.F1 + l3.F1_su_kien; l3 = l3.sort_values("tong_F1", ascending=False); print(l3.to_string(index=False))
    tot = l3.iloc[0]; ts.update(R=float(tot.R_km), c=float(tot.c)); print("→ R, c =", ts["R"], ts["c"])
    json.dump(ts, open(f"{GOC}/streaming/tham_so_bat_thuong.json", "w"), ensure_ascii=False, indent=1)
    json.dump(bang, open(f"{GOC}/data/inject/do_tham_so.json", "w"), ensure_ascii=False, indent=1)
    sc = B.canh_bao(B.lop3(sc12, ts, td)); d, sk = B.chuan_bi_cham(sc, nen, "val", ts)
    for cot in "abc": print(cot, json.dumps(B.cham_diem(d, sk, cot), ensure_ascii=False))
    print("Đã khoá tham số vào streaming/tham_so_bat_thuong.json")
