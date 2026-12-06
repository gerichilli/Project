"""Bộ phát hiện bất thường bản batch (pandas, vector hoá) + bộ chấm điểm.

Đây là bản chuẩn để (1) dò tham số nhanh, (2) đối chiếu với bản streaming. Viết độc lập với mã online
trong streaming/spark/phat_hien_online.py: bản này tính trên cả chuỗi, bản online tính từng giờ với trạng thái.

Định nghĩa (bản streaming phải cho cùng kết quả):
  Lưới giờ   mỗi cảm biến một dòng mỗi giờ, từ giờ đầu tới giờ cuối có bản ghi. x = trung bình giá trị hợp lệ
             trong giờ (0 ≤ v ≤ nguong_tren, v ≠ 985); không có giá trị hợp lệ thì x = NaN.
  ngoai_khoang  giờ chỉ có bản ghi không hợp lệ.
  mat_tin_hieu  x NaN liên tiếp từ g giờ trở lên (gắn cờ từ giờ thứ g). Sau cap_offline giờ NaN liên tiếp thì
                coi cảm biến đã tắt: không phát dòng nữa cho tới khi có dữ liệu lại.
  dung_yen      cùng một giá trị k giờ liên tiếp (gắn cờ từ giờ thứ k); k = k_nguyen nếu giá trị là số nguyên, ngược lại k_thap_phan.
  nhay_vot      |x_t − x_{t−1}| ≥ D, giờ trước phải có giá trị.
  z             0,6745·(y − median)/max(MAD, mad_san), y = log(1+x); cửa sổ là W giờ ngay trước (che_do "truot")
                hoặc cùng giờ trong ngay của so_ngay ngày trước (che_do "cung_gio"); cần ít nhất min_diem điểm.
  z_cao         |z| ≥ nguong_z.
  dz            cùng công thức z nhưng tính trên biến thiên theo giờ Δ = y_t − y_{t−1} (cần cả hai giờ có giá trị),
                cửa sổ là các Δ của W_dz giờ ngay trước, sàn MAD san_dz. Mục đích: bắt nhiễu lớn và gai ngắn.
  bien_thien_cao  |dz| ≥ nguong_dz.
  Lớp 3         median z của các cảm biến khác trong R km (bỏ trạm hỏng); < min_lan_can trạm → khong_xac_dinh;
                |median| ≥ c và cùng dấu với z của cảm biến → dien_rong; còn lại → cuc_bo.
"""
import json, math, os
import numpy as np, pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

GOC = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
MAC_DINH = {"nguong_tren": 1000.0, "g": 3, "cap_offline": 72, "k_nguyen": 6, "k_thap_phan": 4, "D": 130.0,
            "che_do": "truot", "W": 72, "so_ngay": 14, "nguong_z": 3.5, "mad_san": 0.1,
            "W_dz": 72, "san_dz": 0.1, "nguong_dz": 10.0,
            "R": 25.0, "c": 1.0, "min_lan_can": 3, "tram_hong": [2161306]}
CO_LOP1 = ["ngoai_khoang", "mat_tin_hieu", "dung_yen", "nhay_vot"]


def km(lat1, lon1, lat2, lon2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


def luoi_gio(raw, ts):
    """raw: sensor_id, location_id, event_time, value → lưới giờ đầy đủ cho từng cảm biến"""
    r = raw.drop_duplicates(["sensor_id", "event_time"]).copy()
    r["event_time"] = pd.to_datetime(r["event_time"], utc=True).dt.tz_localize(None)
    r["event_hour"] = r["event_time"].dt.floor("h")
    r["ok"] = (r.value >= 0) & (r.value <= ts["nguong_tren"]) & (r.value != 985)
    r["v"] = r["value"].where(r["ok"])
    g = r.groupby(["sensor_id", "event_hour"]).agg(location_id=("location_id", "first"), x=("v", "mean"), n_raw=("value", "size"), n_ok=("ok", "sum")).reset_index()
    ra = []
    for s, d in g.groupby("sensor_id"):
        idx = pd.date_range(d.event_hour.min(), d.event_hour.max(), freq="h")
        d = d.set_index("event_hour").reindex(idx).rename_axis("event_hour").reset_index()
        d["sensor_id"] = s; d["location_id"] = d["location_id"].ffill().bfill().astype("int64")
        d[["n_raw", "n_ok"]] = d[["n_raw", "n_ok"]].fillna(0).astype("int64")
        ra.append(d)
    return pd.concat(ra, ignore_index=True)


def _chay(dk):
    """độ dài đoạn True liên tiếp tính tới từng vị trí (0 nếu False)"""
    dk = np.asarray(dk, dtype=bool); c = np.cumsum(dk)
    moc = np.maximum.accumulate(np.where(~dk, c, 0))
    return (c - moc) * dk


def cham_cam_bien(d, ts):
    """d: lưới giờ của một cảm biến đã xếp theo giờ. Thêm cột cờ lớp 1 và z."""
    x = d["x"].values.astype(float); n = len(x); nan = np.isnan(x)
    d = d.copy()
    d["ngoai_khoang"] = (d.n_raw.values > 0) & (d.n_ok.values == 0)
    d["chay_thieu"] = _chay(nan)
    d["mat_tin_hieu"] = d["chay_thieu"].values >= ts["g"]
    truoc = np.r_[np.nan, x[:-1]]
    giong = (~nan) & (x == truoc)
    dai = np.where(nan, 0, _chay(giong) + 1)                    # số giờ liên tiếp cùng giá trị, tính cả giờ hiện tại
    k = np.where(x == np.round(x), ts["k_nguyen"], ts["k_thap_phan"])
    d["dung_yen"] = (~nan) & (dai >= k)
    d["nhay_vot"] = (~nan) & (~np.isnan(truoc)) & (np.abs(x - truoc) >= ts["D"])
    y = np.log1p(x)
    if ts["che_do"] == "truot":
        W = ts["W"]; minp = W // 2
        cs = sliding_window_view(np.r_[np.full(W, np.nan), y], W)[:n]          # dòng t = y[t-W : t]
    else:
        N = ts["so_ngay"]; minp = N // 2
        dem = np.r_[np.full(24 * N, np.nan), y]
        cs = np.stack([dem[24 * N - 24 * j: 24 * N - 24 * j + n] for j in range(1, N + 1)], axis=1)   # y[t-24j]
    du = ((~np.isnan(cs)).sum(axis=1) >= minp) & ~np.isnan(y)
    z = np.full(n, np.nan)
    if du.any():
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            med = np.nanmedian(cs[du], axis=1); mad = np.nanmedian(np.abs(cs[du] - med[:, None]), axis=1)
        z[du] = 0.6745 * (y[du] - med) / np.maximum(mad, ts["mad_san"])
    d["z"] = z
    d["z_cao"] = np.abs(d["z"].fillna(0).values) >= ts["nguong_z"]
    Wd = ts["W_dz"]; dl = y - np.r_[np.nan, y[:-1]]
    cd = sliding_window_view(np.r_[np.full(Wd, np.nan), dl], Wd)[:n]
    du = ((~np.isnan(cd)).sum(axis=1) >= Wd // 2) & ~np.isnan(dl)
    dz = np.full(n, np.nan)
    if du.any():
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            med = np.nanmedian(cd[du], axis=1); mad = np.nanmedian(np.abs(cd[du] - med[:, None]), axis=1)
        dz[du] = 0.6745 * (dl[du] - med) / np.maximum(mad, ts["san_dz"])
    d["dz"] = dz
    d["bien_thien_cao"] = np.abs(d["dz"].fillna(0).values) >= ts["nguong_dz"]
    return d[d["chay_thieu"] <= ts["cap_offline"]]


def cham_lop12(luoi, ts):
    return pd.concat([cham_cam_bien(d.sort_values("event_hour"), ts) for _, d in luoi.groupby("sensor_id")], ignore_index=True)


def toa_do():
    t = pd.read_csv(f"{GOC}/data/silver/tram.csv")
    return {int(r.location_id): (float(r.lat), float(r.lon)) for r in t.itertuples()}


def lop3(sc, ts, td=None):
    """thêm n_lan_can, z_lan_can, lop3 cho mọi dòng"""
    td = td or toa_do(); sc = sc.copy()
    loc = sc.drop_duplicates("sensor_id").set_index("sensor_id")["location_id"].to_dict()
    Z = sc.pivot(index="event_hour", columns="sensor_id", values="z"); cot = list(Z.columns); M = Z.values
    n_nb = np.zeros(M.shape); m_nb = np.full(M.shape, np.nan)
    import warnings
    for j, s in enumerate(cot):
        nb = [i for i, o in enumerate(cot) if o != s and loc[o] not in ts["tram_hong"]
              and km(*td[loc[s]], *td[loc[o]]) <= ts["R"]]
        if nb:
            sub = M[:, nb]; n_nb[:, j] = (~np.isnan(sub)).sum(axis=1)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore"); m_nb[:, j] = np.nanmedian(sub, axis=1)
    hi = Z.index.get_indexer(sc.event_hour); ci = pd.Index(cot).get_indexer(sc.sensor_id)
    sc["n_lan_can"] = n_nb[hi, ci].astype(int); sc["z_lan_can"] = m_nb[hi, ci]
    return phan_loai(sc, ts)


def phan_loai(sc, ts):
    z = sc["z"].values; m = sc["z_lan_can"].values
    with np.errstate(invalid="ignore"):
        rong = (np.abs(m) >= ts["c"]) & (np.sign(m) == np.sign(z))
    sc["lop3"] = np.where(sc["n_lan_can"].values < ts["min_lan_can"], "khong_xac_dinh", np.where(rong, "dien_rong", "cuc_bo"))
    return sc


def canh_bao(sc):
    """ba mức: a = chỉ luật; b = luật + z; c = đủ ba lớp (bỏ cờ theo giá trị khi lớp 3 nói diện rộng)"""
    sc = sc.copy()
    sc["a"] = sc[CO_LOP1].any(axis=1)
    sc["b"] = sc["a"] | sc["z_cao"] | sc["bien_thien_cao"]
    sc["c"] = sc[["ngoai_khoang", "mat_tin_hieu", "dung_yen"]].any(axis=1) | ((sc["nhay_vot"] | sc["z_cao"] | sc["bien_thien_cao"]) & (sc["lop3"] != "dien_rong"))
    return sc


# ---------- chấm điểm ----------
LOI = ["nhay_vot", "dung_yen", "mat_tin_hieu", "troi_dan", "nhieu_lon"]


def nap_nhan():
    dm = pd.read_parquet(f"{GOC}/data/inject/nhan_diem.parquet"); sk = pd.read_parquet(f"{GOC}/data/inject/nhan_su_kien.parquet")
    nhay = json.load(open(f"{GOC}/data/silver/eda_so_lieu.json"))["buoc_nhay_tu_150"]
    return dm, sk, nhay


def gio_utc(luc):
    """danh sách bước nhảy của bước 1 ghi theo giờ Việt Nam; đổi về UTC (không múi giờ) như phần còn lại"""
    return pd.Timestamp(luc, tz="Asia/Ho_Chi_Minh").tz_convert("UTC").tz_localize(None)


def prf(tp, fp, fn):
    p = float(tp / (tp + fp)) if tp + fp else float("nan"); r = float(tp / (tp + fn)) if tp + fn else float("nan")
    return {"P": round(p, 4), "R": round(r, 4), "F1": round(2 * p * r / (p + r), 4) if p + r and p == p and r == r else float("nan"), "TP": int(tp), "FP": int(fp), "FN": int(fn)}


def chuan_bi_cham(sc, nen, tap, ts, bo_buoc_nhay_co_san=True):
    """Ghép nhãn vào các dòng thuộc tập. Loại khỏi việc chấm: trạm hỏng thật, giờ mà dữ liệu NỀN (trước khi chèn)
    vốn không có giá trị hợp lệ (thiếu thật, không phải lỗi mình chèn), và ±6 giờ quanh 21 bước nhảy có sẵn."""
    dm, sk, nhay = nap_nhan()
    from_, to_ = {"val": ("2024-02-01", "2024-10-01"), "test": ("2024-10-01", "2025-03-01")}[tap]
    d = sc[(sc.event_hour >= from_) & (sc.event_hour < to_) & (~sc.location_id.isin(ts["tram_hong"]))].copy()
    d = d.merge(dm, on=["sensor_id", "event_hour"], how="left"); d["loai"] = d["loai"].fillna("")
    d = d.merge(nen[["sensor_id", "event_hour", "x"]].rename(columns={"x": "x_nen"}), on=["sensor_id", "event_hour"], how="left")
    d["cham"] = d["x_nen"].notna()
    if bo_buoc_nhay_co_san:
        loc2sen = sc.drop_duplicates("location_id").set_index("location_id")["sensor_id"].to_dict()
        for b in nhay:
            t = gio_utc(b["luc"]); s = loc2sen.get(b["tram"])
            d.loc[(d.sensor_id == s) & (d.event_hour >= t - pd.Timedelta(hours=6)) & (d.event_hour <= t + pd.Timedelta(hours=6)), "cham"] = False
    d["duong"] = d["loai"].isin(LOI)
    return d, sk[sk.tap == tap]


def cham_diem(d, sk, cot):
    """mức điểm (giờ-cảm biến) và mức sự kiện cho một cột cảnh báo"""
    c = d[d.cham]; f = c[cot].values.astype(bool); y = c["duong"].values
    kq = {"diem": prf((f & y).sum(), (f & ~y).sum(), (~f & y).sum())}
    kq["recall_diem_theo_loai"] = {l: round(float(c.loc[c.loai == l, cot].mean()), 4) for l in LOI}
    dr = c[c.loai == "dien_rong"]
    kq["bao_nham_trong_dien_rong"] = {"gio": int(dr[cot].sum()), "tong_gio": int(len(dr)), "ty_le": round(float(dr[cot].mean()), 4) if len(dr) else None}
    # mức sự kiện: sự kiện được bắt nếu có ít nhất một giờ gắn cờ trong [bắt đầu, kết thúc + 3 giờ)
    co = d[d[cot]].groupby("sensor_id")["event_hour"].apply(lambda s: np.sort(s.values)).to_dict()
    bat = {}; loi = sk[sk.loai.isin(LOI)]
    for e in loi.itertuples():
        h = co.get(e.sensor_id, np.array([], dtype="datetime64[ns]"))
        bat[e.event_id] = bool(((h >= np.datetime64(e.bat_dau)) & (h < np.datetime64(e.ket_thuc + pd.Timedelta(hours=3)))).any())
    loi = loi.assign(bat=loi.event_id.map(bat))
    # sự kiện dự đoán: gộp các giờ gắn cờ cách nhau ≤ 2 giờ trên cùng cảm biến (chỉ tính giờ được chấm)
    cc = c[c[cot]].sort_values(["sensor_id", "event_hour"])
    moi = (cc.sensor_id != cc.sensor_id.shift()) | ((cc.event_hour - cc.event_hour.shift()) > pd.Timedelta(hours=3))
    cc = cc.assign(pid=moi.cumsum())
    cc = cc.merge(loi[["sensor_id", "bat_dau", "ket_thuc"]], on="sensor_id", how="left")
    cc["trung"] = (cc.event_hour >= cc.bat_dau) & (cc.event_hour < cc.ket_thuc + pd.Timedelta(hours=3))
    dung = cc.groupby("pid")["trung"].any() if len(cc) else pd.Series(dtype=bool)
    tp_e = int(loi.bat.sum()); fn_e = int((~loi.bat).sum()); fp_e = int((~dung).sum())
    p = int(dung.sum()) / len(dung) if len(dung) else float("nan"); r = tp_e / (tp_e + fn_e)
    kq["su_kien"] = {"P": round(p, 4), "R": round(r, 4), "F1": round(2 * p * r / (p + r), 4) if p + r else float("nan"),
                     "bat_duoc": tp_e, "bo_sot": fn_e, "du_doan": int(len(dung)), "du_doan_sai": fp_e}
    kq["recall_su_kien_theo_loai"] = loi.groupby("loai").bat.mean().round(4).to_dict()
    return kq
