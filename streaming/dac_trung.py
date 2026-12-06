"""Hàm tạo đặc trưng dự báo PM2.5, DÙNG CHUNG cho huấn luyện (bước 5) và phục vụ trong luồng (bước 6).

Quy ước: dòng (cảm biến, t) chỉ dùng dữ liệu có tại thời điểm t trở về trước. Mục tiêu y_h = x(t+h) do bên gọi tự ghép.
Chạy được trên Python 3.8 / pandas 2.0 (image Spark) lẫn pandas mới hơn.
"""

import numpy as np, pandas as pd

LAGS = [1, 2, 3, 6, 12, 24, 48, 168]
CUA_SO = [3, 6, 24]
MOC = [1, 6, 24]
NHOM = {
    "hien_tai": ["x0"],
    "lag": ["lag_%d" % k for k in LAGS] + ["diff_1"],
    "truot": ["roll_%s_%d" % (f, w) for w in CUA_SO for f in ("mean", "std", "min", "max")],
    "thoi_gian": ["gio_sin", "gio_cos", "thu_sin", "thu_cos", "thang_sin", "thang_cos"],
    "chat_luong": ["n_thieu_24", "gio_tu_lan_cuoi", "n_co_24"],
    "khong_gian": ["tp_med_0", "tp_med_1", "tp_med_24", "lech_tp", "n_tram"],
    "dinh_danh": ["ma_cam_bien", "ma_thanh_pho"],
}
TAT_CA = [c for v in NHOM.values() for c in v]
PHAN_LOAI = NHOM["dinh_danh"]


def luoi_day_du(df, tu=None):
    """đưa mỗi cảm biến về lưới giờ liền mạch từ giờ đầu (hoặc từ `tu` nếu có) tới giờ cuối của nó; giờ không có dòng thì x = NaN.
    Khi phục vụ trong luồng chỉ nạp một cửa sổ lịch sử: truyền `tu` = đầu cửa sổ để giờ thiếu ở đầu cửa sổ vẫn được đếm là thiếu.
    """
    ra = []
    for s, d in df.groupby("sensor_id", sort=True):
        d = d.drop_duplicates("event_hour").set_index("event_hour").sort_index()
        luoi = pd.date_range(d.index.min() if tu is None else pd.Timestamp(tu), d.index.max(), freq="h")
        if len(luoi) == 0:
            continue
        d = d.reindex(luoi).rename_axis("event_hour").reset_index()
        d["sensor_id"] = s
        d["city"] = d["city"].ffill().bfill()
        if "co" in d:
            d["co"] = d["co"].eq(True)
        ra.append(d)
    return pd.concat(ra, ignore_index=True)


def tao_dac_trung(df, ma_cam_bien=None, tu=None):
    """df: sensor_id, city, event_hour (UTC, không múi giờ), x [, co: giờ bị bộ phát hiện gắn cờ].
    Trả về lưới giờ đầy đủ kèm các cột đặc trưng trong TAT_CA. ma_cam_bien: dict sensor_id → mã số (cố định từ lúc huấn luyện).
    """
    g = luoi_day_du(df[["sensor_id", "city", "event_hour", "x"] + (["co"] if "co" in df else [])], tu)
    g = g.sort_values(["sensor_id", "event_hour"]).reset_index(drop=True)
    if "co" not in g:
        g["co"] = False
    # không gian: median của CÁC CẢM BIẾN KHÁC cùng thành phố tại cùng giờ
    g["tp_med_0"] = np.nan
    g["n_tram"] = 0
    for city, d in g.groupby("city"):
        P = d.pivot(index="event_hour", columns="sensor_id", values="x")
        M = P.values
        n = (~np.isnan(M)).sum(axis=1)
        med = np.full(M.shape, np.nan)
        if M.shape[1] > 1:
            import warnings

            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                for j in range(M.shape[1]):
                    med[:, j] = np.nanmedian(np.delete(M, j, axis=1), axis=1)
        hi = P.index.get_indexer(d.event_hour)
        ci = P.columns.get_indexer(d.sensor_id)
        g.loc[d.index, "tp_med_0"] = med[hi, ci]
        g.loc[d.index, "n_tram"] = n[hi] - (~np.isnan(d.x.values)).astype(int)
    ra = []
    for s, d in g.groupby("sensor_id", sort=True):
        d = d.copy()
        x = d["x"]
        d["x0"] = x
        for k in LAGS:
            d["lag_%d" % k] = x.shift(k)
        d["diff_1"] = x - x.shift(1)
        xs = np.column_stack([x.shift(k).values for k in range(max(CUA_SO))])
        for w in CUA_SO:
            # Tính thẳng trên đúng w giá trị của cửa sổ, KHÔNG dùng x.rolling(): rolling của pandas cộng dồn nên kết quả lệch
            # cỡ 1e-13 tuỳ chuỗi bắt đầu từ đâu, đủ để lật một nhánh cây khi cửa sổ lịch sử trong luồng khác lúc huấn luyện.
            v = xs[:, :w]
            co = ~np.isnan(v)
            n = co.sum(axis=1)
            v0 = np.where(co, v, 0.0)
            with np.errstate(invalid="ignore", divide="ignore"):
                tb = np.where(n > 0, v0.sum(axis=1) / n, np.nan)
                ps = np.where(co, (v - tb[:, None]) ** 2, 0.0).sum(axis=1)
                d["roll_std_%d" % w] = np.where(n > 1, np.sqrt(ps / (n - 1)), np.nan)
            d["roll_mean_%d" % w] = tb
            d["roll_min_%d" % w] = np.where(n > 0, np.where(co, v, np.inf).min(axis=1), np.nan)
            d["roll_max_%d" % w] = np.where(n > 0, np.where(co, v, -np.inf).max(axis=1), np.nan)
        thieu = x.isna()
        d["n_thieu_24"] = thieu.rolling(24, min_periods=1).sum()
        vt = np.arange(len(d))
        cuoi = pd.Series(np.where(~thieu.values, vt, np.nan)).ffill().values
        d["gio_tu_lan_cuoi"] = np.minimum(vt - cuoi, 999.0)
        d["n_co_24"] = d["co"].astype(float).rolling(24, min_periods=1).sum()
        d["tp_med_1"] = d["tp_med_0"].shift(1)
        d["tp_med_24"] = d["tp_med_0"].shift(24)
        d["lech_tp"] = x - d["tp_med_0"]
        ra.append(d)
    g = pd.concat(ra, ignore_index=True)
    dp = g["event_hour"] + pd.Timedelta(hours=7)  # giờ Việt Nam
    g["gio_sin"] = np.sin(2 * np.pi * dp.dt.hour / 24)
    g["gio_cos"] = np.cos(2 * np.pi * dp.dt.hour / 24)
    g["thu_sin"] = np.sin(2 * np.pi * dp.dt.dayofweek / 7)
    g["thu_cos"] = np.cos(2 * np.pi * dp.dt.dayofweek / 7)
    g["thang_sin"] = np.sin(2 * np.pi * (dp.dt.month - 1) / 12)
    g["thang_cos"] = np.cos(2 * np.pi * (dp.dt.month - 1) / 12)
    g["ma_thanh_pho"] = (g["city"] == "hcmc").astype(int)
    ma = (
        ma_cam_bien if ma_cam_bien is not None else {s: i for i, s in enumerate(sorted(g.sensor_id.unique()))}
    )
    g["ma_cam_bien"] = g["sensor_id"].map(ma).fillna(-1).astype(int)
    return g


def ghep_muc_tieu(g, dung=None):
    """thêm y_1, y_6, y_24 = giá trị ở t+h lấy từ cột x của `dung` (mặc định chính g). Chỉ dùng lúc huấn luyện/đánh giá."""
    d = g if dung is None else dung
    for h in MOC:
        t = d[["sensor_id", "event_hour", "x"]].copy()
        t["event_hour"] = t["event_hour"] - pd.Timedelta(hours=h)
        g = g.merge(t.rename(columns={"x": "y_%d" % h}), on=["sensor_id", "event_hour"], how="left")
    return g
