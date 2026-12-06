"""Bộ chấm điểm bất thường bản online cho MỘT cảm biến (lớp 1 + lớp 2), dùng trong applyInPandasWithState.

Mỗi lần gọi `nhan(...)` đưa bản ghi mới vào hàng chờ; `chot(wm_s)` chốt mọi giờ đã kết thúc trước watermark,
theo đúng thứ tự thời gian, và trả về một dòng cho mỗi giờ (kể cả giờ thiếu). Trạng thái là một dict nhỏ, pickle được.
Định nghĩa các cờ: xem docstring của scripts/buoc4/phat_hien_batch.py (bản batch viết độc lập, phải cho cùng kết quả).
Chạy được trên Python 3.8.
"""

import math
import numpy as np

NAN = float("nan")


def moi(ts):
    L = max(ts["W"], 24 * ts["so_ngay"], ts["W_dz"] + 1)
    return {
        "frontier": None,
        "cho": {},
        "hist": [NAN] * L,
        "prev": NAN,
        "dai": 0,
        "thieu": 0,
        "tre": 0,
        "loc": 0,
        "city": "",
    }


def nhan(st, gio, et_s, value, loc, city):
    """đưa một bản ghi vào hàng chờ; bản ghi thuộc giờ đã chốt thì bỏ (đến quá trễ), bản trùng event_time thì bỏ"""
    st["loc"] = int(loc)
    st["city"] = city
    if st["frontier"] is not None and gio <= st["frontier"]:
        st["tre"] += 1
        return
    st["cho"].setdefault(gio, {}).setdefault(et_s, float(value))


def _z(cs, y, minp, san):
    cs = np.asarray(cs, dtype=float)
    ok = ~np.isnan(cs)
    if math.isnan(y) or ok.sum() < minp:
        return NAN
    v = cs[ok]
    med = np.median(v)
    mad = np.median(np.abs(v - med))
    return float(0.6745 * (y - med) / max(mad, san))


def _mot_gio(st, gio, ts):
    recs = st["cho"].pop(gio, {})
    ok = [v for v in recs.values() if 0 <= v <= ts["nguong_tren"] and v != 985]
    x = float(np.mean(ok)) if ok else NAN
    nan = math.isnan(x)
    prev = st["prev"]
    if nan:
        st["thieu"] += 1
        st["dai"] = 0
    else:
        st["thieu"] = 0
        st["dai"] = st["dai"] + 1 if (not math.isnan(prev) and prev == x) else 1
    k = ts["k_nguyen"] if (not nan and x == round(x)) else ts["k_thap_phan"]
    y = math.log1p(x) if not nan else NAN
    h = st["hist"]
    if ts["che_do"] == "truot":
        z = _z(h[-ts["W"] :], y, ts["W"] // 2, ts["mad_san"])
    else:
        z = _z([h[-24 * j] for j in range(1, ts["so_ngay"] + 1)], y, ts["so_ngay"] // 2, ts["mad_san"])
    dl = y - h[-1]  # NaN nếu giờ này hoặc giờ trước thiếu
    dz = _z(np.diff(np.asarray(h[-(ts["W_dz"] + 1) :], dtype=float)), dl, ts["W_dz"] // 2, ts["san_dz"])
    row = {
        "sensor_id": 0,
        "location_id": st["loc"],
        "city": st["city"],
        "event_hour": gio * 3600,
        "x": x,
        "n_raw": len(recs),
        "n_ok": len(ok),
        "ngoai_khoang": bool(recs) and not ok,
        "chay_thieu": st["thieu"],
        "mat_tin_hieu": st["thieu"] >= ts["g"],
        "dung_yen": (not nan) and st["dai"] >= k,
        "nhay_vot": (not nan) and (not math.isnan(prev)) and abs(x - prev) >= ts["D"],
        "z": z,
        "z_cao": (not math.isnan(z)) and abs(z) >= ts["nguong_z"],
        "dz": dz,
        "bien_thien_cao": (not math.isnan(dz)) and abs(dz) >= ts["nguong_dz"],
        "tre_tich_luy": st["tre"],
    }
    h.append(y)
    del h[0]
    st["prev"] = x
    st["frontier"] = gio
    return row if st["thieu"] <= ts["cap_offline"] else None


def chot(st, wm_s, ts):
    """chốt mọi giờ h có (h+1)·3600 ≤ watermark. Trả danh sách dòng."""
    dich = int(wm_s // 3600) - 1
    ra = []
    if st["frontier"] is None:
        if not st["cho"]:
            return ra
        st["frontier"] = min(st["cho"]) - 1
    while st["frontier"] < dich:
        gio = st["frontier"] + 1
        if st["thieu"] >= ts["cap_offline"] and gio not in st["cho"]:
            # cảm biến đã tắt: nhảy thẳng tới giờ có dữ liệu kế tiếp (hoặc tới đích), không phát dòng
            ke = min([g for g in st["cho"] if g <= dich] or [dich + 1])
            m = ke - gio
            if m > 0:
                L = len(st["hist"])
                st["hist"] = (st["hist"] + [NAN] * min(m, L))[-L:]
                st["thieu"] += m
                st["dai"] = 0
                st["prev"] = NAN
                st["frontier"] = ke - 1
                continue
        r = _mot_gio(st, gio, ts)
        if r is not None:
            ra.append(r)
    return ra


def can_hen_gio(st, ts):
    """còn việc phải chốt khi watermark tiến lên (kể cả khi không có dữ liệu mới)?"""
    return st["frontier"] is not None and (bool(st["cho"]) or st["thieu"] < ts["cap_offline"])
