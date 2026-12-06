# Bước 5. Dự báo ngoại tuyến PM2.5 (+1h, +6h, +24h)

Làm ngày 04/12/2026; chạy lại cùng ngày sau khi sửa hàm đặc trưng ở bước 6 (xem cuối mục kiểm tra rò rỉ), số liệu dưới đây là của lần chạy lại. Chạy lại toàn bộ: `python3 scripts/buoc5/chuan_bi.py && python3 scripts/buoc5/du_bao.py && python3 scripts/buoc5/ve_hinh.py` (khoảng 3 phút, seed 42). Mọi con số dưới đây lấy từ `data/forecast/ket_qua.json`.

## Kết quả chính

LightGBM hơn persistence ở cả ba mốc và cả hai thành phố trên tập test. Mức hơn nhỏ ở +1h và rõ ở +6h, +24h.

| Thành phố (test) | Mốc | n | RMSE persistence | RMSE LightGBM | Skill RMSE (khoảng 95%) | MAE persistence | MAE LightGBM |
|---|---|---|---|---|---|---|---|
| Hà Nội (2024) | +1h | 7.128 | 12,75 | 11,92 | 6,5% (3,5–8,6) | 7,64 | 7,34 |
| Hà Nội (2024) | +6h | 7.064 | 25,54 | 20,06 | 21,4% (17,4–25,5) | 16,94 | 13,51 |
| Hà Nội (2024) | +24h | 6.987 | 26,45 | 22,74 | 14,0% (11,4–16,4) | 17,90 | 15,67 |
| TP.HCM (2021) | +1h | 7.603 | 8,84 | 8,11 | 8,3% (6,6–10,2) | 5,46 | 5,38 |
| TP.HCM (2021) | +6h | 7.461 | 15,09 | 11,51 | 23,7% (20,5–26,8) | 10,34 | 8,21 |
| TP.HCM (2021) | +24h | 7.136 | 15,38 | 12,59 | 18,1% (15,2–20,7) | 10,37 | 9,05 |

Đơn vị µg/m³. Skill = 1 − RMSE mô hình / RMSE persistence. Khoảng 95% tính bằng bootstrap theo khối 7 ngày, 500 lần.

**Persistence không phải baseline mạnh nhất ở mốc xa.** Lấy trung bình 24 giờ gần nhất làm dự báo cho RMSE thấp hơn persistence ở +6h và +24h. So với baseline này, LightGBM còn hơn 8–12%:

| | +6h Hà Nội | +6h TP.HCM | +24h Hà Nội | +24h TP.HCM |
|---|---|---|---|---|
| RMSE trung bình 24 giờ | 22,02 | 12,53 | 25,91 | 13,80 |
| RMSE LightGBM | 20,06 | 11,51 | 22,74 | 12,59 |
| Mức hơn | 8,9% | 8,1% | 12,3% | 8,8% |

Báo cáo cuối nên ghi cả hai con số. Persistence theo mùa (lấy giá trị cùng giờ hôm trước hoặc tuần trước) đều kém persistence thường; ở +24h hai cái trùng nhau theo định nghĩa.

Hình: `hinh/buoc5/rmse_theo_moc.png`, `hinh/buoc5/vi_du_ha_noi.png` (3 tuần cuối 2024), `hinh/buoc5/tho_so_voi_sach.png`.

## Cách làm

**Dữ liệu và chia tập** (theo mục 4.7 của dàn ý, chia theo thời gian, không xáo trộn):

| | Train | Validation | Test |
|---|---|---|---|
| Hà Nội, trạm Đại sứ quán (7441) | 2017–2021 | 2023 | 2024 |
| TP.HCM, trạm Lãnh sự quán (7440) | 2017–2019 | 2020 | 2021 |

Một dòng (cảm biến, t, mốc h) chỉ vào một tập khi cả t lẫn t+h nằm trong tập đó. Số dòng học ở +1h: 49.773 train, 13.824 validation. Giá trị để chấm luôn là giá trị đã qua luật làm sạch của bước 3.

**Đặc trưng** (`streaming/dac_trung.py`, 38 cột, 7 nhóm): giá trị hiện tại; lag 1, 2, 3, 6, 12, 24, 48, 168 giờ và hiệu 1 giờ; trung bình, độ lệch chuẩn, min, max trượt 3, 6, 24 giờ; giờ, thứ, tháng dạng sin-cos theo giờ Việt Nam; số giờ thiếu và số giờ bị gắn cờ bất thường trong 24 giờ gần nhất; median các cảm biến khác cùng thành phố; mã cảm biến và mã thành phố. File này chạy được trên Python 3.8 của image Spark để bước 6 gọi lại đúng hàm này.

**Mô hình:** ba mô hình LightGBM riêng cho ba mốc (chiến lược trực tiếp), học chung hai thành phố. Dò 6 tổ hợp (số lá 15/31/63 × số mẫu tối thiểu mỗi lá 50/200) với dừng sớm trên validation, rồi học lại trên train + validation với tham số đã chọn và chấm một lần trên test.

| Mốc | Số lá | Mẫu tối thiểu/lá | Số cây (trên train) | RMSE val | RMSE val persistence |
|---|---|---|---|---|---|
| +1h | 63 | 50 | 136 | 9,37 | 9,96 |
| +6h | 63 | 200 | 127 | 15,01 | 18,95 |
| +24h | 15 | 200 | 148 | 16,90 | 19,80 |

Mô hình lưu ở `models/lgbm_h{1,6,24}.txt`, danh sách đặc trưng và mã cảm biến ở `models/meta.json`.

## Kiểm tra chống rò rỉ

1. **Cắt tương lai.** Lấy ngẫu nhiên 60 dòng (cảm biến, t) ở Hà Nội, xoá mọi dữ liệu sau t rồi tính lại đặc trưng, so với đặc trưng tính trên toàn bộ dữ liệu: 0 ô lệch trên 2.280 ô. Vậy không đặc trưng nào dùng dữ liệu sau t.
2. **Chỉ giữ 200 giờ lịch sử.** Lặp lại phép thử trên nhưng chỉ giữ 200 giờ gần nhất: vẫn 0 ô lệch. Bước 6 chỉ cần nạp 200 giờ lịch sử cho mỗi lần dự báo.
3. **Xáo nhãn.** Hoán vị ngẫu nhiên mục tiêu rồi học lại với cùng tham số: RMSE test 24,7 / 24,5 / 24,6, ngang dự báo hằng số (24,6 / 24,7 / 24,8) và kém hẳn persistence (skill −127%, −18%, −14%). Mô hình không có đường nào "biết trước" mục tiêu.
4. **Tương quan lớn nhất giữa một đặc trưng và mục tiêu:** 0,90 (+1h, giá trị hiện tại), 0,68 (+6h), 0,60 (+24h). Không có đặc trưng nào gần 1.

Lần chạy đầu của phép thử 2 lệch 2 ô (`n_thieu_24`, `tp_med_24`). Nguyên nhân là lưới giờ bắt đầu từ bản ghi đầu tiên trong cửa sổ nên giờ thiếu ở đầu cửa sổ không được đếm, không phải do nhìn tương lai. Đã thêm tham số `tu` cho hàm đặc trưng để lưới bắt đầu đúng đầu cửa sổ.

Bước 6 còn lộ ra một lỗi mà phép thử này bỏ sót vì lúc đầu so có dung sai 1e-9: `rolling()` của pandas tính cộng dồn nên trung bình và độ lệch chuẩn trượt lệch cỡ 1e-13 tuỳ chuỗi bắt đầu từ đâu, đủ để lật một nhánh cây (225 trên 116.031 dự báo +1h lệch, tối đa 2,4 µg/m³). Đã đổi sang tính thẳng trên đúng các giá trị của cửa sổ, học lại mô hình, và phép thử 1–2 giờ so bằng nhau tuyệt đối: vẫn 0 ô lệch.

## Bóc tách

**Thô so với đã làm sạch** (cùng tham số, cùng tập dòng chấm, RMSE test gộp hai thành phố):

| Dữ liệu để học và tạo đặc trưng | +1h | +6h | +24h |
|---|---|---|---|
| Persistence (tham chiếu) | 10,70 | 20,61 | 21,29 |
| Thô, không lọc gì | 15,90 | 29,54 | 34,34 |
| Sạch theo luật bước 3 | 10,08 | 16,21 | 18,22 |
| Sạch + cờ bất thường làm đặc trưng (bản chính) | 10,08 | 16,19 | 18,22 |
| Sạch + bỏ luôn giá trị của giờ bị cờ | 10,03 | 16,16 | 18,16 |

- Học trên dữ liệu thô làm mô hình **kém cả persistence** (RMSE cao hơn 43–61%). Thủ phạm là mã lỗi −999 lọt vào mục tiêu và vào các lag, trung bình trượt. Ngoài ra bản thô vẫn phát dự báo ở 583 giờ test mà giá trị hiện tại là −999.
- Luật làm sạch của bước 3 đem lại gần như toàn bộ lợi ích.
- Bộ phát hiện bước 4 chỉ thêm 0,1–0,5% RMSE khi dùng để bỏ giờ bị cờ, tức nằm trong mức nhiễu. Lý do: hai trạm này chỉ có 200 và 236 giờ có giá trị bị cờ trên khoảng 95.000 giờ.

**Bỏ từng nhóm đặc trưng** (RMSE test gộp; bản đủ: 10,14 / 16,24 / 18,33):

| Nhóm bị bỏ | +1h | +6h | +24h |
|---|---|---|---|
| Thời gian | 10,29 | 16,99 | 18,55 |
| Định danh | 10,15 | 16,46 | 18,53 |
| Lag | 10,12 | 16,36 | 18,45 |
| Trượt | 10,17 | 16,36 | 18,24 |
| Chất lượng | 10,12 | 16,25 | 18,33 |
| Không gian | 10,14 | 16,24 | 18,33 |

Nhóm thời gian đóng góp nhiều nhất (4,6% ở +6h). Lag và trượt thay thế được cho nhau nên bỏ một nhóm gần như không đổi. Nhóm không gian không có tác dụng ở thí nghiệm này vì 2017–2021 mỗi thành phố chỉ có một trạm, nên các cột này toàn trống lúc học.

**Nhóm không gian trên mạng trạm Hà Nội 2024–2025** (thí nghiệm phụ; train 02–10/2024, validation 11–12/2024, test 01/2025–09/04/2025, 13 cảm biến, bỏ trạm hỏng Minh Khai):

| | +1h | +6h | +24h |
|---|---|---|---|
| RMSE persistence | 12,49 | 28,35 | 29,27 |
| Mô hình chính (học trên 2 trạm ngoại giao) áp sang | 11,67 | 23,20 | 26,11 |
| Học trên mạng trạm, không có nhóm không gian | 11,32 | 22,53 | 25,76 |
| Học trên mạng trạm, có nhóm không gian | 11,11 | 22,31 | 25,56 |

Có nhiều trạm thì nhóm không gian giúp thêm 1,9% ở +1h, 1,0% ở +6h, 0,8% ở +24h. Mô hình chính áp sang 13 cảm biến chưa từng thấy vẫn hơn persistence 7% / 18% / 11%.

## Giới hạn và việc chưa làm

- Bản chính (sạch + cờ làm đặc trưng) được chọn theo thiết kế từ trước, không chọn bằng validation. Trên test, bản "bỏ giờ bị cờ" nhỉnh hơn 0,1–0,5%; tôi không đổi sang bản đó vì như vậy là chọn theo test.
- Chỉ dò một lưới tham số nhỏ với một lần chia train/validation, chưa làm cửa sổ mở rộng nhiều lần như dàn ý ghi.
- Một seed. Chưa có đặc trưng ngày lễ (máy không có gói `holidays`) và chưa có dữ liệu thời tiết.
- Hà Nội test rơi vào 2024, cách train hai năm (2022 thiếu dữ liệu nhiều nên bị bỏ theo dàn ý).
- Mô hình cho bước 6 nên là bản nào (2 trạm ngoại giao hay mạng trạm Hà Nội) còn để mở: luồng phát lại là Hà Nội 02/2024–04/2025, trùng với giai đoạn học của bản mạng trạm, nên bản đó chỉ chấm sạch được từ 01/2025.

## File

| File | Nội dung |
|---|---|
| `streaming/dac_trung.py` | Hàm tạo đặc trưng dùng chung cho bước 5 và 6 |
| `scripts/buoc5/chuan_bi.py` | Dựng bảng giờ với ba phiên bản dữ liệu → `data/forecast/gio.parquet` |
| `scripts/buoc5/du_bao.py` | Baseline, dò tham số, huấn luyện, kiểm tra rò rỉ, bóc tách |
| `scripts/buoc5/ve_hinh.py` | Ba hình trong `hinh/buoc5/` |
| `data/forecast/ket_qua.json` | Toàn bộ số liệu |
| `data/forecast/du_bao_test.parquet` | Dự báo trên tập test, dùng để đối chiếu ở bước 6 |
| `models/lgbm_h1.txt`, `lgbm_h6.txt`, `lgbm_h24.txt`, `meta.json` | Ba mô hình và mô tả |
