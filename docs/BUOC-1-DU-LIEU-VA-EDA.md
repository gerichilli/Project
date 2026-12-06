# Bước 1. Chuẩn hoá dữ liệu và phân tích khám phá (EDA)

Ngày làm: 02/12/2026. Đầu vào: dữ liệu thô đã tải ở bước 0 (`data/openaq_raw/`, 33 trạm).

## Kết luận

1. **Dữ liệu đã về một schema và một lưới giờ**: 597.448 bản ghi PM2.5 thô từ 33 trạm, khớp nguồn từng trạm, không có bản ghi trùng. Lưới giờ có 432.083 dòng (trạm × giờ): 66,3% hợp lệ, 5,9% có bản ghi nhưng giá trị hỏng, 27,8% mất bản ghi.
2. **Cửa sổ dày nhất để đánh giá bất thường là 10/2024–02/2025**: hầu hết trạm mạng Hà Nội phủ gần 100%. Giai đoạn 02–09/2024 nhiều trạm chỉ phủ 30–60%.
3. **Bán kính lân cận nên là 15–25 km, không phải 5–10 km.** Tương quan giữa hai trạm giảm rất chậm theo khoảng cách (0,79 ở dưới 5 km, 0,72 ở 20–30 km), còn số trạm có dữ liệu thì tăng nhanh: với R = 10 km chỉ 47% số giờ có từ 3 trạm lân cận, với R = 25 km là 93%.
4. **Cả 21 bước nhảy lớn (từ 150 µg/m³ trong một giờ) đều chỉ xảy ra ở một trạm**, các trạm lân cận gần như không đổi. Một phần là ô nhiễm cục bộ có thật (pháo hoa giao thừa 10/02/2024 tại trạm 7441). Vì vậy lớp lân cận tách được "cả thành phố" với "cục bộ", không tách được "lỗi cảm biến" với "nguồn thải cục bộ". Phải viết rõ điều này trong báo cáo.
5. **Ngưỡng luật rút từ dữ liệu**: đứng yên k = 6 giờ; nhảy vọt quanh 130 µg/m³/giờ; ngưỡng trên vật lý 1.000 µg/m³ (không phải 600); mất tín hiệu nên báo từ 3 giờ.
6. **Lag cho dự báo**: tự tương quan ở lag 24 cao hơn lag 12 ở cả hai thành phố, lag 168 chỉ còn 0,20. Chu kỳ tuần gần như không có (biên độ 2 µg/m³).

## Sản phẩm

| File | Nội dung |
|---|---|
| `data/bronze/pm25_raw.parquet` | Mọi bản ghi PM2.5 nguyên trạng (giữ cả -999, 985, giá trị âm), thời gian UTC. Đây là nguồn cho producer phát lại. |
| `data/silver/pm25_hourly.parquet` | Lưới giờ đầy đủ cho từng trạm. Cột `status`: `ok`, `invalid` (có bản ghi nhưng giá trị hỏng), `missing` (không có bản ghi). Giờ thiếu để trống, không điền. |
| `data/silver/tram.csv` | Danh mục 33 trạm: thành phố, toạ độ, khoảng cách tới trạm chính, số bản ghi, độ phủ. |
| `data/silver/eda_so_lieu.json` | Toàn bộ số liệu trong báo cáo này. |
| `hinh/buoc1/*.png` | 9 hình. |
| `scripts/buoc1/chuan_hoa.py`, `eda.py` | Chạy lại được bằng `python3`, cần pandas, pyarrow, matplotlib. |

Schema bronze: `location_id, sensor_id, event_time (UTC), value, city`. Mỗi trạm chỉ có một `sensor_id` cho PM2.5, nên dùng `location_id` hay `sensor_id` làm khoá Kafka đều được.

"Hợp lệ" ở bước này: 0 ≤ giá trị ≤ 600 và khác 985. Ba trạm mới từ 07/2025 ghi khoảng 10 bản ghi mỗi giờ; lưới giờ lấy trung bình các bản ghi hợp lệ trong giờ.

## Phân phối

| | Hà Nội (7441) | TP.HCM (7440) |
|---|---|---|
| Số giờ hợp lệ | 51.027 | 44.430 |
| Trung bình / độ lệch chuẩn | 45,1 / 33,9 | 26,4 / 24,2 |
| Phân vị 5 / 50 / 95 / 99 / 99,9 | 11 / 35,9 / 114 / 168 / 236 | 8 / 21,6 / 58 / 90 / 347 |
| Độ lệch (skew) trên giá trị gốc | 2,10 | 7,78 |
| Độ lệch sau log(1 + x) | -0,33 | -0,14 |
| Tỉ lệ giờ trên 15 µg/m³ (mức khuyến nghị 24 giờ của WHO) | 89,4% | 72,3% |
| Tỉ lệ giờ trên 50 µg/m³ | 29,9% | 7,8% |

- Sau log(1 + x) phân phối gần đối xứng. Đây là lý do tính z-score trên log, như dàn ý đã chọn.
- Phân vị 99,9 của TP.HCM là 347, đúng bằng giá trị kẹt tháng 4/2023 đã thấy ở bước 0. Đuôi phải của TP.HCM chủ yếu là lỗi, không phải ô nhiễm.

Hình: `02_phan_phoi.png`.

## Giá trị ngoài khoảng và ngưỡng trên

| Loại | Số bản ghi | Ở trạm nào |
|---|---|---|
| -999 | 22.240 | hai trạm ngoại giao |
| Âm khác -999 | 488 | hai trạm ngoại giao, Lưu Quang Vũ |
| 985 | 2.832 | 7440 và trạm tiền nhiệm 2446 |
| 500–600 | 9 | 7441 (1), Minh Khai (8) |
| 600–1.000 (khác 985) | 15 | chỉ Minh Khai |
| Trên 1.000 | 25 | chỉ Minh Khai |

Ngoài trạm hỏng Minh Khai, không trạm nào có giá trị trên 600, và chỉ một giờ trên 500 (7441, 555). Đề xuất ngưỡng trên vật lý 1.000 µg/m³: không cắt nhầm đợt ô nhiễm nặng, và phần 600–1.000 của Minh Khai để cho lớp z-score và lớp lân cận bắt.

## Chu kỳ

| | Hà Nội | TP.HCM |
|---|---|---|
| Giờ cao nhất / thấp nhất (giờ VN) | 20 giờ / 14 giờ | 7 giờ / 1 giờ |
| Biên độ trong ngày (trung vị) | 8,4 | 8,0 |
| Tháng cao nhất / thấp nhất | 12 (55,0) / 7 (21,8) | 12 (31,0) / 8 (16,0) |
| Biên độ theo thứ trong tuần | 1,9 | 2,0 |

- Mùa mạnh hơn chu kỳ ngày nhiều: Hà Nội tháng 12 cao gấp 2,5 lần tháng 7.
- Hai thành phố có đỉnh ngày khác giờ nhau, nên đặc trưng "giờ trong ngày" phải tương tác với thành phố (LightGBM tự học được nếu có cột thành phố).
- Chu kỳ tuần gần như không có. Đặc trưng "thứ trong tuần" và lag 168 có thể bỏ; để mô hình tự quyết và báo cáo độ quan trọng.

Hình: `03_chu_ky.png`.

## Tự tương quan

| Độ trễ (giờ) | 1 | 3 | 6 | 12 | 24 | 48 | 72 | 168 |
|---|---|---|---|---|---|---|---|---|
| Hà Nội | 0,92 | 0,78 | 0,66 | 0,56 | 0,56 | 0,41 | 0,32 | 0,20 |
| TP.HCM | 0,91 | 0,81 | 0,71 | 0,64 | 0,71 | 0,61 | 0,52 | 0,20 |

- Tự tương quan lag 1 trên 0,9: baseline persistence ở +1h sẽ rất mạnh. Đúng với rủi ro đã ghi trong dàn ý.
- TP.HCM có đỉnh rõ ở lag 24 (0,71, cao hơn lag 12) và giữ tương quan lâu hơn; persistence theo mùa (giá trị cùng giờ hôm qua) sẽ là baseline khó thắng ở +24h cho TP.HCM.
- Hà Nội mất tương quan nhanh hơn sau 24 giờ: thời tiết (gió mùa) chi phối, mà dữ liệu không có thời tiết. Sai số +24h ở Hà Nội sẽ lớn.

Hình: `04_tu_tuong_quan.png`.

## Tương quan giữa trạm theo khoảng cách (Hà Nội, 02/2024–04/2025)

215 cặp trạm có từ 500 giờ chung, không tính trạm Minh Khai.

| Khoảng cách | Số cặp | Tương quan trên log (trung vị) | Sau khi trừ trung vị trượt 7 ngày | Thấp nhất | Chênh tuyệt đối trung vị (µg/m³) |
|---|---|---|---|---|---|
| 0–5 km | 13 | 0,79 | 0,79 | 0,47 | 12,0 |
| 5–10 km | 33 | 0,77 | 0,73 | 0,12 | 8,6 |
| 10–20 km | 51 | 0,79 | 0,70 | 0,46 | 10,5 |
| 20–30 km | 65 | 0,72 | 0,62 | 0,21 | 11,4 |
| 30–80 km | 53 | 0,72 | 0,61 | 0,27 | 11,9 |

- Tương quan giảm chậm theo khoảng cách: PM2.5 ở Hà Nội biến động theo quy mô vùng. Sau khi bỏ nền chậm, tương quan vẫn còn 0,6–0,8, tức các trạm cùng lên xuống theo giờ chứ không chỉ theo mùa.
- Cặp có trạm Minh Khai có tương quan trung vị 0,49, tách hẳn khỏi đám còn lại. Tương quan với lân cận tự nó là một dấu hiệu nhận ra trạm hỏng.
- Chênh lệch tuyệt đối 9–12 µg/m³ không phụ thuộc khoảng cách: đó là độ lệch riêng của từng trạm, không phải do xa. Phải so bằng z-score của từng trạm.

Số trạm lân cận có giá trị trong mỗi giờ mà 7441 hợp lệ (đã loại Minh Khai):

| Bán kính | Số trạm | Trung vị số trạm có dữ liệu mỗi giờ | Giờ có từ 2 trạm | Giờ có từ 3 trạm |
|---|---|---|---|---|
| 5 km | 6 | 2 | 65,8% | 36,5% |
| 10 km | 9 | 2 | 86,3% | 47,1% |
| 15 km | 10 | 3 | 92,1% | 76,8% |
| 25 km | 15 | 6 | 94,3% | 92,8% |

Đề xuất: R = 25 km làm mặc định, yêu cầu tối thiểu 3 trạm lân cận có giá trị; thử thêm R = 10 và 15 trong thực nghiệm để trả lời câu hỏi về bán kính.

Hình: `05_tuong_quan_theo_khoang_cach.png`, `01b_do_phu_ha_noi_2024_2026.png`.

## Độ dài đoạn thiếu và đoạn đứng yên

**Đoạn thiếu** (tính cả giờ có bản ghi nhưng giá trị hỏng):

| | Số đoạn | Dài 1 giờ | ≤ 3 giờ | ≤ 6 giờ | ≤ 24 giờ | Dài nhất |
|---|---|---|---|---|---|---|
| 7441 | 1.636 | 58,7% | 84,4% | 89,6% | 96,5% | 3.216 giờ |
| 7440 | 1.775 | 59,2% | 83,7% | 89,5% | 96,9% | 2.571 giờ |
| Mạng Hà Nội (02/2024–04/2025) | 1.868 | 18,5% | 44,6% | 59,7% | 87,0% | 4.526 giờ |

- Ở hai trạm ngoại giao, gần 60% đoạn thiếu chỉ dài 1 giờ. Báo "mất tín hiệu" ngay giờ đầu sẽ tạo quá nhiều cảnh báo; nên báo từ 3 giờ liên tiếp.
- Mạng Hà Nội thiếu theo kiểu khác: đoạn dài hơn hẳn (40% dài trên 6 giờ). Lỗi "mất tín hiệu" tổng hợp nên có cả đoạn ngắn 3–6 giờ và đoạn dài 12–48 giờ.

**Đoạn đứng yên** (số đoạn cùng một giá trị liên tiếp):

| | ≥ 2 giờ | ≥ 3 | ≥ 4 | ≥ 5 | ≥ 6 | ≥ 8 | ≥ 12 | Dài nhất |
|---|---|---|---|---|---|---|---|---|
| 7441 | 4.491 | 401 | 64 | 6 | 4 | 1 | 0 | 10 |
| 7440 | 4.738 | 476 | 83 | 20 | 10 | 8 | 4 | 49 |
| Mạng Hà Nội | 1.050 | 18 | 2 | 0 | 0 | 0 | 0 | 4 |

- Hai trạm ngoại giao ghi số nguyên nên trùng 2–4 giờ là bình thường; số đoạn giảm khoảng 10 lần cho mỗi giờ thêm, đến 6 giờ thì gần hết. k = 6 là điểm cắt tự nhiên.
- Trạm mạng Hà Nội ghi một chữ số thập phân nên gần như không bao giờ trùng quá 3 giờ; có thể dùng k = 4 riêng cho nhóm này. Ngưỡng k nên phụ thuộc độ phân giải của trạm.

Hình: `06_doan_thieu_va_dung_yen.png`.

## Bước nhảy lớn: lỗi hay ô nhiễm thật?

Trong giai đoạn 02/2024–04/2025 có 21 bước nhảy từ 150 µg/m³ trở lên trong một giờ, ở 8 trạm (không tính Minh Khai). Ở cả 21 lần, trung vị thay đổi của các trạm lân cận trong 25 km nằm trong khoảng -6 đến +13 µg/m³, trừ một lần +42.

| Trạm | Lúc (giờ VN) | Trước → sau | Lân cận lúc đó | Nhận xét |
|---|---|---|---|---|
| 7441 | 10/02/2024 00:00 | 61 → 230 | 45 | Đúng giao thừa Tết Giáp Thìn: nhiều khả năng pháo hoa, ô nhiễm thật nhưng cục bộ |
| 7441 | 22/03/2025 17:00 | 50 → 468 → 98 | 44 | Một giờ rồi về ngay: dạng gai, nghi lỗi |
| Lưu Quang Vũ | 18/03/2024 09:00 | 2 → 240 | 40 | Ba ngày trước đó trạm đọc 2–22 (trung vị 9) trong khi lân cận 40–50, rồi mất tín hiệu: trạm đang trục trặc |
| Cung thiếu nhi | 28/12/2024 22:00 | 147 → 444 → 94 | 77–84 | Gai một giờ trong lúc cả vùng đang tăng |
| Pháp Vân | 27/10/2024 02:00 | 36 → 194 → 9 | 9–12 | Gai một giờ |
| Pháp Vân | 27 và 29/01/2025 buổi tối | lên 323–355, kéo dài vài giờ | 31–63 | Các ngày giáp Tết Ất Tỵ, kéo dài nhiều giờ: nhiều khả năng nguồn cục bộ có thật |
| Vân Hà | 3 lần tăng vọt, đều lúc 19 giờ (18/10, 26/10, 22/11/2024) | lên 209–255 rồi về sau 1 giờ | 18–28 | Lặp lại cùng giờ buổi tối: giống nguồn đốt cục bộ hơn là lỗi |
| Sài Sơn, Sóc Sơn, Xuân Mai | 4 lần | lên 213–276 | 19–144 | Xuân Mai 01/01/2025: lân cận cũng tăng 42 |

Ba điều rút ra:

- **Không có bước nhảy lớn nào là sự kiện toàn thành phố.** Đợt ô nhiễm toàn thành phố tăng dần qua nhiều giờ (hình `08_dot_o_nhiem.png`: đợt nặng nhất đạt trung vị 114 µg/m³ trung bình 24 giờ vào 20/01/2025, 12 trạm cùng tăng), không nhảy 150 trong một giờ. Luật "nhảy vọt" vì vậy ít khi báo nhầm đợt ô nhiễm toàn thành phố; giá trị chính của lớp lân cận nằm ở chỗ khác: xác nhận z-score cao kéo dài là sự kiện thật.
- **Lớp lân cận không phân biệt được lỗi cảm biến với nguồn thải cục bộ** (pháo hoa, đốt rơm rạ, đốt rác). Cả hai đều là "một trạm lệch khỏi lân cận". Nên đổi tên hai nhãn đầu ra thành "sự kiện diện rộng" và "bất thường cục bộ (lỗi cảm biến hoặc nguồn cục bộ)", và nêu giới hạn này.
- **Hình dạng giúp tách thêm một phần**: gai đúng một giờ rồi về mức cũ (7441 ngày 22/03/2025, Cung thiếu nhi, Pháp Vân 27/10) giống lỗi; tăng kéo dài vài giờ hoặc lặp lại cùng giờ nhiều ngày (Vân Hà, Pháp Vân dịp Tết) giống nguồn thật. Có thể thêm một đặc trưng "độ dài sự kiện" vào quy tắc phân loại.

Các bước nhảy này là "bất thường chưa gán nhãn" trong nền chèn lỗi. Khi tính precision phải loại các giờ này khỏi mẫu âm, hoặc báo cáo precision theo cả hai cách.

Hình: `07_buoc_nhay_lon.png`.

## Độ phủ và chia tập

Hình `01a_do_phu_tram_chinh.png` và `01b_do_phu_ha_noi_2024_2026.png`.

**Cho phát hiện bất thường (Hà Nội):** dùng 02/2024–04/2025 như đã chốt, nhưng báo cáo kết quả chính trên cửa sổ dày 10/2024–02/2025, nơi hầu hết trạm phủ gần 100%. Phần 02–09/2024 dùng để chọn tham số (ngưỡng, R, cửa sổ), tránh chọn tham số và đánh giá trên cùng một đoạn.

**Cho dự báo (hai trạm chính):**

| Tập | Giai đoạn | Hà Nội: giờ hợp lệ (độ phủ) | Hà Nội: mẫu đủ lag 1, 24 và đích +24h | TP.HCM: giờ hợp lệ (độ phủ) | TP.HCM: mẫu đủ |
|---|---|---|---|---|---|
| Train | 2017–2019 | 18.545 (70,6%) | 13.765 | 20.723 (78,9%) | 15.994 |
| Validation | 2020 | 8.157 (92,9%) | 7.048 | 8.364 (95,2%) | 7.682 |
| Test | 2021 | 4.966 (56,7%) | 4.278 | 7.692 (87,8%) | 6.634 |

- Mỗi tập đều trọn năm nên có đủ các mùa.
- Tập test của Hà Nội năm 2021 chỉ phủ 56,7% (mất 3.216 giờ liền từ 18/01/2021, đúng mùa ô nhiễm). Phương án tốt hơn cho Hà Nội: train 2017–2021, validation 2023 (5.646 giờ), test 2024 (7.218 giờ). Khi đó test của Hà Nội trùng giai đoạn có trạm lân cận, dùng được đặc trưng "trung vị thành phố". TP.HCM giữ cách chia trong bảng vì không còn dữ liệu sau 2023.
- Số mẫu "đủ" trong bảng mới tính với lag 1, lag 24 và đích +24h. Nếu bắt buộc đủ cả lag 168 thì ít hơn; LightGBM xử lý được giá trị thiếu nên không cần bắt buộc.

## Đã cập nhật vào dàn ý

Các tham số và kết luận trên đã ghi vào `DAN-Y-PROJECT.md`: mục 4.4 (ngưỡng làm sạch và luật), 4.5 (nhãn lớp 3, R = 25 km, tối thiểu 3 trạm, loại Minh Khai, giới hạn cục bộ), 4.6 (đoạn chọn tham số và đoạn đánh giá), 4.7 (chia tập riêng từng thành phố).

## Giới hạn

- Nhận xét "pháo hoa", "đốt cục bộ" là suy đoán từ thời điểm và hình dạng, không có nguồn xác nhận độc lập.
- Chưa có dữ liệu thời tiết.
- EDA là script chạy lại được, chưa phải notebook như dàn ý ghi. Nếu môn học yêu cầu nộp notebook thì cần chuyển.
- Tương quan theo khoảng cách chỉ tính cho Hà Nội; TP.HCM không đủ trạm.
