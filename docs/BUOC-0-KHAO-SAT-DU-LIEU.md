# Bước 0. Khảo sát dữ liệu OpenAQ cho Hà Nội và TP.HCM

Ngày làm: 01/12/2026 (cập nhật cùng ngày sau khi có API key OpenAQ, xem mục "Trạm lân cận tìm qua API"). Nguồn: kho lưu trữ công khai của OpenAQ trên AWS (`openaq-data-archive`, thư mục `records/csv.gz/locationid=<mã>/year=/month=/`), tải không cần tài khoản.

## Kết luận

1. **Hà Nội có mạng trạm đủ dày để đối chiếu lân cận, TP.HCM thì không.** Qua API, trong 50 km quanh Hà Nội có 43 trạm PM2.5 (37 trạm trong 25 km), phần lớn thuộc mạng quan trắc của thành phố Hà Nội, có dữ liệu từ 29/01/2024. TP.HCM chỉ có 1 cảm biến giá rẻ chạy dài (CMT8, từ 19/11/2024), không lúc nào có đủ 3 trạm cùng đo.
2. **Lớp "đối chiếu trạm lân cận" chạy được cho Hà Nội giai đoạn 02/2024–04/2025**: 7.924 giờ trạm chính (7441) có giá trị hợp lệ cùng lúc với ít nhất 2 trạm khác trong 10 km. Với TP.HCM lớp này phải ghi "không xác định".
3. **Trạm chính TP.HCM (7440) không có giá trị hợp lệ nào từ năm 2024**; hai trạm chính ngừng hẳn vào tháng 3–4/2025.
4. **Giai đoạn sạch nhất của hai trạm chính là năm 2020**: 92,9% giờ hợp lệ ở Hà Nội, 95,2% ở TP.HCM, 8.023 giờ cả hai cùng hợp lệ. Giai đoạn này không có trạm lân cận.
5. **Dữ liệu thật đã chứa sẵn các loại lỗi mà đề tài muốn phát hiện** (giá trị cờ -999, giá trị kẹt 985, đứng yên, mất tín hiệu dài). Đây là điểm mạnh cho báo cáo.

Lượt quét đầu trên kho AWS (mã trạm 1–15000) chỉ thấy hai trạm chính vì các trạm còn lại có mã từ 2,1 triệu trở lên.

## Hai trạm tìm được

| | Hà Nội | TP.HCM |
|---|---|---|
| Mã trạm (location_id) | 7441 | 7440 |
| Tên trong dữ liệu | US Diplomatic Post: Hanoi | US Diplomatic Post: Ho Chi Minh City |
| Toạ độ | 21.0219, 105.8188 | 10.7828, 106.7000 |
| Mã cảm biến (sensors_id) | 21632 | 21631 |
| Thông số | pm25 (µg/m³) | pm25 (µg/m³) |
| Bản ghi đầu | 09/11/2016 | 09/11/2016 |
| Bản ghi cuối | 09/04/2025 | 04/03/2025 |
| Số bản ghi theo giờ | 59.387 | 60.722 |
| Số file ngày | 2.578 | 2.639 |

Dữ liệu thô đã tải về `data/openaq_raw/` (20 MB). Cột: `location_id, sensors_id, location, datetime, lat, lon, parameter, units, value`. Thời gian ghi theo giờ địa phương kèm múi giờ.

## Tỉ lệ giờ hợp lệ theo năm

"Hợp lệ" = có bản ghi, giá trị từ 0 đến 600 và khác 985.

| Năm | Hà Nội | TP.HCM | Số giờ cả hai cùng hợp lệ |
|---|---|---|---|
| 2016 (từ 09/11) | 92,2% | 95,4% | 1.100 |
| 2017 | 79,1% | 74,1% | 6.144 |
| 2018 | 74,1% | 78,2% | 5.852 |
| 2019 | 58,5% | 84,3% | 4.780 |
| 2020 | 92,9% | 95,2% | 8.023 |
| 2021 | 56,7% | 87,8% | 4.585 |
| 2022 | 35,2% | 42,2% | 1.675 |
| 2023 | 64,4% | 31,4% | 2.041 |
| 2024 | 82,2% | 0,0% | 0 |
| 2025 (đến lúc ngừng) | 95,7% | 0,0% | 0 |

Tổng số giờ cả hai trạm cùng hợp lệ: 34.200.

## Lỗi có sẵn trong dữ liệu thật

| Hiện tượng | Hà Nội | TP.HCM |
|---|---|---|
| Giá trị cờ -999 | 8.197 bản ghi | 13.312 bản ghi |
| Giá trị âm khác (-15 đến gần 0) | 163 | 243 |
| Giá trị kẹt 985 | 0 | 2.737 bản ghi (đoạn dài nhất 236 giờ liền, từ 08/09/2023) |
| Đoạn -999 liên tục dài nhất | 1.362 giờ (từ 02/07/2019) | 8.361 giờ (từ 21/03/2024 đến hết) |
| Đoạn mất bản ghi | 1.242 đoạn, 31 đoạn dài hơn 24 giờ, dài nhất 3.216 giờ (từ 18/01/2021) | 1.177 đoạn, 21 đoạn dài hơn 24 giờ, dài nhất 3.293 giờ (từ 02/11/2023) |
| Bản ghi trùng giờ | 0 | 0 |

Trong số các đoạn mất bản ghi, hơn 60% chỉ dài 1 giờ.

## Số liệu để chọn tham số (tính trên giá trị hợp lệ)

| | Hà Nội | TP.HCM | Dùng để chọn |
|---|---|---|---|
| Trung vị PM2.5 | 35,9 | 21,6 | |
| Phân vị 95 / 99 | 114 / 168 | 58 / 90 | ngưỡng cảnh báo ô nhiễm |
| Giá trị lớn nhất | 555 | 437 | ngưỡng trên "vô lý" phải cao hơn mức này |
| Số giờ trên 100 µg/m³ | 3.723 | 303 | Hà Nội có nhiều đợt ô nhiễm thật để thử |
| Chênh lệch giữa hai giờ liền nhau: trung vị / p99 / p99,9 / lớn nhất | 4 / 53 / 127 / 418 | 4 / 33 / 92 / 328 | ngưỡng luật "nhảy vọt" |
| Đoạn cùng một giá trị: ≥ 3 giờ / ≥ 4 giờ / ≥ 6 giờ | 401 / 64 / 4 | 476 / 83 / 10 | ngưỡng k của luật "đứng yên" |
| Đoạn cùng giá trị dài nhất | 10 giờ | 49 giờ (giá trị 36, tháng 4/2023; cùng tháng có 43 và 35 giờ kẹt ở 347) | |

Gợi ý từ số liệu:
- Luật "đứng yên" nên đặt k từ 6 giờ trở lên. Đặt k = 3 sẽ báo nhầm hàng trăm đoạn bình thường, vì giá trị được làm tròn nên trùng nhau vài giờ là chuyện thường.
- Ngưỡng "nhảy vọt" theo chênh lệch một giờ nên nằm quanh phân vị 99,9 (khoảng 90–130 µg/m³) và phải khác nhau giữa hai thành phố.
- Không được đặt ngưỡng trên vật lý ở 500: Hà Nội có giờ đạt 555.

## Trạm lân cận tìm qua API

Danh sách đầy đủ kèm toạ độ, khoảng cách, ngày đầu và cuối: `data/tram_lan_can_openaq.json`. Dữ liệu thô của 31 trạm hoạt động từ 60 ngày trở lên đã tải về `data/openaq_raw/` (tổng 64 MB).

**Hà Nội.** Số trạm PM2.5: 29 trong 10 km, 37 trong 25 km, 43 trong 50 km. Trừ hai trạm ngoại giao Mỹ, một trạm SPARTAN và hai cảm biến giá rẻ, còn lại đều là trạm chuẩn của mạng quan trắc Hà Nội. Nhiều trạm chỉ chạy vài ngày hoặc vài tháng; các trạm dùng được:

| Mã | Tên | Cách trạm chính | Giai đoạn | Giờ hợp lệ | Độ phủ | Tương quan với 7441 |
|---|---|---|---|---|---|---|
| 2161292 | 46 Lưu Quang Vũ | 2,1 km | 01/2024–11/2026 | 17.261 | 69,6% | 0,63 |
| 2161296 | Đào Duy Từ | 3,8 km | 01/2024–06/2025 | 6.076 | 49,5% | 0,89 |
| 2161309 | Pháp Vân | 8,8 km | 01/2024–02/2025 | 6.810 | 76,1% | 0,83 |
| 2161306 | Minh Khai, Bắc Từ Liêm | 8,8 km | 01/2024–11/2026 | 7.992 | 32,2% | 0,52 |
| 2161290 | An Khánh | 10,7 km | 01/2024–06/2025 | 9.411 | 78,8% | 0,80 |
| 2161320 | Vân Hà | 17,2 km | 01/2024–06/2025 | 10.506 | 88,0% | 0,79 |
| 2161311 | Sài Sơn | 17,8 km | 02/2024–02/2025 | 7.499 | 84,7% | 0,77 |
| 4946813 | 1 Giải Phóng (ĐHBK) | 3,0 km | 07/2025–11/2026 | 11.173 | 92,5% | không trùng thời gian |
| 4946812 | Công viên Nhân Chính | 3,3 km | 07/2025–11/2026 | 11.796 | 96,0% | không trùng thời gian |
| 4946811 | 556 Nguyễn Văn Cừ | 7,3 km | 07/2025–07/2026 | 7.819 | 86,5% | không trùng thời gian |

Bảng đầy đủ 29 trạm: chạy `scripts/buoc0/do_phu_lan_can.py`.

- Từ 02/2024 đến 04/2025, trung bình mỗi giờ có 5–13 trạm trong 25 km cùng có giá trị hợp lệ.
- 7.924 giờ trạm 7441 hợp lệ cùng lúc với ít nhất 2 trạm khác trong 10 km (trên 9.483 giờ hợp lệ của 7441 từ 2024).
- Từ 05/2025 trạm 7441 ngừng, nhưng mạng Hà Nội vẫn có 3–5 trạm chạy đến 11/2026 (22.613 giờ từ 2024 có ít nhất 3 trạm trong 25 km).
- Tương quan theo giờ giữa 7441 và các trạm lân cận là 0,52–0,89, cao nhất ở độ lệch 0 giờ với 4 trong 5 trạm đã thử (riêng 2161292 cao nhất ở lệch 2 giờ, 0,70). Vậy không có lệch múi giờ giữa hai nguồn.
- Trung vị chênh lệch tuyệt đối giữa 7441 và từng trạm lân cận là 11–25 µg/m³, lớn so với trung vị nồng độ khoảng 30. Ngưỡng của lớp đối chiếu phải tính theo độ lệch so với trung vị các trạm lân cận sau khi chuẩn hoá từng trạm, không dùng chênh lệch tuyệt đối cố định.
- Các trạm mạng Hà Nội gần như không có giá trị hỏng (0–0,5%), khác hẳn hai trạm ngoại giao (14% và 27%).

**TP.HCM.** 20 trạm trong 25 km nhưng 15 trạm là cảm biến HabitatMap chỉ chạy 1–2 ngày hoặc không có ngày. Dùng được: CMT8 (mã 3276359, AirGradient, cách 3,3 km, 11/2024–11/2026, 16.377 giờ, phủ 92,4%) và Care Centre (mã 6068138, 2 tháng cuối 2025). Không giờ nào có đủ 3 trạm, và CMT8 không trùng thời gian với giá trị hợp lệ nào của trạm 7440.

## Lỗi có sẵn ở các trạm lân cận

Bản đồ trạm: `hinh/ban_do_tram.png`. Bảng đầy đủ từng trạm: chạy `scripts/buoc0/loi_lan_can.py` (kết quả lưu ở `data/loi_co_san_tram_lan_can.json`).

- **Phần lớn trạm mạng Hà Nội sạch:** không có giá trị âm, không có giá trị trên 600, không có đoạn đứng yên từ 6 giờ. Lỗi chủ yếu là mất bản ghi: mỗi trạm có 13–290 đoạn mất, nhiều trạm có đoạn mất dài hàng nghìn giờ.
- **Trạm Minh Khai, Bắc Từ Liêm (mã 2161306) là trạm hỏng thật:** 40 giá trị trên 600 (từ 604 đến 4.988 µg/m³, rải từ 06/2024 đến 05/2026, 39 giá trị nằm trong giai đoạn đánh giá 02/2024–04/2025), 70 giá trị bằng 0, 7 đoạn đứng yên từ 6 giờ (dài nhất 17 giờ ở giá trị 0), chênh lệch một giờ lớn nhất 576. Trạm này cũng có tương quan thấp nhất với 7441 (0,52). Nên loại khỏi nhóm lân cận khi tính median, và giữ lại làm ví dụ lỗi thật để minh hoạ.
- **Vài bước nhảy đơn lẻ cần xem ở EDA:** Cung thiếu nhi (2161294) có bước nhảy 350, Lưu Quang Vũ (2161292) 316, Pháp Vân (2161309) 251, Vân Hà (2161320) 222. Chưa xác định là lỗi hay đợt ô nhiễm thật.
- **Chênh lệch một giờ ở phân vị 99,9 của các trạm lân cận là 16–136 µg/m³** (trừ Minh Khai 347), cùng cỡ với trạm 7441 (127). Ngưỡng "nhảy vọt" quanh 90–130 vẫn hợp lý.
- **Ba trạm mới từ 07/2025 (mã 49468xx) ghi khoảng 10 bản ghi mỗi giờ**, các trạm còn lại 1 bản ghi mỗi giờ. Bước làm sạch phải gộp về giờ trước khi so sánh.
- **Cảm biến Dragon (6123215) có 18 giá trị 0** và một đoạn đứng yên 7 giờ ở 0; nằm ngoài giai đoạn đánh giá.
- **Nền chèn lỗi không hoàn toàn sạch:** ngoài Minh Khai, cần coi các bước nhảy lớn ở trên là lỗi chưa gán nhãn khi tính precision.

## Hệ quả cho đề tài

**Phần đối chiếu trạm lân cận.** Làm cho Hà Nội, giai đoạn 02/2024–04/2025, với 7441 cộng các trạm mạng Hà Nội trong 10–25 km. TP.HCM ghi "không xác định" ở lớp này và nêu rõ trong phần giới hạn. Không cần thêm Bangkok. Cảm biến CMT8 có thể dùng cho TP.HCM giai đoạn 2025–2026 ở phần luật, z-score và dự báo nếu muốn có dữ liệu gần đây.

**Hệ quả về giai đoạn dữ liệu.** Có hai giai đoạn với vai trò khác nhau: 2017–2021 (hai trạm chính, chuỗi dài, dùng cho dự báo và chèn lỗi) và 02/2024–04/2025 (Hà Nội nhiều trạm, dùng cho lớp lân cận). **Đã chốt (01/12/2026):** chèn lỗi tổng hợp vào Hà Nội giai đoạn 02/2024–04/2025 và đánh giá cả ba lớp trên cùng tập này. Giai đoạn 2017–2021 của hai trạm chính chỉ dùng cho dự báo.

**Phần dự báo.** Dùng 2017–2021 cho TP.HCM và 2017–2024 cho Hà Nội. Hai chuỗi tổng cộng khoảng 95.000 giờ hợp lệ (Hà Nội 51.027, TP.HCM 44.430), đủ cho LightGBM. Năm 2020 nên để làm tập kiểm thử hoặc làm nền chèn lỗi tổng hợp vì sạch nhất.

**Phần đo throughput.** Hai trạm chính theo giờ chỉ có khoảng 120.000 bản ghi; 31 trạm lân cận thêm khoảng 190.000 giờ PM2.5 hợp lệ, vẫn quá ít để tạo tải. Cần nhân bản thành nhiều cảm biến ảo (cùng chuỗi, thêm nhiễu và mã khác). Phải ghi rõ trong phần phạm vi.

**Phần chèn lỗi tổng hợp.** Nền lấy từ Hà Nội 02/2024–04/2025 (7441 cộng các trạm mạng Hà Nội), sau khi loại -999, giá trị âm và các tháng 7441 gần như trống (08/2024, 12/2024, 04/2025). Các lỗi thật (985, đoạn kẹt 36/347 ở TP.HCM tháng 4/2023) có thể dùng làm ví dụ minh hoạ định tính bên cạnh lỗi tổng hợp.

## Cách làm lại

Mã nằm trong `scripts/buoc0/`:
- `quet_ma_tram.py <từ> <đến> <năm>`: quét dải mã trạm trên kho AWS, lấy tên và toạ độ, in các trạm trong vùng toạ độ Việt Nam.
- `tai_tram.py <thư mục> <mã>...`: tải toàn bộ file ngày của các trạm.
- `do_phu.py <thư mục>`: tính các bảng của hai trạm chính.
- `tim_tram_lan_can.py [bán kính km]`: liệt kê trạm PM2.5 quanh hai thành phố qua API (đọc `OPENAQ_API_KEY` trong file `.env`).
- `do_phu_lan_can.py`: độ phủ, số trạm cùng đo theo tháng và tương quan với trạm chính.
- `loi_lan_can.py`: lỗi có sẵn của từng trạm (giá trị vô lý, đứng yên, nhảy vọt, mất bản ghi).
- `ve_ban_do.py`: vẽ `hinh/ban_do_tram.png`.

Danh sách 5.453 trạm (mã dưới 15000) có dữ liệu năm 2024 kèm toạ độ: `data/tram_co_du_lieu_2024_ma_duoi_15000.json`.

## Giới hạn của khảo sát này

- Lượt quét kho AWS chỉ xét mã trạm 1–15000; trạm mã lớn hơn lấy từ API ngày 01/12/2026, bán kính 50 km.
- Các bước nhảy lớn ở trạm lân cận mới được đếm, chưa xem từng trường hợp để phân biệt lỗi với ô nhiễm thật.
- Bản đồ chỉ vẽ vị trí tương đối theo km, không có nền địa hình hay ranh giới hành chính.
- Đã quét cả năm 2024 và năm 2019: trong bán kính 100 km quanh Hà Nội và TP.HCM, cả hai lượt đều chỉ thấy đúng hai trạm 7441 và 7440. Trạm chỉ hoạt động ngoài hai năm này vẫn có thể bị sót.
- Ngưỡng "hợp lệ" 0–600 là tạm đặt để khảo sát, chưa phải ngưỡng cuối của bước làm sạch.
