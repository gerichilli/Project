# Bước 6. Đưa dự báo vào luồng (hai mô hình chạy song song)

Làm ngày 04/12/2026. Mọi con số lấy từ `data/stream_out/b6/so_sanh.json`.

## Kết quả chính

Dự báo trong luồng trùng tuyệt đối với dự báo ngoại tuyến trên cùng kho dữ liệu: 116.031 dự báo cho mỗi mô hình, đủ khoá ở cả hai phía, độ lệch lớn nhất là 0,0 ở cả ba mốc.

Chuỗi chạy: Kafka → job 1 (lưới giờ, lớp 1 và 2) → job 2 (lớp 3) → **job 3 (dự báo)**. Dữ liệu phát lại là Hà Nội 02/2024–04/2025 bản sạch (không chèn lỗi), 23 cảm biến, 120.716 thông điệp, vẫn có nhiễu đường truyền như bước 4 (5% đảo thứ tự, 1% trễ, 2% trùng, 25 bản tin hỏng).

Job 3 phục vụ cùng lúc hai mô hình như bạn yêu cầu:

| Mô hình | Học trên | Đặc trưng | Chấm công bằng được |
|---|---|---|---|
| `dai_su_quan` | Hai trạm ngoại giao, 2017–2023 (mô hình bước 5) | Đủ 38 cột | Cả luồng |
| `mang_tram` | 22 cảm biến Hà Nội, 02–12/2024 | 36 cột (bỏ mã cảm biến, mã thành phố) | Chỉ từ 01/2025 |

## Sai số trong luồng

Giai đoạn 01–04/2025 là giai đoạn cả hai mô hình đều chưa thấy, nên đây là bảng để so:

| Nhóm | Mốc | n | RMSE persistence | RMSE `dai_su_quan` (skill) | RMSE `mang_tram` (skill) |
|---|---|---|---|---|---|
| Mọi cảm biến (trừ trạm hỏng) | +1h | 20.571 | 12,32 | 11,53 (6,5%) | 10,97 (11,0%) |
| Mọi cảm biến (trừ trạm hỏng) | +6h | 20.384 | 27,92 | 22,88 (18,1%) | 22,11 (20,8%) |
| Mọi cảm biến (trừ trạm hỏng) | +24h | 19.954 | 28,90 | 25,73 (11,0%) | 25,10 (13,2%) |
| Riêng trạm Đại sứ quán | +1h | 2.248 | 17,93 | 15,51 (13,5%) | 15,46 (13,8%) |
| Riêng trạm Đại sứ quán | +6h | 2.228 | 33,64 | 26,85 (20,2%) | 28,07 (16,6%) |
| Riêng trạm Đại sứ quán | +24h | 2.198 | 36,84 | 32,61 (11,5%) | 32,13 (12,8%) |

- Trên toàn mạng, `mang_tram` tốt hơn ở cả ba mốc (RMSE thấp hơn 2,4–4,9%).
- Riêng tại trạm Đại sứ quán, `dai_su_quan` tốt hơn ở +6h; hai mốc còn lại gần như ngang nhau.
- Cả hai đều hơn persistence ở mọi ô.

Giai đoạn 02–12/2024, `dai_su_quan` đạt skill 5,5% / 19,7% / 11,8% trên mọi cảm biến (nó chưa từng thấy 22 trong 23 cảm biến này). Số của `mang_tram` trong giai đoạn đó (21% / 39% / 23%) **không dùng được** vì đó chính là dữ liệu nó đã học.

## Kiểm tra trùng khớp

**A. Trong luồng so với ngoại tuyến trên cùng kho.** Đọc cả kho `final` một lượt bằng pandas trên máy thật (pandas 2.2, LightGBM 4.7), tính đặc trưng một lần cho 15 tháng, chạy lại hai mô hình, rồi so với cái job 3 đã ghi qua 65 micro-batch trong container (pandas 2.0, LightGBM 4.6, mỗi batch chỉ nạp 200 giờ lịch sử).

| Mô hình | Ngoại tuyến | Trong luồng | Khớp khoá | Lệch lớn nhất +1h / +6h / +24h |
|---|---|---|---|---|
| `dai_su_quan` | 116.031 | 116.031 | 116.031 | 0,0 / 0,0 / 0,0 |
| `mang_tram` | 116.031 | 116.031 | 116.031 | 0,0 / 0,0 / 0,0 |

Không có khoá trùng trong đầu ra.

**B. Trong luồng so với dự báo đã lưu ở bước 5** (trạm Đại sứ quán, năm 2024, 6.512 giờ chung). Hai bên dùng cùng mô hình nhưng khác lịch sử: bước 5 thấy dữ liệu từ 2016, luồng chỉ thấy từ 01/02/2024.

| Khoảng | n | Trùng khớp +1h | +6h | +24h |
|---|---|---|---|---|
| 200 giờ đầu của luồng | 198 | 99 | 45 | 44 |
| Từ giờ thứ 200 | 6.314 | 6.307 | 6.298 | 6.299 |

- 200 giờ đầu lệch là đúng dự kiến: luồng chưa có đủ 168 giờ lịch sử cho các lag.
- Từ giờ 200 còn 7–16 dòng lệch (tối đa 5,5 µg/m³ ở +24h). Giá trị giờ của hai kho trùng nhau hoàn toàn; chỗ khác là cờ bất thường tại 74 giờ của trạm này, vì bộ phát hiện trong luồng không có lịch sử trước 02/2024. Tôi chưa đối chiếu từng dòng lệch với 74 giờ đó, nên đây là nguyên nhân có khả năng nhất chứ chưa phải đã chứng minh.

## Lỗi tìm ra nhờ phép kiểm tra A

Lần chạy đầu, A không đạt: 225 trên 116.031 dự báo +1h của `dai_su_quan` lệch, tối đa 2,4 µg/m³.

- **Nguyên nhân:** `rolling().mean()` và `rolling().std()` của pandas tính cộng dồn, nên kết quả lệch cỡ 1e-13 tuỳ chuỗi bắt đầu từ đâu. Cửa sổ 200 giờ trong luồng và chuỗi 15 tháng ngoại tuyến cho hai số khác nhau ở chữ số thứ 13, đủ để một nhánh cây rẽ hướng khác.
- **Vì sao bước 5 không bắt được:** phép thử "cắt tương lai" lúc đó so có dung sai 1e-9.
- **Sửa:** `streaming/dac_trung.py` giờ tính trung bình, độ lệch chuẩn, min, max thẳng trên đúng các giá trị của cửa sổ. Đã học lại mô hình bước 5 (số liệu nhích ở chữ số thứ ba, báo cáo bước 5 đã cập nhật) và đổi phép thử sang so bằng nhau tuyệt đối.

## Cách job 3 hoạt động

`streaming/spark/job_du_bao.py` đọc thư mục `final` của job 2 như một nguồn streaming. Với mỗi micro-batch (`foreachBatch`):

1. Lấy danh sách (cảm biến, giờ) vừa tới.
2. Đọc lại từ kho đúng cửa sổ cần: từ giờ nhỏ nhất của batch lùi 200 giờ, tới giờ lớn nhất của batch.
3. Gọi cùng hàm `tao_dac_trung` đã dùng lúc huấn luyện.
4. Chạy mọi mô hình, chỉ cho giờ có giá trị hợp lệ.
5. Ghi một file Parquet đặt tên theo `batch_id` (ghi file tạm rồi đổi tên), nên batch chạy lại sau sự cố sẽ ghi đè chứ không sinh dòng trùng.

**Thời gian xử lý** (65 batch, trung vị 2.191 giờ-cảm biến mới và 9.212 dòng lịch sử mỗi batch):

| Khâu | Trung vị | p95 |
|---|---|---|
| Đọc lịch sử từ kho | 0,34 s | 0,48 s |
| Tạo đặc trưng | 0,08 s | 0,10 s |
| Hai mô hình × ba mốc + ghi | 0,02 s | 0,06 s |
| Cả batch | 0,46 s | 0,60 s |

Khoảng 7.600 dự báo mỗi giây tính trên cả hai mô hình. Đọc lại kho chiếm ba phần tư thời gian. Đây là số của một lần chạy trên hai lõi; bước 7 mới đo có lặp lại.

## Giới hạn và việc chưa làm

- Job 3 chạy sau khi job 1 và job 2 đã xong (đọc dồn kho có sẵn), chưa chạy ba job đồng thời. Thời gian trên vì thế là thời gian xử lý, không phải độ trễ đầu-cuối.
- Dự báo cho giờ t chỉ ra sau khi job 1 và job 2 chốt giờ đó, tức chậm theo watermark (72 giờ + 7 ngày ở cấu hình này). Dùng thật thì dự báo +1h và +6h đã quá hạn khi ra tới nơi; cần watermark ngắn hơn nhiều hoặc một nhánh dự báo riêng không chờ lớp 3. Chưa làm.
- Chưa thử giết job 3 giữa chừng để kiểm tra việc ghi đè theo `batch_id` có thật sự không sinh trùng.
- `mang_tram` chỉ có 4 tháng để chấm công bằng và không dò lại tham số (dùng số lá của bước 5).
- Chưa chạy trên TP.HCM.
- Lần chạy đầu của `chay.sh` dừng ở bước chờ job 1 vì điều kiện chờ sai (Spark không ghi tiến độ khi rảnh); job 1 lúc đó đã đọc đủ 120.741 bản ghi. Tôi chạy tiếp job 2 và job 3 bằng tay rồi sửa điều kiện chờ, nhưng **chưa chạy lại `chay.sh` từ đầu** sau khi sửa.

## Cách chạy lại

```bash
python3 scripts/buoc5/chuan_bi.py && python3 scripts/buoc5/du_bao.py
python3 scripts/buoc6/hoc_mang_tram.py
bash scripts/buoc6/chay.sh b6
python3 scripts/buoc6/so_sanh.py data/stream_out/b6
```

## File

| File | Nội dung |
|---|---|
| `streaming/spark/job_du_bao.py` | Job 3: `foreachBatch` dự báo với nhiều mô hình |
| `streaming/dac_trung.py` | Hàm đặc trưng dùng chung (đã bỏ `rolling()`) |
| `streaming/spark/Dockerfile` | Thêm `lightgbm` 4.6 và `libgomp1` |
| `docker-compose.yml` | Gắn thêm thư mục `models/` vào container Spark |
| `scripts/buoc6/hoc_mang_tram.py` | Chép mô hình bước 5 sang `models/dai_su_quan/`, học `models/mang_tram/` |
| `scripts/buoc6/chay.sh` | Chạy cả chuỗi |
| `scripts/buoc6/so_sanh.py` | Bốn phép kiểm tra A–D |
| `data/stream_out/b6/forecast/` | Dự báo trong luồng (65 file) |
| `data/stream_out/b6/so_sanh.json` | Toàn bộ số liệu |
