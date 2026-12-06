---
title: "Xây dựng pipeline streaming phát hiện bất thường và dự báo ngắn hạn PM2.5 tại Hà Nội và TP.HCM"
subtitle: "Báo cáo đồ án môn DS200 – Phân tích dữ liệu lớn"
author: "[Họ tên – MSSV]"
date: "Tháng 12/2026"
lang: vi
---

**Giảng viên hướng dẫn:** [tên giảng viên]

**Mã nguồn và dữ liệu:** thư mục `Project` nộp kèm. Mọi con số trong báo cáo lấy từ file kết quả do script sinh ra; đường dẫn file ghi ở cuối mỗi mục.

# Tóm tắt

Đề tài xây một pipeline xử lý luồng chạy trên một máy bằng Docker, gồm Kafka và ba job Spark Structured Streaming nối tiếp nhau. Pipeline đọc số đo PM2.5 theo giờ của OpenAQ được phát lại có gây nhiễu (trễ, đảo thứ tự, trùng), làm sạch, gắn cờ bất thường bằng ba lớp (luật, robust z-score, đối chiếu trạm lân cận) và dự báo +1 giờ, +6 giờ, +24 giờ bằng LightGBM.

Kết quả chính:

- **Tính đúng của luồng.** Với watermark 6 giờ, đầu ra không có khoá lặp và mất 0,77% bản ghi gốc, tất cả do trễ từ 11 giờ trở lên. Giết Spark bằng SIGKILL 24 lần ở 19 kịch bản trên cả bốn job, đầu ra sau khi khởi động lại trùng lần chạy không sự cố.
- **Hiệu năng.** Job làm sạch xử lý khoảng 100 nghìn thông điệp/giây với 1 lõi và 262–267 nghìn với 4 lõi (4–8 partition). Số lõi là yếu tố quyết định; thêm partition khi chỉ có 1 lõi không có tác dụng.
- **Bất thường.** Trên 200 lỗi tổng hợp của tập test, đủ ba lớp bắt được 87,5% sự kiện với precision 0,69 (F1 0,77). Lỗi có hình dạng rõ (đứng yên, mất tín hiệu, nhảy vọt) bắt được 95–100%; trôi dần và nhiễu lớn chỉ 70–72,5%. Lớp lân cận giảm số giờ báo nhầm trong sự kiện diện rộng từ 91 xuống 43.
- **Dự báo.** LightGBM hơn persistence 6,5% / 21% / 14% RMSE ở Hà Nội và 8% / 24% / 18% ở TP.HCM. Học trên dữ liệu chưa làm sạch thì kém cả persistence.

Hạn chế chính: cảnh báo và dự báo ra chậm đúng bằng watermark (tới 10 ngày dữ liệu ở cấu hình đã chạy), nên hệ thống hiện mới đúng về kết quả chứ chưa kịp thời; lỗi dùng để đánh giá là lỗi tổng hợp; mọi phép đo hiệu năng làm trên một máy.

# Chương 1. Giới thiệu

## 1.1 Bối cảnh

PM2.5 là chỉ số ô nhiễm không khí được theo dõi nhiều nhất ở các đô thị Việt Nam. Trên dữ liệu của đề tài, trạm Đại sứ quán Mỹ ở Hà Nội có trung bình 45,1 µg/m³ và 89,4% số giờ vượt 15 µg/m³ (mức khuyến nghị trung bình 24 giờ của WHO); con số tương ứng ở TP.HCM là 26,4 µg/m³ và 72,3%. Hà Nội có mùa ô nhiễm rõ: trung vị tháng 12 cao gấp 2,5 lần tháng 7.

## 1.2 Vấn đề

Dữ liệu cảm biến có ba khó khăn khi muốn dùng ngay lúc nó tới:

1. **Cảm biến lỗi.** Dữ liệu OpenAQ thật đã chứa giá trị cờ −999 (22.240 bản ghi), giá trị kẹt 985 (2.832 bản ghi), đoạn đứng yên dài tới 49 giờ và đoạn mất tín hiệu dài hơn 3.000 giờ.
2. **Dữ liệu đến trễ, sai thứ tự, trùng.** Tính toán theo giờ đến sẽ cho cửa sổ sai; phải tính theo giờ đo và quyết định chờ bản ghi trễ bao lâu [A03].
3. **Khó tách lỗi cảm biến khỏi ô nhiễm thật.** Khi có đợt ô nhiễm, số đo biến động mạnh nên phương pháp chỉ nhìn một trạm dễ báo nhầm [C06].

## 1.3 Mục tiêu và câu hỏi nghiên cứu

| Mã | Câu hỏi | Trả lời ở |
|---|---|---|
| RQ1 | Pipeline có xử lý đúng dữ liệu trễ, sai thứ tự, trùng, và khôi phục sau sự cố mà không mất, không trùng bản ghi không? | 7.2, 7.3 |
| RQ2 | Throughput và độ trễ đầu-cuối thay đổi thế nào theo số partition Kafka và số lõi Spark trên một máy? | 7.4 |
| RQ3 | Luật + robust z-score phát hiện từng loại lỗi cảm biến tốt đến đâu? | 7.5 |
| RQ4 | Đối chiếu trạm lân cận giảm được bao nhiêu cảnh báo sai khi có đợt ô nhiễm thật? | 7.5, 7.7 |
| RQ5 | LightGBM với lag features hơn persistence bao nhiêu ở +1h, +6h, +24h? Làm sạch trước có giúp dự báo không? | 7.6 |

## 1.4 Đóng góp, phạm vi, giới hạn

- Một pipeline chạy lại được bằng `docker compose`, có script cho từng thí nghiệm và file kết quả đi kèm.
- Bộ chèn lỗi tổng hợp có nhãn, seed cố định, trên dữ liệu công khai.
- Bằng chứng thực nghiệm cho tính đúng: so từng dòng giữa bản streaming và bản batch, giữa dự báo trong luồng và ngoại tuyến, giữa lần chạy bị giết và lần chạy chuẩn.

Phạm vi: một máy (Apple M4 10 lõi, Docker được cấp 10 CPU và khoảng 8 GB). Dữ liệu theo giờ nên luồng được tạo bằng cách phát lại dữ liệu lịch sử có tăng tốc; để tạo tải cho thí nghiệm hiệu năng, dữ liệu được nhân bản thành cảm biến ảo. Lớp đối chiếu trạm lân cận chỉ đánh giá được ở Hà Nội. Không dùng dữ liệu thời tiết.

# Chương 2. Cơ sở lý thuyết và công trình liên quan

## 2.1 Xử lý luồng

Mô hình Dataflow [A03] tách giờ sự kiện (event time, lúc đo) khỏi giờ xử lý (processing time, lúc hệ thống nhận) và dùng watermark làm ước lượng "đã thấy hết dữ liệu tới thời điểm nào". Watermark là điểm cân bằng: chờ lâu thì đầy đủ hơn nhưng chậm và tốn bộ nhớ trạng thái, chờ ngắn thì bỏ sót bản ghi trễ. Spark Structured Streaming [A01] cung cấp cùng một API DataFrame cho batch và streaming, chạy theo micro-batch [A04], và đạt bảo đảm đúng-một-lần đầu cuối khi có ba điều kiện: nguồn đọc lại được, checkpoint ghi offset và trạng thái, sink idempotent.

## 2.2 Kafka

Kafka [A02] là log phân vùng chỉ ghi nối đuôi. Thứ tự chỉ được bảo đảm trong một partition, nên đề tài dùng mã cảm biến làm khoá để mọi bản ghi của một cảm biến về cùng partition. Log lưu bền và đọc lại được theo offset là điều kiện để Spark khôi phục sau sự cố. Ngữ nghĩa đúng-một-lần trong hệ sinh thái Kafka được bàn ở [A06].

## 2.3 Lỗi dữ liệu cảm biến và phát hiện bất thường

Tổng quan [C03] phân loại lỗi dữ liệu cảm biến (ngoại lai, mất dữ liệu, đứng yên, trôi, nhiễu) và nhận xét các phương pháp khó so sánh với nhau vì quy trình đánh giá không thống nhất. Các tổng quan [C01, C02] phân loại bất thường chuỗi thời gian và so sánh phương pháp thống kê với học máy. Về thống kê bền vững, [C04] chỉ ra vì sao nên dùng median và MAD thay cho trung bình và độ lệch chuẩn: chính điểm bất thường kéo lệch trung bình và làm phình độ lệch chuẩn nên tự che mình.

## 2.4 Phát hiện cảm biến hỏng dựa trên trạm lân cận

[C06] xây phương pháp phát hiện ngoại lai cho mạng cảm biến PM2.5 trong các đợt khói cháy rừng dựa trên so sánh với trạm xung quanh, và đánh giá bằng cách gây nhiễu dữ liệu thật để mô phỏng các loại lỗi. [C07] dùng chuỗi xử lý nhiều bước cho cảm biến PM giá rẻ; [C08] dùng quan hệ không gian qua mạng đồ thị; [C09] dự báo rồi so lệch để tìm cảm biến hỏng. Đề tài dùng ý chung của nhóm này: lỗi phần cứng là chuyện của một thiết bị, còn ô nhiễm quy mô thành phố thì nhiều trạm cùng thấy.

## 2.5 Dự báo PM2.5 ngắn hạn

LightGBM [D01] là cây tăng cường gradient huấn luyện nhanh, xử lý được giá trị thiếu. [D04] và [D05] dùng LightGBM cho PM2.5 theo giờ; cần nói rõ [D04] ước lượng từ khí tượng chứ không dự báo từ lag. [D02] dự báo PM2.5 Bắc Kinh ở đúng ba mốc 1, 6, 24 giờ và báo cáo mô hình tốt nhất chỉ hơn persistence 5,7% / 11,8% / 17,6%; [D03] bàn về baseline persistence. Hai bài này là lý do đề tài luôn đặt kết quả cạnh persistence. Các nghiên cứu ở Việt Nam chủ yếu dùng RF, XGBoost, ANN, LSTM [E01, E02, E05]. Lý do chọn LightGBM ở đây là cân bằng giữa độ chính xác và chi phí vận hành trong luồng, không phải vì nó chắc chắn chính xác nhất.

## 2.6 Hệ thống streaming cho chất lượng không khí

[B01] dùng Kafka cho dữ liệu quan trắc môi trường; [B02] mô tả pipeline của AirQo có kiểm soát chất lượng dữ liệu cảm biến; [B03] phát hiện sự kiện chất lượng không khí bằng luật trên luồng. [E08] mô tả đặc điểm PM2.5 theo giờ ở Hà Nội.

## 2.7 Khoảng trống

Trong 31 tài liệu đã thu thập, chưa thấy công trình nào ghép cả bốn phần: Kafka + Structured Streaming, tách lỗi cảm biến khỏi sự kiện diện rộng, dự báo đa mốc, và đánh giá tính đúng của luồng, cho hai thành phố này. Đây là nhận xét trên tập tài liệu đã đọc, không phải khẳng định về toàn bộ y văn.

*Lưu ý về trích dẫn:* các bài A01–A04, C04, D01 đã đọc toàn văn; các bài còn lại mới đọc tóm tắt hoặc đối chiếu tiêu đề, nên báo cáo chỉ trích ý chính, không trích số liệu chi tiết ngoài các con số của [D02].

# Chương 3. Dữ liệu

## 3.1 Nguồn

Dữ liệu lấy từ kho lưu trữ công khai của OpenAQ trên AWS (`openaq-data-archive`), mỗi trạm một thư mục, mỗi ngày một file CSV. Danh sách trạm lân cận lấy qua API của OpenAQ. Tổng cộng 597.448 bản ghi PM2.5 từ 33 trạm, khớp nguồn từng trạm, không có bản ghi trùng.

![Vị trí các trạm](hinh/ban_do_tram.png)

## 3.2 Trạm và giai đoạn

| Nhóm | Trạm | Giai đoạn | Dùng cho |
|---|---|---|---|
| Hai trạm ngoại giao | 7441 (Hà Nội), 7440 (TP.HCM) | 11/2016–04/2025 | Dự báo |
| Mạng quan trắc Hà Nội | 22 cảm biến trong 25–40 km quanh trạm 7441 | 02/2024–04/2025 | Bất thường, lớp lân cận, dự báo trong luồng |

- Hà Nội có 37 trạm PM2.5 trong 25 km, nhưng nhiều trạm chỉ chạy vài tháng. Cửa sổ dày nhất là 10/2024–02/2025.
- TP.HCM không giờ nào có đủ 3 trạm cùng đo, nên lớp lân cận luôn trả "không xác định" ở thành phố này.
- Trạm Minh Khai (2161306) hỏng thật (40 giá trị trên 600 µg/m³, lên tới 4.988); bị loại khỏi nhóm lân cận và giữ làm ví dụ lỗi thật.

## 3.3 Phân tích khám phá

Lưới giờ có 432.083 dòng (trạm × giờ): 66,3% hợp lệ, 5,9% có bản ghi nhưng giá trị hỏng, 27,8% mất bản ghi.

| | Hà Nội (7441) | TP.HCM (7440) |
|---|---|---|
| Số giờ hợp lệ | 51.027 | 44.430 |
| Trung bình / độ lệch chuẩn (µg/m³) | 45,1 / 33,9 | 26,4 / 24,2 |
| Phân vị 50 / 95 / 99 | 35,9 / 114 / 168 | 21,6 / 58 / 90 |
| Độ lệch phân phối: gốc / sau log(1 + x) | 2,10 / −0,33 | 7,78 / −0,14 |
| Tự tương quan lag 1 / 24 / 168 giờ | 0,92 / 0,56 / 0,20 | 0,91 / 0,71 / 0,20 |

Các kết luận từ EDA được dùng làm tham số:

- Sau log(1 + x) phân phối gần đối xứng, nên z-score tính trên log.
- Tự tương quan lag 1 trên 0,9: persistence ở +1h sẽ rất mạnh.
- Tương quan giữa hai trạm Hà Nội giảm rất chậm theo khoảng cách (0,79 dưới 5 km, 0,72 ở 20–30 km), còn số trạm có dữ liệu tăng nhanh theo bán kính (R = 10 km chỉ 47% số giờ có từ 3 trạm lân cận, R = 25 km là 93%). Vì vậy bán kính lân cận là 25 km.
- Chênh lệch tuyệt đối giữa các trạm 9–12 µg/m³ không phụ thuộc khoảng cách, nên so sánh giữa trạm phải bằng z-score của từng trạm.
- Đoạn cùng một giá trị từ 6 giờ gần như không có ở trạm ghi số nguyên, từ 4 giờ ở trạm ghi số thập phân: đây là ngưỡng k của luật "đứng yên". Gần 60% đoạn thiếu chỉ dài 1 giờ: "mất tín hiệu" báo từ 3 giờ.
- Ngoài trạm hỏng, không trạm nào có giá trị trên 600; ngưỡng trên vật lý đặt ở 1.000 µg/m³.
- Trong 02/2024–04/2025 có 21 bước nhảy từ 150 µg/m³ trong một giờ; cả 21 đều chỉ xảy ra ở một trạm. Đợt ô nhiễm toàn thành phố tăng dần qua nhiều giờ chứ không nhảy trong một giờ.

![Các đợt ô nhiễm ở Hà Nội](hinh/buoc1/08_dot_o_nhiem.png)

## 3.4 Chia tập

| Bài toán | Chọn tham số | Đánh giá |
|---|---|---|
| Bất thường (Hà Nội) | 02–09/2024 | 10/2024–02/2025 |
| Dự báo, Hà Nội (7441) | train 2017–2021, validation 2023 | test 2024 |
| Dự báo, TP.HCM (7440) | train 2017–2019, validation 2020 | test 2021 |

Mọi phép chia đều theo thời gian, không xáo trộn.

*Nguồn số liệu:* `docs/BUOC-0-KHAO-SAT-DU-LIEU.md`, `docs/BUOC-1-DU-LIEU-VA-EDA.md`, `data/silver/eda_so_lieu.json`.

# Chương 4. Thiết kế hệ thống

## 4.1 Kiến trúc

```
Dữ liệu OpenAQ (Parquet)
      │
Producer phát lại (tăng tốc; gây trễ, đảo thứ tự, trùng, bản tin hỏng)
      │
Kafka  pm25.raw (key = sensor_id)  ──►  pm25.deadletter (bản tin sai schema)
      │
Job 1  làm sạch, lưới giờ, lớp 1 (luật), lớp 2 (z-score)      → Parquet scored/
      │
Job 2  lớp 3: đối chiếu trạm lân cận theo từng giờ             → Parquet final/
      │
Job 3  đặc trưng + LightGBM, dự báo +1h, +6h, +24h             → Parquet forecast/
```

Tách ba job vì mỗi job chỉ có một tầng trạng thái, dễ lý giải watermark và đo độ trễ từng chặng. Khác thiết kế ban đầu: các job nối nhau qua thư mục Parquet chứ không qua topic Kafka, vì sink file của Spark ghi đúng một lần còn sink Kafka chỉ bảo đảm ít nhất một lần.

## 4.2 Producer phát lại

`streaming/producer/replay.py` đọc dữ liệu đã chuẩn hoá, phát theo đồng hồ mô phỏng (tham số: số giờ dữ liệu mỗi giây). Nhiễu là tham số: xác suất đảo thứ tự (trễ 1–3 giờ), xác suất đến trễ (tới 48 giờ), xác suất gửi trùng, số bản tin sai định dạng. Producer ghi một manifest làm đáp án để đối chiếu. Thí nghiệm hiệu năng dùng bộ phát riêng (`phat_tai.py`) gửi theo tốc độ thông điệp định trước.

## 4.3 Topic, khoá, partition

Topic `pm25.raw` có khoá là `sensor_id`; số partition là biến thí nghiệm (mặc định 4). Topic `pm25.deadletter` nhận bản tin không parse được hoặc thiếu trường.

## 4.4 Job Spark

- **Làm sạch:** không xoá dòng; gắn `status` và lý do (giá trị âm hoặc cờ −999, cờ 985, vượt 1.000 µg/m³).
- **Watermark và khử trùng:** `withWatermark("event_time", T)` rồi `dropDuplicates(sensor_id, event_time)`.
- **Job 1** giữ trạng thái theo cảm biến (`applyInPandasWithState`): dựng lưới giờ, áp luật, tính z-score. Một giờ chỉ được chốt khi watermark đã qua.
- **Job 2** gom mọi cảm biến của cùng một giờ rồi tính median z của trạm lân cận.
- **Job 3** dùng `foreachBatch`: với mỗi micro-batch, đọc lại 200 giờ lịch sử từ kho, gọi đúng hàm tạo đặc trưng đã dùng lúc huấn luyện, chạy mô hình, ghi một file đặt tên theo `batch_id` (ghi file tạm rồi đổi tên) để batch chạy lại sau sự cố ghi đè chứ không sinh trùng.

## 4.5 Bảo đảm không mất, không trùng

| Chỗ ghi | Cơ chế | Bảo đảm |
|---|---|---|
| Sink file của job làm sạch, job 1, job 2 | nhật ký `_spark_metadata` | đúng một lần, nếu đọc theo nhật ký |
| Job 3 | file theo `batch_id`, ghi tạm rồi đổi tên | đúng một lần |
| Dead letter | sink Kafka | ít nhất một lần |

## 4.6 Triển khai

Kafka 3.9.0 (KRaft, 1 broker, giới hạn 2 CPU / 2 GB) và Spark 3.5.3 (`local[N]`) chạy bằng Docker Compose. Số partition và số lõi Spark đặt bằng biến môi trường.

# Chương 5. Phát hiện bất thường

## 5.1 Lớp 1: luật

| Cờ | Luật | Nguồn tham số |
|---|---|---|
| `ngoai_khoang` | giờ chỉ có bản ghi âm, cờ 985 hoặc trên 1.000 µg/m³ | EDA |
| `mat_tin_hieu` | trống từ 3 giờ liên tiếp | EDA |
| `dung_yen` | cùng một giá trị 6 giờ (số nguyên) hoặc 4 giờ (số thập phân) | EDA |
| `nhay_vot` | chênh với giờ trước từ 80 µg/m³ | dò trên validation |

## 5.2 Lớp 2: robust z-score

Tính trên log(1 + PM2.5) theo công thức `0,6745 × (x − median) / max(MAD, sàn)`:

- `z_cao`: so với cùng giờ trong ngày của 14 ngày trước, ngưỡng |z| ≥ 10.
- `bien_thien_cao`: z-score của biến thiên giờ-sang-giờ trên cửa sổ 72 giờ, ngưỡng 10.

Hai điểm khác dự kiến ban đầu. Thứ nhất, ngưỡng z chọn được là 10 chứ không phải 2,5–3,5: ở ngưỡng 3,5 precision chỉ 0,67–0,70 vì PM2.5 tự nhiên dao động mạnh; ở ngưỡng 10, `z_cao` gần như không còn đóng góp. Thứ hai, z-score của biến thiên theo giờ được thêm vào vì nó nâng recall của lỗi nhiễu lớn từ 22,5% lên 47,5% trên validation.

## 5.3 Lớp 3: đối chiếu trạm lân cận

Với mỗi cảm biến và mỗi giờ, lấy median z của các cảm biến khác trong 25 km (bỏ trạm hỏng Minh Khai).

| Trạm lân cận | Nhãn | Hệ quả |
|---|---|---|
| dưới 3 trạm có giá trị | `khong_xac_dinh` | giữ nguyên cờ |
| median có độ lớn từ 2 và cùng dấu với z của cảm biến | `dien_rong` | bỏ các cờ theo giá trị (`nhay_vot`, `z_cao`, `bien_thien_cao`) |
| còn lại | `cuc_bo` | giữ nguyên cờ |

Cờ `mat_tin_hieu`, `dung_yen`, `ngoai_khoang` không bao giờ bị lớp 3 bỏ.

Giới hạn về mặt khái niệm: lớp này tách "diện rộng" với "cục bộ", không tách được lỗi cảm biến với nguồn thải cục bộ có thật (pháo hoa, đốt rác). Cả hai đều là "một trạm lệch khỏi lân cận".

## 5.4 Chèn lỗi tổng hợp để đánh giá

Vì không có nhãn lỗi thật, mỗi tập được chèn 200 lỗi cảm biến (40 mỗi loại) và 10 sự kiện diện rộng giả lập, seed 42:

| Loại | Cách chèn |
|---|---|
| Nhảy vọt | 1–2 giờ, cộng 60–300 µg/m³ |
| Đứng yên | 6–24 giờ, giữ giá trị giờ đầu |
| Mất tín hiệu | 3–24 giờ, xoá bản ghi |
| Trôi dần | 24–72 giờ, lệch tăng tuyến tính tới ±30–120 µg/m³ |
| Nhiễu lớn | 6–24 giờ, nhân với exp(N(0, σ)), σ 0,5–1,0 |
| Diện rộng (mẫu âm) | 8–36 giờ, nhân mọi cảm biến với 1,8–3,0 |

Cách làm này có tiền lệ ở [C06]. Tham số của bộ phát hiện dò trên tập validation rồi khoá vào `streaming/tham_so_bat_thuong.json` trước khi chạy tập test.

# Chương 6. Dự báo

## 6.1 Bài toán và chiến lược

Tại giờ t, dự báo PM2.5 của từng cảm biến ở t+1, t+6, t+24. Dùng chiến lược trực tiếp: ba mô hình riêng cho ba mốc, tránh sai số cộng dồn của dự báo đệ quy.

## 6.2 Đặc trưng

38 cột, 7 nhóm, chỉ dùng thông tin có tại giờ t: giá trị hiện tại; lag 1, 2, 3, 6, 12, 24, 48, 168 giờ; trung bình, độ lệch chuẩn, min, max trượt 3, 6, 24 giờ; giờ, thứ, tháng dạng sin-cos; số giờ thiếu và số giờ bị gắn cờ trong 24 giờ gần nhất; median của các cảm biến khác cùng thành phố; mã cảm biến và mã thành phố. Hàm tạo đặc trưng (`streaming/dac_trung.py`) dùng chung cho huấn luyện và cho job 3.

## 6.3 Huấn luyện

Dò 6 tổ hợp tham số (số lá 15/31/63 × số mẫu tối thiểu mỗi lá 50/200) với dừng sớm trên validation, học lại trên train + validation rồi chấm một lần trên test. Baseline: persistence, persistence theo mùa, và trung bình 24 giờ gần nhất.

Kiểm tra chống rò rỉ: cắt hết dữ liệu sau t rồi tính lại đặc trưng cho 60 dòng ngẫu nhiên, 0 ô lệch trên 2.280; xáo nhãn rồi học lại cho skill âm (−127% / −18% / −14%).

## 6.4 Phục vụ trong luồng

Job 3 phục vụ song song hai mô hình: `dai_su_quan` (học trên hai trạm ngoại giao 2017–2023) và `mang_tram` (học trên 22 cảm biến Hà Nội 02–12/2024). Đầu vào là kho `final` của job 2, tức dữ liệu đã qua bước bất thường; đây là chỗ hai nửa đề tài nối với nhau.

# Chương 7. Thực nghiệm và kết quả

## 7.1 Môi trường

Apple M4 10 lõi; Docker Desktop cấp 10 CPU và 7,6–8,2 GB. Kafka giới hạn 2 CPU. Bộ phát tải chạy cùng máy.

## 7.2 Tính đúng khi dữ liệu trễ, đảo thứ tự, trùng (RQ1)

Luồng thử: Hà Nội 10/2024, 13.176 bản ghi gốc, đảo thứ tự 5%, đến trễ 1% (tới 48 giờ), trùng 2%, 25 bản tin hỏng.

| Chỉ số | Chạy trực tiếp, T = 6 giờ |
|---|---:|
| Đầu ra | 13.075 dòng |
| Khoá lặp ở đầu ra | 0 |
| Bản sao bị khử | 288 trên 291 (3 bản còn lại bị loại vì quá trễ) |
| Bản ghi gốc mất | 101 (0,77%), tất cả trễ từ 11 giờ |
| Dòng bị loại: mô phỏng độc lập / Spark tự báo | 104 / 104 |
| Bản tin hỏng vào dead letter | 25 trên 25 |

Một bản mô phỏng bằng pandas cho đúng tập dòng mà Spark ghi, khớp từng offset. Hai điều rút ra về cách Spark 3.5 xử lý bản ghi trễ:

- Bản ghi bị loại theo watermark của batch **trước**, nên dung sai thực tế là T cộng tối đa khoảng hai batch.
- Khi đọc dồn dữ liệu tồn sẵn trong Kafka, các partition tiến với tốc độ khác nhau (lệch trung vị 25 giờ) trong khi watermark là một giá trị chung, nên T = 6 giờ loại oan 20,2% bản ghi. Với bộ dữ liệu này cần T từ 72 giờ để không mất.

Bản streaming của bộ phát hiện bất thường cho đúng kết quả của bản batch trên 141.262 giờ-cảm biến (0 dòng lệch ở mọi cột). Dự báo trong luồng trùng tuyệt đối với dự báo ngoại tuyến trên cùng kho: 116.031 dự báo mỗi mô hình, lệch lớn nhất 0,0.

*Nguồn:* `docs/BUOC-3-LAM-SACH-WATERMARK.md`, `data/stream_out/run4/kiem_tra_b3.json`, `data/stream_out/b6/so_sanh.json`.

## 7.3 Khôi phục từ checkpoint (RQ1)

Mỗi job chạy một lần chuẩn, rồi chạy lại và bị `docker kill` (SIGKILL) ở một thời điểm chọn trước, sau đó khởi động lại cùng checkpoint. Đầu ra được so với lần chuẩn theo khoá, mọi cột phải bằng nhau tuyệt đối.

| Job | Sink | Dòng ra | Kịch bản | Lần giết | Trùng lần chuẩn |
|---|---|---:|---:|---:|---|
| Làm sạch | file | 11.022 | 6 | 8 | 6 / 6 |
| Job 1 chấm điểm | file | 12.389 | 5 | 6 | 5 / 5 |
| Job 2 lân cận | file | 9.197 | 3 | 3 | 3 / 3 |
| Job 3 dự báo | file theo `batch_id` | 232.062 | 5 | 7 | 5 / 5 |

Trạng thái thật lúc container chết: 11 lần batch đã chốt offsets nhưng chưa có file mới, 5 lần đang ghi sink, 6 lần giữa hai batch, 2 lần sink xong nhưng checkpoint chưa commit.

Hai chỗ **không** đạt đúng-một-lần:

- Nhánh dead letter (sink Kafka) có ghi lặp, tuỳ thời điểm bị giết: lần chạy chính lặp 10 bản tin trong 1 trên 6 kịch bản; một lần chạy lại độc lập lặp ở 2 trên 6 kịch bản (7 và 10 bản tin). Chưa sửa; hướng sửa là tầng đọc tự khử trùng theo partition và offset gốc.
- Spark không dọn file của batch dở, chỉ không ghi chúng vào `_spark_metadata`. Đọc bằng Spark thì đúng; quét thẳng thư mục bằng pandas sẽ dính 34–41 khoá lặp (job làm sạch) hoặc gặp file 0 byte (job 1, job 2).

*Trả lời RQ1:* có, với sink file và với điều kiện đọc theo nhật ký của sink; nhánh ghi ra Kafka chỉ đạt ít-nhất-một-lần.

## 7.4 Throughput và độ trễ theo partition × lõi (RQ2)

Hệ được đo là job làm sạch. Lưới {1, 2, 4, 8} partition × {1, 2, 4} lõi, mỗi ô 3 lần, tổng 36 lần chạy; mỗi lần gồm 6 bậc tải 10 giây từ 20 đến 200 nghìn thông điệp/giây rồi xả 2 triệu thông điệp. Cả 36 lần: 297 triệu thông điệp vào, 297 triệu dòng ra, không dòng nào bị loại, không khoá lặp.

**Năng lực xử lý** (nghìn thông điệp/giây, trung bình 3 lần, trong ngoặc là min–max):

| Partition | 1 lõi | 2 lõi | 4 lõi |
|---|---|---|---|
| 1 | 102 (96–107) | 119 (118–120) | 143 (140–147) |
| 2 | 98 (88–104) | 165 (162–168) | 227 (224–231) |
| 4 | 99 (95–101) | 165 (162–168) | 267 (258–279) |
| 8 | 98 (95–100) | 156 (145–165) | 262 (253–268) |

**Throughput bền vững** (bậc tải cao nhất còn theo kịp, từng lần chạy):

| Partition | 1 lõi | 2 lõi | 4 lõi |
|---|---|---|---|
| 1 | 40 / 40 / 80 | 80 / 80 / 80 | 120 / 120 / 120 |
| 2 | 40 / 80 / 40 | 160 / 160 / 160 | ≥ 200 cả 3 lần |
| 4 | 80 / 80 / 40 | 120 / 160 / 160 | ≥ 200 cả 3 lần |
| 8 | 40 / 40 / 80 | 120 / 120 / 120 | ≥ 200 cả 3 lần |

**Độ trễ đầu-cuối** (giây, p50 / p95 / p99, trung vị 3 lần):

| Cấu hình | Tải 20 nghìn/s | Tải 80 nghìn/s | Tải 200 nghìn/s |
|---|---|---|---|
| 1 partition, 1 lõi | 1,22 / 1,70 / 1,79 | 2,32 / 3,78 / 4,18 | 16,3 / 20,8 / 21,2 (quá tải) |
| 4 partition, 2 lõi | 0,92 / 1,38 / 1,45 | 1,16 / 1,62 / 1,72 | 3,27 / 4,79 / 5,10 (quá tải) |
| 4 partition, 4 lõi | 0,80 / 1,25 / 1,30 | 0,94 / 1,39 / 1,46 | 1,27 / 1,74 / 2,01 |

![Năng lực xử lý và throughput bền vững](hinh/buoc7/throughput.png)

![Độ trễ theo tải](hinh/buoc7/do_tre.png)

Nhận xét:

- Số lõi là yếu tố chính: ở 4 partition, 4 lõi được 2,7 lần so với 1 lõi (không tuyến tính).
- Thêm partition khi chỉ có 1 lõi không có tác dụng. Với 1 partition, thêm lõi vẫn tăng nhưng ít (1,4 lần ở 4 lõi), vì chỉ khâu đọc Kafka bị dồn vào một luồng.
- 8 partition không hơn 4 partition ở cả ba mức lõi.
- Khi còn theo kịp, độ trễ trung vị 0,8–1,3 giây, phần lớn do trigger 1 giây.

**Ba job chạy đồng thời.** Độ trễ từ lúc thông điệp vào Kafka tới lúc có dự báo (phát 60 giờ dữ liệu mỗi giây, 3 lần mỗi cấu hình):

| Chặng | Job 3 đọc 4 file/batch: p50 / p99 | Job 3 đọc 64 file/batch: p50 / p99 |
|---|---|---|
| Kafka → job 1 ghi xong | 3,5 / 4,6 s | 3,5 / 4,6 s |
| Job 1 → job 2 ghi xong | 4,8 / 6,0 s | 4,8 / 5,9 s |
| Job 2 → job 3 có dự báo | 101 / 171 s | 1,3 / 2,4 s |
| Đầu-cuối | 110 / 180 s | 9,6 / 10,8 s |

Với mặc định 4 file mỗi batch, job 3 không theo kịp luồng. Con số 9,6 giây cũng không có nghĩa dự báo ra kịp thời: xem mục 7.8.

*Nguồn:* `docs/BUOC-7-THUC-NGHIEM-HE-THONG.md`, `data/buoc7/tong_hop.json`.

## 7.5 Phát hiện bất thường (RQ3, RQ4)

Tập test (10/2024–02/2025): 48.217 giờ-cảm biến được chấm, 3.523 giờ dương, 200 sự kiện lỗi. Một sự kiện tính là bắt được khi có ít nhất một giờ bị gắn cờ từ lúc bắt đầu tới 3 giờ sau khi kết thúc.

| Mức | Lớp | Precision | Recall | F1 |
|---|---|---:|---:|---:|
| Sự kiện | chỉ luật | 0,607 | 0,850 | 0,708 |
| Sự kiện | luật + z-score | 0,624 | 0,880 | 0,730 |
| Sự kiện | đủ ba lớp | 0,692 | 0,875 | 0,773 |
| Điểm | chỉ luật | 0,838 | 0,324 | 0,467 |
| Điểm | luật + z-score | 0,841 | 0,340 | 0,484 |
| Điểm | đủ ba lớp | 0,873 | 0,339 | 0,488 |

Trên validation, đủ ba lớp đạt F1 sự kiện 0,881; kết quả test thấp hơn chủ yếu vì mùa đông giá trị nền cao hơn nên cùng một hệ số nhân tạo ra bước nhảy tuyệt đối vượt ngưỡng 80.

| Loại lỗi (test, đủ ba lớp) | Recall sự kiện | Recall điểm |
|---|---:|---:|
| Đứng yên | 1,000 | 0,785 |
| Mất tín hiệu | 1,000 | 0,843 |
| Nhảy vọt | 0,950 | 0,581 |
| Nhiễu lớn | 0,725 | 0,175 |
| Trôi dần | 0,700 | 0,091 |

![Recall theo loại lỗi](hinh/buoc4/recall_theo_loai.png)

*Trả lời RQ3:* lỗi có hình dạng rõ bắt được 95–100% sự kiện; trôi dần và nhiễu lớn bắt được khoảng 70% sự kiện nhưng chỉ 9–17% số giờ. Phần lớn kết quả đến từ luật: riêng luật đã đạt F1 sự kiện 0,71, z-score thêm 0,02.

**Lớp 3 và sự kiện diện rộng (RQ4).**

| | Validation | Test |
|---|---:|---:|
| Giờ-cảm biến báo nhầm trong sự kiện diện rộng, không lớp 3 | 12 / 2.010 | 91 / 3.646 |
| Như trên, có lớp 3 | 4 | 43 |
| Số sự kiện diện rộng còn ít nhất một giờ báo nhầm, không / có lớp 3 | 5 / 3 trên 10 | 8 / 8 trên 10 |

*Trả lời RQ4:* lớp 3 giảm số giờ báo nhầm trong sự kiện diện rộng khoảng một nửa (91 xuống 43) và nâng precision mức sự kiện từ 0,62 lên 0,69. Nhưng 8 trên 10 sự kiện diện rộng vẫn còn ít nhất một giờ báo nhầm.

Trên dữ liệu thật chưa gán nhãn: cả 21 bước nhảy lớn có sẵn đều bị gắn cờ, lớp 3 xếp 18 là cục bộ. Trạm hỏng Minh Khai bị gắn cờ 25,9% số giờ.

*Nguồn:* `docs/BUOC-4-PHAT-HIEN-BAT-THUONG.md`, `data/stream_out/b4/danh_gia.json`.

## 7.6 Dự báo (RQ5)

| Thành phố (test) | Mốc | n | RMSE persistence | RMSE LightGBM | Skill (khoảng 95%) |
|---|---|---:|---:|---:|---|
| Hà Nội (2024) | +1h | 7.128 | 12,75 | 11,92 | 6,5% (3,5–8,6) |
| Hà Nội (2024) | +6h | 7.064 | 25,54 | 20,06 | 21,4% (17,4–25,5) |
| Hà Nội (2024) | +24h | 6.987 | 26,45 | 22,74 | 14,0% (11,4–16,4) |
| TP.HCM (2021) | +1h | 7.603 | 8,84 | 8,11 | 8,3% (6,6–10,2) |
| TP.HCM (2021) | +6h | 7.461 | 15,09 | 11,51 | 23,7% (20,5–26,8) |
| TP.HCM (2021) | +24h | 7.136 | 15,38 | 12,59 | 18,1% (15,2–20,7) |

Skill = 1 − RMSE mô hình / RMSE persistence; khoảng 95% bằng bootstrap theo khối 7 ngày.

![RMSE theo mốc](hinh/buoc5/rmse_theo_moc.png)

Persistence không phải baseline mạnh nhất ở mốc xa: trung bình 24 giờ gần nhất cho RMSE thấp hơn ở +6h và +24h. So với baseline này LightGBM còn hơn 8–12%.

**Làm sạch có giúp không** (RMSE test gộp hai thành phố):

| Dữ liệu để học | +1h | +6h | +24h |
|---|---:|---:|---:|
| Persistence (tham chiếu) | 10,70 | 20,61 | 21,29 |
| Thô, không lọc gì | 15,90 | 29,54 | 34,34 |
| Sạch theo luật làm sạch | 10,08 | 16,21 | 18,22 |
| Sạch + cờ bất thường làm đặc trưng (bản chính) | 10,08 | 16,19 | 18,22 |

*Trả lời RQ5:* LightGBM hơn persistence 6,5–8% ở +1h, 21–24% ở +6h, 14–18% ở +24h. Làm sạch là bắt buộc: học trên dữ liệu thô cho RMSE cao hơn persistence 43–61%, do mã lỗi −999 lọt vào mục tiêu và các lag. Gần hết lợi ích đến từ luật làm sạch đơn giản; cờ của bộ phát hiện bất thường chỉ thêm dưới 1%, vì hai trạm này chỉ có vài trăm giờ bị cờ trên khoảng 95.000 giờ.

Trong luồng, giai đoạn 01–04/2025 (cả hai mô hình đều chưa thấy), trên mọi cảm biến Hà Nội: `mang_tram` đạt skill 11,0% / 20,8% / 13,2%, `dai_su_quan` 6,5% / 18,1% / 11,0%.

*Nguồn:* `docs/BUOC-5-DU-BAO-NGOAI-TUYEN.md`, `docs/BUOC-6-DU-BAO-TRONG-LUONG.md`, `data/forecast/ket_qua.json`.

## 7.7 Demo: đợt ô nhiễm thật và lỗi cảm biến chèn vào

Script `scripts/buoc8/demo.py` phát lại Hà Nội 10/12/2024–07/02/2025 (18.121 thông điệp, 16 cảm biến, có nhiễu đường truyền) qua cả ba job chạy đồng thời, và in cảnh báo ra màn hình khi job 2 chốt. Dữ liệu chứa đợt ô nhiễm thật 17–20/01/2025 (trung vị thành phố lên tới 148 µg/m³) và ba lỗi chèn vào ở thời điểm chọn trước khi chạy.

| Ca | Nội dung | Hệ thống nói gì | Đúng mong đợi? |
|---|---|---|---|
| A | Đợt ô nhiễm thật 17–20/01, dữ liệu không sửa. Trong đó trạm Vân Hà có bước nhảy thật 249 → 162 µg/m³ lúc 00:00 ngày 20/01 | Luật nhảy vọt gắn cờ đúng 1 giờ này; median z lân cận 2,60 (6 trạm) nên lớp 3 xếp diện rộng, **không báo** | Có |
| B | Gai +250 µg/m³ trong 1 giờ, trạm Đại sứ quán, 13:00 ngày 13/01 | Gắn cờ nhảy vọt; z lân cận −0,60 (8 trạm): **báo cục bộ** | Có |
| C | Gai +250 µg/m³ trong 1 giờ, trạm Đào Duy Từ, 23:00 ngày 19/01, giữa đỉnh đợt ô nhiễm | Gắn cờ nhảy vọt; z lân cận 1,72 (9 trạm), dưới ngưỡng 2: **báo cục bộ** | Có |
| D | Đứng yên 12 giờ, trạm An Khánh, từ 07:00 ngày 22/01 | Cờ đứng yên từ giờ thứ 4, **báo 9 trên 12 giờ** | Có |

(Giờ trong bảng là giờ Việt Nam.)

![Demo](hinh/buoc8/demo.png)

Những điều cần đọc kèm:

- Trong 4 ngày của đợt ô nhiễm (1.181 giờ-cảm biến), hệ thống không báo lỗi cảm biến nào vì giá trị tăng, trừ ca C là lỗi chèn. Hai cảnh báo khác trong khoảng này là giá trị cờ −999 có thật ở trạm Đại sứ quán.
- Sau mỗi gai (ca B, C), hệ thống báo thêm một giờ lúc giá trị trở về bình thường. Đây là hệ quả đã biết của luật nhảy vọt không kiểm tra "quay lại ngay".
- Ca C qua được vì lúc đó median z lân cận là 1,72, dưới ngưỡng 2. Nếu cả thành phố tăng mạnh hơn (z lân cận từ 2), gai này sẽ bị xếp diện rộng và bỏ sót. Demo không chứng minh lớp 3 luôn tách đúng.
- Trong cả cửa sổ 10–25/01 còn 8 giờ bị báo cục bộ ở dữ liệu thật không sửa (Đại sứ quán 12–13/01, Vân Hà 13, 16, 17/01, Sóc Sơn 14/01; riêng 2 giờ ở Sóc Sơn là "không xác định" vì chỉ có 2 trạm lân cận). Không có nhãn để biết đó là lỗi cảm biến hay nguồn cục bộ.
- Đây là một lần chạy với ba lỗi chọn tay, dùng để minh hoạ; số liệu đánh giá là ở mục 7.5.
- Cảnh báo được in theo thứ tự hệ thống chốt, tức chậm 10 ngày dữ liệu so với lúc đo (watermark 72 giờ + 7 ngày).

*Nguồn:* `data/demo/run/ket_qua.json`, `data/demo/nhan.json`. Chạy lại: `python3 scripts/buoc8/demo.py --speed 20` (khoảng 3 phút).

## 7.8 Thảo luận và hạn chế

**Hệ thống đúng nhưng chưa kịp thời.** Một giờ chỉ được chốt khi watermark đã qua. Với cấu hình đã chạy (job 1 chờ 72 giờ, job 2 chờ 7 ngày), cảnh báo và dự báo ra chậm 10 ngày dữ liệu; dự báo +1h và +6h đã quá hạn khi ra tới nơi. Watermark dài được chọn để không mất bản ghi trễ tới 48 giờ và để chịu được kiểu đọc dồn. Vận hành thật cần watermark ngắn (cỡ 6 giờ, chấp nhận mất nhóm trễ dài) và một nhánh dự báo không chờ lớp 3. Phần này chưa làm.

**Về đánh giá bất thường.** Lỗi là tổng hợp và có thể dễ hơn lỗi thật. Nền "sạch" vẫn chứa bất thường thật chưa gán nhãn. Sự kiện diện rộng giả lập (nhân đều mọi trạm) đơn giản hơn đợt ô nhiễm thật. Chỉ một seed chèn lỗi, chưa có khoảng tin cậy. Ngưỡng nhảy vọt và ngưỡng z đều rơi vào mép lưới dò, nên chưa chắc là điểm tốt nhất. Lớp 3 không chạy được cho TP.HCM, và bộ phát hiện chưa được chạy trên TP.HCM.

**Về dự báo.** Một seed, một lần chia train/validation, lưới tham số nhỏ. Chưa có dữ liệu thời tiết và đặc trưng ngày lễ. Test của Hà Nội cách train hai năm. Mô hình `mang_tram` chỉ có 4 tháng để chấm công bằng.

**Về đo hệ thống.** Một máy, Kafka và bộ phát tải tranh CPU với Spark, nên kết quả nói về xu hướng chứ không phải năng lực cụm. Lưới chỉ đo job làm sạch, không đo job 1 (tính toán có trạng thái bằng Python, chắc chắn chậm hơn). Mỗi bậc tải 10 giây, mỗi cấu hình 3 lần. 4 lõi theo kịp cả bậc cao nhất nên chưa biết trần bền vững. Ở 1 lõi, mức bền vững (40–80 nghìn) thấp hơn năng lực xử lý (khoảng 100 nghìn) mà chưa tìm được nguyên nhân. Tải thử là dữ liệu sạch, đúng thứ tự. Khôi phục chỉ thử giết Spark, không giết Kafka, và chưa lần nào giết trúng lúc job 3 đang ghi file tạm.

# Chương 8. Kết luận và hướng phát triển

Đề tài đã xây được một pipeline streaming đầu-cuối cho PM2.5 trên một máy và trả lời năm câu hỏi nghiên cứu bằng thí nghiệm chạy lại được:

1. Pipeline xử lý đúng dữ liệu trễ, đảo thứ tự, trùng và khôi phục sau 24 lần bị giết mà đầu ra không đổi, với điều kiện sink là file và đọc theo nhật ký của sink.
2. Throughput phụ thuộc chủ yếu vào số lõi; partition chỉ có ích khi có lõi để dùng.
3. Luật đơn giản rút từ EDA bắt được gần hết lỗi có hình dạng rõ; z-score bền vững đóng góp ít hơn dự kiến.
4. Đối chiếu trạm lân cận giảm khoảng một nửa số giờ báo nhầm trong sự kiện diện rộng nhưng không loại hết.
5. LightGBM hơn persistence ở cả ba mốc, rõ nhất ở +6h; làm sạch dữ liệu là điều kiện bắt buộc.

Hướng phát triển, theo thứ tự ưu tiên:

- Rút ngắn độ trễ: watermark ngắn, nhánh dự báo riêng không chờ lớp 3, phát kết quả tạm rồi sửa khi dữ liệu trễ tới.
- Bắt lỗi trôi dần và nhiễu lớn bằng cách so số đo với dự báo của chính mô hình LightGBM, theo hướng của [C09].
- Thêm "độ dài sự kiện" vào quy tắc phân loại để tách gai một giờ khỏi nguồn cục bộ kéo dài.
- Khử trùng cho nhánh dead letter; đo hiệu năng job 1 và chạy trên cụm nhiều máy.
- Thêm dữ liệu thời tiết cho dự báo +24h.

# Tài liệu tham khảo

[A01] Armbrust, M. et al. (2018). Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark. SIGMOD.

[A02] Kreps, J., Narkhede, N., Rao, J. (2011). Kafka: a Distributed Messaging System for Log Processing. NetDB.

[A03] Akidau, T. et al. (2015). The Dataflow Model. PVLDB 8(12).

[A04] Zaharia, M. et al. (2013). Discretized Streams: Fault-Tolerant Streaming Computation at Scale. SOSP.

[A05] Karimov, J. et al. (2018). Benchmarking Distributed Stream Data Processing Systems. ICDE.

[A06] Wang, G. et al. (2021). Consistency and Completeness: Rethinking Distributed Stream Processing in Apache Kafka. SIGMOD.

[B01] Akanbi, A. (2021). ESTemd: A Distributed Processing Framework for Environmental Monitoring based on Apache Kafka Streaming Engine. arXiv:2104.01082.

[B02] Sserunjogi, R. et al. (2025). Design and Evaluation of a Scalable Data Pipeline for AI-Driven Air Quality Monitoring in Low-Resource Settings. arXiv:2508.14451.

[B03] Kumar, S., Chandra, S., Agarwal, S. (2024). Rule based Complex Event Processing for an Air Quality Monitoring System in Smart City. arXiv:2403.14701.

[C01] Blázquez-García, A. et al. (2020). A review on outlier/anomaly detection in time series data. arXiv:2002.04236.

[C02] Braei, M., Wagner, S. (2020). Anomaly Detection in Univariate Time-series: A Survey on the State-of-the-Art. arXiv:2004.00433.

[C03] Teh, H. Y., Kempa-Liehr, A. W., Wang, K. I.-K. (2020). Sensor data quality: a systematic review. Journal of Big Data 7:11.

[C04] Leys, C. et al. (2013). Detecting outliers: Do not use standard deviation around the mean, use absolute deviation around the median. Journal of Experimental Social Psychology.

[C06] Illson & Barkjohn (2026). A tuneable framework for outlier detection in PM2.5 air sensor networks during wildland fire smoke events. EGUsphere (preprint, đang bình duyệt).

[C07] Ramirez-Espinosa et al. (2024). Improving Data Quality of Low-Cost Light-Scattering PM Sensors. IEEE Internet of Things Journal 11(17).

[C08] Wu et al. (2023). Detecting Inaccurate Sensors on a Large-Scale Sensor Network Using Centralized and Localized Graph Neural Networks. IEEE Sensors Journal.

[C09] Lin et al. (2022). Learning to Identify Malfunctioning Sensors in a Large-Scale Sensor Network. IEEE Sensors Journal.

[D01] Ke, G. et al. (2017). LightGBM: A Highly Efficient Gradient Boosting Decision Tree. NeurIPS.

[D02] Wang & Du (2026). Same-Hour Estimation and Multi-Horizon Forecasting of PM2.5 in Beijing. arXiv:2607.07279 (preprint).

[D03] Berlinghieri et al. (2024). Are Hourly PM2.5 Forecasts Sufficiently Accurate to Plan Your Day? arXiv:2409.05866.

[D04] Zhong, J. et al. (2021). Robust prediction of hourly PM2.5 from meteorological data using LightGBM. National Science Review 8:nwaa307.

[D05] Yang et al. (2022). Identifying a suitable model for predicting hourly pollutant concentrations by using low-cost microstation data and machine learning. Scientific Reports 12:19949.

[E01] Nguyen, Dao, Nguyen (2024). Development of Machine Learning and Deep Learning Prediction Models for PM2.5 in Ho Chi Minh City, Vietnam. Atmosphere 15, 1163.

[E02] Nguyen, Trinh, Vu, Bao (2024). Statistical and machine learning approaches for estimating pollution of fine particulate matter (PM2.5) in Vietnam. JEELM 32(4).

[E05] Nguyễn Phúc Hiếu, Đỗ Dương Hoàng Vân, Đào Nguyên Khôi (2024). Xây dựng mô hình mô phỏng chỉ số chất lượng không khí cho TP. Hồ Chí Minh bằng phương pháp học máy. Tạp chí Khí tượng Thủy văn 761, 13–24.

[E08] Ly, B.-T. et al. (2018). Characterizing PM2.5 in Hanoi with new high temporal resolution sensor. Aerosol and Air Quality Research.

Dữ liệu: OpenAQ, kho `openaq-data-archive` (AWS Open Data) và API v3, truy cập ngày 01/12/2026.

# Phụ lục. Cách chạy lại

```bash
docker compose up -d kafka
python3 scripts/buoc1/chuan_hoa.py && python3 scripts/buoc1/eda.py      # chương 3
python3 scripts/buoc4/chen_loi.py && python3 scripts/buoc4/do_tham_so.py # chương 5
python3 scripts/buoc5/chuan_bi.py && python3 scripts/buoc5/du_bao.py     # chương 6
bash scripts/buoc6/chay.sh b6                                            # dự báo trong luồng
python3 scripts/buoc7/luoi.py && python3 scripts/buoc7/khoi_phuc.py      # mục 7.3, 7.4
python3 scripts/buoc8/demo.py --speed 20                                 # mục 7.7
```

Chi tiết từng bước, lỗi đã gặp và cách sửa nằm trong các file `docs/BUOC-0` đến `docs/BUOC-8` ở thư mục Project.
