# Dàn ý project DS200

**Đề tài:** Xây dựng pipeline streaming để phát hiện bất thường và dự báo ngắn hạn PM2.5 tại Hà Nội và TP.HCM (Kafka + Spark Structured Streaming, dữ liệu OpenAQ).

Mã trong ngoặc vuông như [A01], [C04] là tên file trong thư mục `TLTK` (xem `TLTK/00_DANH-MUC.md`).

Mức độ chắc chắn của dẫn chứng: các bài nền tảng (A01–A04, C04, D01) và phần tóm tắt của A05, B02, C03, C06, C07, C09, D02, D04, D05, E01, E08 đã được đọc. Phần còn lại mới đối chiếu tiêu đề; trước khi trích số liệu cụ thể vào báo cáo cần đọc toàn văn.

---

## Phần 1. Kiến trúc tổng thể

```
OpenAQ archive (CSV theo trạm/tháng)
        │  chuẩn bị 1 lần: lọc trạm, chuẩn hoá cột, chèn lỗi tổng hợp (có nhãn)
        ▼
Producer phát lại (tăng tốc, cố ý làm trễ / đảo thứ tự / trùng)
        ▼
Kafka topic  pm25.raw        (key = sensor_id, N partition)
        ▼
Spark job 1: làm sạch + chấm điểm bất thường theo từng cảm biến
        ▼
Kafka topic  pm25.scored
        ▼
Spark job 2: đối chiếu trạm lân cận (theo thành phố, cửa sổ 1 giờ) → phân loại
        ▼                                   ▼
Kho sạch (Parquet, phân vùng theo ngày)    topic/bảng  pm25.alerts
        ▼
Spark job 3: tạo lag features từ kho sạch → LightGBM dự báo +1h, +6h, +24h
        ▼
Bảng pm25.forecasts  +  bảng đo độ trễ / throughput
```

Lý do tách thành 3 job nối nhau qua Kafka thay vì 1 job lớn: mỗi job chỉ có một phép tính có trạng thái (stateful), dễ lý giải watermark, dễ đo độ trễ từng chặng, và tránh các hạn chế của Spark khi xâu chuỗi nhiều phép stateful trong một truy vấn. Cái giá là thêm một lần ghi/đọc Kafka, cần đo và báo cáo.

---

## Phần 2. Dàn ý báo cáo

### Chương 1. Giới thiệu
1.1 Bối cảnh: ô nhiễm PM2.5 ở Hà Nội và TP.HCM
1.2 Vấn đề: dữ liệu cảm biến lỗi, đến trễ, sai thứ tự; xử lý theo lô cảnh báo muộn; khó tách lỗi cảm biến khỏi ô nhiễm thật
1.3 Mục tiêu và câu hỏi nghiên cứu (xem Phần 3)
1.4 Đóng góp, phạm vi, giới hạn

### Chương 2. Cơ sở lý thuyết và công trình liên quan
2.1 Xử lý luồng: event time, processing time, watermark, cửa sổ [A03]; micro-batch và khôi phục lỗi [A04]; Structured Streaming [A01]
2.2 Kafka: log phân vùng, offset, thứ tự trong partition [A02]; ngữ nghĩa exactly-once [A06]
2.3 Lỗi dữ liệu cảm biến và phát hiện bất thường chuỗi thời gian [C01, C02, C03, C05]; thống kê bền vững median/MAD [C04]
2.4 Phát hiện cảm biến hỏng dựa trên trạm lân cận [C06, C07, C08, C09]
2.5 Dự báo PM2.5 ngắn hạn: LightGBM [D01, D04, D05], đa mốc thời gian và baseline persistence [D02, D03]
2.6 Hệ thống streaming cho chất lượng không khí [B01, B02, B03] và nghiên cứu PM2.5 tại Việt Nam [E01–E08]
2.7 Khoảng trống: chưa tìm thấy công trình nào ghép Kafka + Structured Streaming + tách lỗi cảm biến/ô nhiễm thật + dự báo cho hai thành phố này

### Chương 3. Dữ liệu
3.1 Nguồn OpenAQ, cấu trúc bản ghi, giấy phép
3.2 Chọn trạm: Hà Nội (trạm 7441 và mạng quan trắc thành phố), TP.HCM (trạm 7440); hai giai đoạn dữ liệu 2017–2021 và 02/2024–04/2025
3.3 Phân tích khám phá: tỉ lệ thiếu, phân phối, chu kỳ ngày/mùa, tương quan giữa các trạm cùng thành phố
3.4 Chia tập theo thời gian (train / validation / test)

### Chương 4. Thiết kế hệ thống
4.1 Kiến trúc và luồng dữ liệu
4.2 Producer phát lại
4.3 Thiết kế topic, key, partition
4.4 Job Spark: làm sạch, watermark, khử trùng
4.5 Sink và bảo đảm không mất/không trùng
4.6 Triển khai Docker

### Chương 5. Phát hiện bất thường
5.1 Phân loại lỗi và luật tương ứng
5.2 Robust z-score theo cửa sổ trượt
5.3 Đối chiếu trạm lân cận và quy tắc phân loại
5.4 Chèn lỗi tổng hợp để đánh giá

### Chương 6. Dự báo
6.1 Bài toán và chiến lược đa mốc
6.2 Đặc trưng
6.3 Huấn luyện, chọn tham số
6.4 Phục vụ mô hình trong luồng

### Chương 7. Thực nghiệm và kết quả
7.1 Môi trường
7.2 Throughput và độ trễ theo số partition × số lõi
7.3 Khôi phục từ checkpoint
7.4 Bất thường: precision / recall / F1
7.5 Dự báo: MAE, RMSE, so với persistence
7.6 Thảo luận, hạn chế

### Chương 8. Kết luận và hướng phát triển

---

## Phần 3. Câu hỏi nghiên cứu

| Mã | Câu hỏi | Trả lời ở |
|---|---|---|
| RQ1 | Pipeline có xử lý đúng dữ liệu trễ, sai thứ tự, trùng, và khôi phục sau sự cố mà không mất, không trùng bản ghi không? | 7.3 |
| RQ2 | Throughput và độ trễ end-to-end thay đổi thế nào theo số partition Kafka và số lõi Spark trên một máy? | 7.2 |
| RQ3 | Luật + robust z-score phát hiện từng loại lỗi cảm biến tốt đến đâu? | 7.4 |
| RQ4 | Đối chiếu trạm lân cận giảm được bao nhiêu cảnh báo sai khi có đợt ô nhiễm thật? | 7.4 |
| RQ5 | LightGBM với lag features hơn persistence bao nhiêu ở +1h, +6h, +24h? Làm sạch bất thường trước có giúp dự báo không? | 7.5 |

---

## Phần 4. Phương pháp và lý do lựa chọn

### 4.1 Producer phát lại dữ liệu lịch sử

**Cách làm**
- Đọc dữ liệu đã chuẩn bị, sắp theo thời gian đo, phát vào `pm25.raw` với hệ số tăng tốc (ví dụ 1 giờ dữ liệu = 1 giây thực; đây là tham số).
- Mỗi bản ghi mang `event_time` (giờ đo gốc) và Kafka tự gắn timestamp lúc gửi (dùng để đo độ trễ).
- Cố ý gây nhiễu có kiểm soát, đều là tham số: x% bản ghi bị giữ lại rồi gửi trễ k giờ dữ liệu, y% bị đảo thứ tự, z% gửi trùng.
- Key = `sensor_id`.

**Vì sao**
- OpenAQ theo giờ nên không có luồng thật đủ dày; phát lại cho phép lặp lại thí nghiệm y hệt, điều chỉnh tải, và biết trước đáp án (bản ghi nào trễ, trùng, lỗi) để chấm điểm.
- Key theo cảm biến vì Kafka chỉ bảo đảm thứ tự trong một partition [A02]; mọi bản ghi của một cảm biến về cùng partition thì cửa sổ trượt theo cảm biến mới có ý nghĩa.
- Tự gây trễ/đảo/trùng vì đó chính là thứ cần chứng minh hệ thống chịu được (RQ1). Nếu chỉ phát đúng thứ tự thì watermark không được kiểm tra.

### 4.2 Kafka làm lớp thu nhận

**Vì sao không cho Spark đọc thẳng file**
- Log lưu bền, đọc lại được theo offset [A02]. Đây là điều kiện để Spark khôi phục: checkpoint ghi offset đã xử lý, khi khởi động lại đọc tiếp đúng chỗ [A01].
- Tách nguồn phát khỏi bộ xử lý: producer nhanh hơn Spark thì dữ liệu dồn ở Kafka, không mất.
- Partition là đơn vị song song, nên "số partition" trở thành biến thí nghiệm tự nhiên cho RQ2.
- Sát với cách các hệ thống thực tế làm [B01, B02].

### 4.3 Spark Structured Streaming, event time và watermark

**Cách làm**
- Đọc Kafka, parse JSON theo schema cố định, bản ghi sai schema đưa vào topic lỗi riêng.
- `withWatermark("event_time", T)`; T chọn từ phân bố độ trễ mà producer tạo ra (ví dụ phủ 99% bản ghi trễ), không chọn cảm tính.
- Khử trùng theo (`sensor_id`, `event_time`) trong phạm vi watermark.
- Mọi cửa sổ tính theo `event_time`, không theo giờ máy.

**Vì sao event time + watermark**
- Giờ đến không phản ánh giờ đo khi dữ liệu trễ hoặc phát lại tăng tốc; tính theo giờ đến sẽ cho cửa sổ sai [A03].
- Watermark là cách cân bằng giữa đúng và kịp thời: chờ lâu thì đầy đủ hơn nhưng chậm và tốn bộ nhớ trạng thái; chờ ngắn thì bỏ sót bản ghi trễ [A03, A01]. Project nên báo cáo luôn đường đánh đổi này (tỉ lệ bản ghi bị loại vì quá trễ theo T).

**Vì sao Spark Structured Streaming mà không phải Flink hay Kafka Streams**
- Cùng một API DataFrame cho cả batch và streaming [A01]: code tạo đặc trưng lúc huấn luyện (batch) dùng lại được lúc phục vụ (stream), tránh lệch giữa huấn luyện và vận hành.
- Có PySpark, gọi được LightGBM qua pandas UDF.
- Checkpoint + nguồn đọc lại được + sink idempotent cho bảo đảm exactly-once đầu cuối [A01].
- Hạn chế cần nêu thẳng: Spark chạy micro-batch nên độ trễ thường cỡ trăm mili giây đến vài giây, cao hơn engine xử lý từng bản ghi [A04, A05]. Với dữ liệu theo giờ thì mức này chấp nhận được.

**Điểm kỹ thuật phải nghiên cứu kỹ:** sink Kafka của Spark chỉ bảo đảm at-least-once, còn sink file thì exactly-once. Vì vậy để khẳng định "không trùng" cần hoặc ghi ra Parquet/Delta, hoặc dùng `foreachBatch` với `batch_id` và khoá (`sensor_id`, `event_time`) để ghi idempotent, hoặc khử trùng ở job phía sau. Phải kiểm lại trong tài liệu Spark đúng phiên bản dùng.

### 4.4 Làm sạch

**Cách làm**
- Loại giá trị vô lý: âm, giá trị cờ kiểu -999, vượt ngưỡng vật lý (ngưỡng trên chọn từ EDA, không đặt quá thấp vì đợt ô nhiễm nặng ở Hà Nội vượt 100 µg/m³ là có thật [E08]).
- Chuẩn hoá đơn vị, múi giờ (lưu UTC, hiển thị giờ Việt Nam).
- Đưa mỗi cảm biến về lưới giờ đầy đủ, giờ thiếu đánh dấu thiếu chứ không tự điền.
- Tham số rút từ EDA bước 1: ngưỡng trên vật lý 1.000 µg/m³; giá trị cờ -999 và 985; luật đứng yên k = 6 giờ cho trạm ghi số nguyên, k = 4 cho trạm ghi số thập phân; nhảy vọt quanh 130 µg/m³ mỗi giờ; mất tín hiệu báo từ 3 giờ liên tiếp; trạm ghi nhiều bản ghi mỗi giờ thì gộp về giờ.

**Vì sao**
- Lag feature và cửa sổ trượt giả định các điểm cách đều; nếu không đưa về lưới giờ thì "lag 24" có thể là 30 giờ trước. [D02] cũng làm bước này trước khi tạo lag.
- Không tự điền giá trị thiếu ở bước làm sạch vì "mất tín hiệu" chính là một loại bất thường cần phát hiện.

### 4.5 Phát hiện bất thường

**Lớp 1: luật cho lỗi có hình dạng rõ**

| Loại lỗi | Luật | Ghi chú |
|---|---|---|
| Ngoài khoảng | giá trị < 0 hoặc > ngưỡng vật lý | xử lý ngay ở bước làm sạch |
| Đứng yên | cùng một giá trị (hoặc phương sai ≈ 0) trong ≥ k giờ liên tiếp | k chọn từ EDA: PM2.5 thật hiếm khi y hệt nhiều giờ |
| Mất tín hiệu | không có bản ghi > g giờ so với watermark | cần phép stateful có timeout theo event time |
| Nhảy vọt | chênh lệch với giờ trước vượt ngưỡng rồi quay lại ngay | kết hợp với lớp 2 |

**Lớp 2: robust z-score theo cửa sổ trượt của từng cảm biến**

`z = 0.6745 × (x − median) / MAD`, tính trên cửa sổ W giờ gần nhất, gắn cờ khi |z| vượt ngưỡng.
- Tính trên log(1 + PM2.5) vì phân phối PM2.5 lệch phải.
- W và ngưỡng là tham số cần dò: W thử 24, 72, 168 giờ; ngưỡng thử 2.5, 3, 3.5 ([C04] khuyến nghị quanh 2.5–3; cần đọc lại bài để trích đúng).
- Biến thể nên thử: so với median của cùng giờ trong ngày, để không báo nhầm đỉnh giờ cao điểm lặp lại hằng ngày.

**Vì sao median/MAD mà không phải mean/độ lệch chuẩn:** chính điểm bất thường kéo lệch mean và làm phình độ lệch chuẩn, khiến nó tự che mình; median và MAD gần như không bị ảnh hưởng cho tới khi gần một nửa dữ liệu bị nhiễm [C04].

**Vì sao luật + thống kê mà không phải mô hình học sâu hay PCA/ANN** (là nhóm phổ biến nhất theo tổng quan [C03]):
- Không có nhãn lỗi thật để huấn luyện.
- Tính được tăng dần trên luồng với trạng thái nhỏ, giải thích được vì sao một điểm bị gắn cờ.
- Mỗi loại lỗi có hình dạng khác nhau: z-score không bắt được "đứng yên" (giá trị đứng yên có thể rất bình thường), nên cần luật riêng.
- Có thể nêu ở hướng phát triển: cách hai giai đoạn "dự báo rồi so lệch" của [C09], tận dụng chính mô hình LightGBM.

**Lớp 3: đối chiếu trạm lân cận để phân loại**

Cho mỗi (thành phố, giờ): lấy median z-score của các trạm khác trong bán kính R.

| Cảm biến đang xét | Các trạm lân cận | Kết luận |
|---|---|---|
| bất thường | cũng tăng cùng chiều | sự kiện diện rộng → cảnh báo ô nhiễm |
| bất thường | bình thường | bất thường cục bộ (lỗi cảm biến hoặc nguồn thải cục bộ) → gắn cờ, không cảnh báo ô nhiễm toàn thành phố |
| bất thường | không đủ trạm (< 3) | không xác định → ghi rõ, không ép phân loại |

**Vì sao**
- Lỗi phần cứng là chuyện riêng của một thiết bị, còn ô nhiễm ở quy mô thành phố thì nhiều trạm cùng thấy. [C06] xây cả phương pháp trên ý này và chỉ ra đây là phần khó: khi có sự kiện thật, PM2.5 biến động mạnh nên phát hiện đơn lẻ dễ báo nhầm. [C07] dùng sự dư thừa cảm biến để tăng độ tin cậy; [C08] dùng quan hệ không gian qua mạng đồ thị.
- Hà Nội có các đợt PM2.5 tăng rất nhanh về đêm sau gió mùa [E08], hình dạng giống hệt "nhảy vọt". Nếu chỉ nhìn một trạm thì sẽ báo nhầm đúng những lúc quan trọng nhất.
- R là tham số: [C06] thấy khoảng cách tối ưu thay đổi theo loại lỗi (cỡ 5–20 km); cần thử trên dữ liệu của mình.

**Kết quả bước 0 (xem `BUOC-0-KHAO-SAT-DU-LIEU.md`):** lớp 3 chạy được cho Hà Nội giai đoạn 02/2024–04/2025 (37 trạm PM2.5 trong 25 km; 7.924 giờ trạm 7441 hợp lệ cùng lúc với ít nhất 2 trạm khác trong 10 km). TP.HCM không giờ nào đủ 3 trạm nên lớp 3 luôn trả "không xác định"; nêu rõ trong phần giới hạn. Chênh lệch tuyệt đối giữa các trạm lớn (trung vị 11–25 µg/m³) nên so sánh bằng z-score của từng trạm, không so giá trị thô.

**Kết quả bước 1 (xem `BUOC-1-DU-LIEU-VA-EDA.md`):**
- R mặc định 25 km, tối thiểu 3 trạm lân cận có giá trị (93% số giờ đạt); thử thêm R = 10 và 15 km. Tương quan giữa trạm giảm rất chậm theo khoảng cách (0,79 dưới 5 km, 0,72 ở 20–30 km).
- Loại trạm Minh Khai (2161306) khỏi nhóm lân cận vì hỏng thật.
- Giới hạn phải nêu: lớp này tách "diện rộng" với "cục bộ", không tách được lỗi cảm biến với nguồn thải cục bộ (pháo hoa, đốt rơm rạ). Cả 21 bước nhảy lớn có sẵn trong dữ liệu đều là cục bộ, một số trùng giao thừa. Có thể dùng độ dài sự kiện (gai 1 giờ so với kéo dài nhiều giờ) làm dấu hiệu phụ.

**Cách cài trong Spark:** job 1 tính điểm theo từng cảm biến và ghi ra `pm25.scored`; job 2 gom theo (thành phố, cửa sổ 1 giờ theo event time) để lấy median lân cận rồi nối lại với từng cảm biến. Tách hai job để mỗi job chỉ có một tầng trạng thái.

### 4.6 Đánh giá bất thường bằng lỗi tổng hợp

**Cách làm**
- Nền: Hà Nội 02/2024–04/2025, gồm trạm 7441 và các trạm mạng quan trắc Hà Nội trong 25 km (đã chốt sau bước 0), để cả ba lớp được đánh giá trên cùng một tập. Bỏ các tháng 7441 gần như trống (08/2024, 12/2024, 04/2025).
- Chọn tham số trên 02–09/2024, báo cáo kết quả chính trên cửa sổ dày 10/2024–02/2025. 21 bước nhảy lớn có sẵn (liệt kê ở báo cáo bước 1) là bất thường chưa gán nhãn: loại khỏi mẫu âm hoặc báo cáo precision theo cả hai cách.
- Chèn có nhãn: nhảy vọt (cộng/nhân đột ngột 1–2 giờ), đứng yên (giữ nguyên k giờ), mất tín hiệu (xoá g giờ), trôi dần (cộng độ lệch tăng dần), nhiễu lớn. Cường độ và độ dài lấy ngẫu nhiên theo seed cố định.
- Chèn thêm "sự kiện thật giả lập": nâng đồng thời tất cả trạm trong một thành phố. Đây là mẫu âm cho RQ4; đếm số lần hệ thống báo nhầm là lỗi cảm biến, có và không có lớp 3.
- Báo cáo precision, recall, F1 theo từng loại lỗi, theo từng lớp (chỉ luật / luật + z-score / đủ 3 lớp), ở cả mức điểm và mức sự kiện.

**Vì sao**
- Không có nhãn lỗi thật. [C06] cũng đánh giá bằng cách gây nhiễu ngẫu nhiên dữ liệu thật để mô phỏng 5 loại lỗi thường gặp, nên cách làm này có tiền lệ.
- [C03] nhận xét các phương pháp khó so sánh với nhau vì quy trình đánh giá không thống nhất và dữ liệu không công khai; dùng dữ liệu công khai + seed cố định + mã chèn lỗi công bố là điểm cộng.
- Hạn chế phải nêu: nền "sạch" vẫn có thể chứa lỗi thật chưa biết, làm precision bị đánh giá thấp; và lỗi tổng hợp có thể dễ hơn lỗi thật.

### 4.7 Dự báo PM2.5

**Bài toán:** tại giờ t, dự báo PM2.5 của từng cảm biến ở t+1, t+6, t+24.

**Chia tập (từ EDA bước 1):** TP.HCM train 2017–2019, validation 2020, test 2021. Hà Nội train 2017–2021, validation 2023, test 2024 (năm 2021 của Hà Nội chỉ phủ 56,7%, và test 2024 trùng giai đoạn có trạm lân cận).

**Chiến lược trực tiếp:** huấn luyện 3 mô hình riêng, mỗi mốc một mô hình.
- Vì sao không dự báo đệ quy (dự báo +1 rồi lấy làm đầu vào cho +2…): sai số cộng dồn qua 24 bước, và lúc phục vụ phải lặp 24 lần. Mô hình trực tiếp chỉ cần một lần suy luận cho mỗi mốc.

**Đặc trưng** (tất cả chỉ dùng thông tin có tại giờ t)
- Lag: 1, 2, 3, 6, 12, 24, 48, 168 giờ.
- Thống kê trượt: mean, std, min, max trên 3, 6, 24 giờ.
- Thời gian: giờ trong ngày, thứ trong tuần, tháng (mã hoá sin/cos).
- Không gian: median PM2.5 của thành phố ở các lag; mã cảm biến và thành phố dạng categorical.
- Chất lượng: số giờ thiếu gần đây, cờ bất thường gần đây.
- Tuỳ chọn mở rộng: thời tiết (gió, mưa, nhiệt độ). OpenAQ không có; nếu thêm thì cần nguồn khác và phải nêu rõ ở phạm vi.

**Vì sao LightGBM** [D01]
- Dữ liệu dạng bảng với đặc trưng lag; cây tăng cường thường mạnh ở dạng này và huấn luyện nhanh trên một máy.
- Xử lý giá trị thiếu sẵn có, hợp với dữ liệu cảm biến hay mất tín hiệu.
- Suy luận nhanh, nhúng được vào Spark qua pandas UDF.
- Có độ quan trọng đặc trưng để giải thích.
- Đã có tiền lệ cho PM2.5 theo giờ [D04, D05]. Cần nói trung thực: [D04] ước lượng từ khí tượng chứ không dự báo từ lag, và [D05] so LightGBM với LSTM (kết quả tìm kiếm cho thấy LSTM có RMSE thấp hơn trong nghiên cứu đó; cần đọc toàn văn để xác nhận). Các nghiên cứu ở Việt Nam chủ yếu dùng RF, XGBoost, ANN, LSTM [E01, E02, E05]. Vậy lý do chọn LightGBM là cân bằng độ chính xác với chi phí vận hành trong luồng, không phải vì nó chắc chắn chính xác nhất.

**Baseline**
- Persistence: ŷ(t+h) = y(t).
- Persistence theo mùa cho +24h: ŷ(t+24) = y(t) cùng giờ hôm nay, tức lag 24 của mục tiêu.
- Vì sao bắt buộc có: PM2.5 tự tương quan rất mạnh nên persistence khó thắng ở mốc gần. Trong [D02] (Bắc Kinh, cùng ba mốc 1/6/24 giờ) mô hình tốt nhất chỉ hơn persistence 5,7% ở +1h, 11,8% ở +6h, 17,6% ở +24h. Một con số RMSE đứng riêng không nói lên gì nếu không đặt cạnh persistence.

**Huấn luyện và kiểm định**
- Chia theo thời gian, không xáo trộn: train → validation → test nối tiếp nhau; dò tham số bằng cửa sổ mở rộng dần. Xáo trộn ngẫu nhiên sẽ rò rỉ tương lai qua lag và cho kết quả đẹp giả [D02].
- Chỉ số: MAE, RMSE theo từng mốc, từng thành phố; thêm skill = 1 − RMSE_mô hình / RMSE_persistence.
- Thí nghiệm bóc tách cho RQ5: huấn luyện trên dữ liệu thô so với dữ liệu đã loại lỗi cảm biến; bỏ từng nhóm đặc trưng.

**Phục vụ trong luồng**
- Mỗi micro-batch (`foreachBatch`): đọc lịch sử 168 giờ gần nhất của các cảm biến vừa có dữ liệu mới từ kho sạch, gọi đúng hàm tạo đặc trưng đã dùng lúc huấn luyện, chạy 3 mô hình, ghi `pm25.forecasts`.
- Vì sao không tự giữ bộ đệm 168 giờ trong state của Spark: làm được nhưng phức tạp và khó kiểm thử; đọc từ kho sạch đơn giản hơn và dùng chung một hàm đặc trưng nên không lệch giữa huấn luyện và vận hành. Cái giá là thêm thời gian đọc mỗi batch, cần đo.
- Đầu vào dự báo là dữ liệu đã qua bước bất thường: điểm bị kết luận lỗi cảm biến được coi là thiếu. Đây là chỗ hai nửa đề tài nối với nhau.

### 4.8 Đánh giá hệ thống

**Throughput và độ trễ (RQ2)**
- Biến: số partition {1, 2, 4, 8} × số lõi Spark {1, 2, 4}; mỗi cấu hình chạy lặp 3 lần, bỏ giai đoạn khởi động.
- Throughput: số bản ghi/giây xử lý được, lấy từ `StreamingQueryProgress`. Tăng dần tốc độ phát để tìm mức cao nhất mà hệ thống theo kịp không dồn hàng (throughput bền vững).
- Độ trễ end-to-end: thời điểm kết quả được ghi ra sink trừ timestamp Kafka lúc producer gửi; báo cáo p50, p95, p99.
- Vì sao làm vậy: [A05] chỉ ra phải tách bộ phát tải khỏi hệ thống được đo, định nghĩa rõ độ trễ cho phép tính có trạng thái, và đo ở mức tải bền vững; chỉ báo trung bình sẽ giấu phần đuôi.
- Hạn chế phải nêu: một máy, Kafka và Spark tranh CPU/đĩa với nhau, nên kết quả nói về xu hướng theo partition/lõi chứ không phải năng lực cụm.

**Khôi phục từ checkpoint (RQ1)**
- Chạy chuẩn: phát N bản ghi, không sự cố, lưu tập kết quả.
- Chạy có sự cố: dừng đột ngột job Spark giữa chừng (kill), khởi động lại cùng thư mục checkpoint.
- So sánh hai tập kết quả theo khoá (`sensor_id`, `event_time`): số lượng bằng nhau, không khoá nào thiếu, không khoá nào lặp. Lặp lại ở vài thời điểm dừng khác nhau, kể cả lúc đang ghi sink.
- Vì sao: đây là bằng chứng trực tiếp cho tuyên bố exactly-once [A01, A06], thay vì chỉ trích tài liệu.

---

## Phần 5. Các mục cần nghiên cứu cho từng phần

| Phần | Cần tìm hiểu | Nguồn |
|---|---|---|
| Ch.1 | Số liệu PM2.5 Hà Nội, TP.HCM; mùa ô nhiễm; đặc điểm các đợt haze | E08, E01, E02, E05 |
| Ch.2.1 | Event time, watermark, trigger, output mode; micro-batch | A03, A01, A04 |
| Ch.2.2 | Partition, offset, consumer group; exactly-once | A02, A06 |
| Ch.2.3 | Phân loại bất thường (điểm, đoạn, ngữ cảnh); các loại lỗi cảm biến | C01, C02, C03, C05 |
| Ch.2.4 | Các cách dùng trạm lân cận; bán kính; đánh giá bằng lỗi giả lập | C06, C07, C08, C09 |
| Ch.2.5 | GOSS, EFB của LightGBM; dự báo trực tiếp so với đệ quy; persistence | D01, D02, D03, D04, D05 |
| Ch.3 | Cấu trúc kho lưu trữ OpenAQ; số trạm PM2.5 và độ phủ thời gian ở hai thành phố; loại thiết bị (trạm chuẩn hay cảm biến giá rẻ) | tài liệu OpenAQ, tự khảo sát |
| Ch.4 | Sink nào exactly-once; khử trùng trong watermark; stateful có timeout; giới hạn khi xâu chuỗi phép stateful | tài liệu Spark đúng phiên bản, A01 |
| Ch.5 | Ngưỡng MAD; cửa sổ; cách chèn lỗi | C04, C06 |
| Ch.6 | Tránh rò rỉ thời gian; cách chia tập | D02 |
| Ch.7 | Định nghĩa throughput bền vững, độ trễ event-time | A05 |

Còn thiếu trong TLTK, nên bổ sung: một tài liệu mô tả OpenAQ để trích nguồn dữ liệu; một tài liệu về chiến lược dự báo nhiều bước (trực tiếp so với đệ quy); tài liệu gốc về ngưỡng 3.5 của modified z-score nếu dùng ngưỡng đó.

---

## Phần 6. Kế hoạch từng bước

Mỗi bước có sản phẩm và cách kiểm tra. Thứ tự được xếp để rủi ro lớn nhất lộ ra sớm nhất. Thời lượng là ước tính cho khoảng 8 tuần, điều chỉnh theo hạn nộp thật.

**Bước 0. Khảo sát dữ liệu (làm trước mọi thứ, 2–3 ngày)**
- Liệt kê trạm PM2.5 của OpenAQ ở Hà Nội và TP.HCM: số trạm, toạ độ, khoảng thời gian có dữ liệu, tỉ lệ thiếu, loại thiết bị.
- Sản phẩm: bảng trạm + bản đồ + quyết định có cần thêm thành phố không.
- **Đã xong 01/12/2026:** không thêm thành phố; lớp lân cận và chèn lỗi làm trên Hà Nội 02/2024–04/2025; dự báo dùng 2017–2021 (TP.HCM) và 2017–2024 (Hà Nội). Chi tiết ở `BUOC-0-KHAO-SAT-DU-LIEU.md`.
- Điểm quyết định: mỗi thành phố có ≥ 3 trạm trùng thời gian không? Nếu không, chốt phương án dự phòng ở 4.5 ngay bây giờ.

**Bước 1. Tải dữ liệu và EDA (tuần 1)**
- Tải, chuẩn hoá về một schema, đưa về lưới giờ.
- EDA: phân phối, chu kỳ ngày/mùa, tương quan giữa trạm theo khoảng cách (cơ sở chọn R), độ dài các đoạn đứng yên/thiếu tự nhiên (cơ sở chọn k, g).
- Kiểm tra: số bản ghi khớp với nguồn; notebook EDA chạy lại được.
- **Đã xong 02/12/2026:** 597.448 bản ghi từ 33 trạm khớp nguồn; EDA là script `scripts/buoc1/eda.py` (chưa phải notebook). Kết quả ở `BUOC-1-DU-LIEU-VA-EDA.md`.

**Bước 2. Hạ tầng (tuần 2)**
- Docker Compose: Kafka + Spark. Producer phát lại với tham số tốc độ, trễ, đảo, trùng.
- Job Spark tối thiểu: đọc Kafka → parse → ghi Parquet.
- Kiểm tra: đếm bản ghi vào = ra khi chưa gây nhiễu.
- **Đã xong 03/12/2026:** thử sạch 13.176 vào = 13.176 ra, nội dung giống hệt; thử gây nhiễu 13.467 hợp lệ ra đủ, 25 thông điệp hỏng vào dead letter; chạy lại trên checkpoint cũ không ghi lặp. Chưa thử giết Spark giữa lô và chưa chạy chế độ liên tục. Kết quả ở `BUOC-2-HA-TANG.md`.

**Bước 3. Làm sạch + watermark + khử trùng (tuần 3)**
- Kiểm tra: bật gây nhiễu, kết quả sau khử trùng trùng khớp với dữ liệu gốc trong phạm vi watermark; đếm đúng số bản ghi bị loại vì quá trễ.
- Thử khôi phục checkpoint lần đầu ở đây, khi pipeline còn đơn giản.
- **Đã xong 03/12/2026:** chạy trực tiếp với T = 6 giờ ra 13.075 dòng không lặp khoá, mất 101 bản ghi gốc (0,77%), tất cả do trễ từ 11 giờ trở lên; mô phỏng độc lập khớp Spark từng offset và khớp số dòng bị loại (104). Giết Spark giữa batch 30 rồi khởi động lại cho kết quả giống hệt lần chạy chuẩn. Gộp về lưới giờ và đánh dấu giờ thiếu chuyển sang job của bước 4. Kết quả ở `BUOC-3-LAM-SACH-WATERMARK.md`.
- **Lưu ý cho bước 7:** khi Spark đọc dồn dữ liệu tồn, các partition lệch nhau trung vị 25 giờ nên T = 6 giờ loại oan 20,2% bản ghi; cần T từ 72 giờ hoặc báo cáo tỉ lệ mất kèm throughput. Spark 3.5 lọc bản ghi trễ bằng watermark của batch trước, nên dung sai thực tế là T cộng tối đa khoảng hai batch.

**Bước 4. Phát hiện bất thường (tuần 4–5)**
- Viết bộ chèn lỗi tổng hợp trước (có nhãn, seed cố định), rồi mới viết bộ phát hiện.
- Cài lần lượt lớp 1, lớp 2, lớp 3; sau mỗi lớp chạy lại bộ chấm điểm.
- Dò W, ngưỡng, R trên tập validation; khoá tham số trước khi chạy tập test.
- Kiểm tra: bản batch (pandas) và bản streaming cho cùng kết quả trên cùng dữ liệu.
- **Đã xong 03/12/2026:** bản streaming khớp bản batch trên 141.262 giờ-cảm biến (0 lệch). Test, đủ ba lớp: mức sự kiện P 0,69 / R 0,875 / F1 0,77; mức điểm P 0,87 / R 0,34 / F1 0,49. Đứng yên, mất tín hiệu 100% sự kiện, nhảy vọt 95%, nhiễu lớn 72,5%, trôi dần 70%. Lớp 3 giảm báo nhầm trong sự kiện diện rộng từ 91 xuống 43 giờ-cảm biến. Kết quả ở `BUOC-4-PHAT-HIEN-BAT-THUONG.md`.
- **Khác thiết kế ban đầu:** thêm z-score của biến thiên theo giờ vào lớp 2; ngưỡng z chọn được là 10 (không phải 2,5–3,5) nên z theo mức gần như không đóng góp; luật nhảy vọt không kiểm tra "quay lại ngay"; job 1 ghi Parquet thay cho topic `pm25.scored`. Tham số khoá ở `streaming/tham_so_bat_thuong.json`.
- **Lưu ý cho bước 6–7:** không chạy được kiểu đọc dồn trên 15 tháng dữ liệu (Spark loại 57.388 dòng vì partition lệch nhau); phải chạy trực tiếp. Cảnh báo ra chậm đúng bằng watermark (72 giờ ở lần chạy này).

**Bước 5. Dự báo ngoại tuyến (tuần 5–6, làm song song với bước 4 nếu có 2 người)**
- Hàm tạo đặc trưng dùng chung; baseline persistence trước; rồi LightGBM cho 3 mốc.
- Kiểm tra chống rò rỉ: mọi đặc trưng tại t chỉ dùng dữ liệu ≤ t; thử xáo nhãn để chắc mô hình không "biết trước".
- Thí nghiệm bóc tách: dữ liệu thô so với dữ liệu đã làm sạch.
- **Đã xong 04/12/2026:** skill RMSE so với persistence trên test: Hà Nội 6,5% / 21% / 14%, TP.HCM 8% / 24% / 18% (+1h / +6h / +24h). So với baseline "trung bình 24 giờ" ở +6h và +24h thì còn hơn 8–12%. Cắt tương lai 0 ô lệch trên 2.280; xáo nhãn cho skill âm. Học trên dữ liệu thô kém cả persistence (RMSE cao hơn 43–61%); luật làm sạch bước 3 đem lại gần hết lợi ích, cờ bước 4 chỉ thêm dưới 1%. Kết quả ở `BUOC-5-DU-BAO-NGOAI-TUYEN.md`.
- **Chưa làm so với thiết kế:** dò tham số chỉ một lần chia train/validation (chưa cửa sổ mở rộng nhiều lần); chưa có đặc trưng ngày lễ; một seed.
- **Lưu ý cho bước 6:** gọi `tao_dac_trung(..., tu=đầu cửa sổ)` với 200 giờ lịch sử là đủ (đã kiểm tra trùng khớp).

**Bước 6. Đưa dự báo vào luồng (tuần 6)**
- `foreachBatch` đọc kho sạch → đặc trưng → 3 mô hình → ghi kết quả.
- Kiểm tra: dự báo trong luồng trùng với dự báo ngoại tuyến trên cùng thời điểm.
- **Đã xong 04/12/2026:** job 3 (`job_du_bao.py`) phục vụ song song hai mô hình (`dai_su_quan` của bước 5 và `mang_tram` học trên mạng trạm Hà Nội 02–12/2024). Trong luồng trùng tuyệt đối với ngoại tuyến trên cùng kho: 116.031 dự báo mỗi mô hình, lệch lớn nhất 0,0. Giai đoạn 01–04/2025, mọi cảm biến: skill RMSE `mang_tram` 11% / 21% / 13%, `dai_su_quan` 6,5% / 18% / 11%. Kết quả ở `BUOC-6-DU-BAO-TRONG-LUONG.md`.
- **Lỗi đã sửa:** `rolling()` của pandas lệch cỡ 1e-13 tuỳ điểm bắt đầu chuỗi, làm 225 dự báo lệch; đã đổi sang tính thẳng trên cửa sổ và học lại bước 5.
- **Lưu ý cho bước 7:** job 3 mới chạy kiểu đọc dồn sau job 1–2, chưa đo độ trễ đầu-cuối; dự báo ra chậm theo watermark (72 giờ + 7 ngày); chưa thử giết job 3; `chay.sh` chưa chạy lại từ đầu sau khi sửa điều kiện chờ.

**Bước 7. Thực nghiệm hệ thống (tuần 7)** — ✅ XONG 05/12/2026, xem `BUOC-7-THUC-NGHIEM-HE-THONG.md`
- Lưới partition × lõi, mỗi cấu hình 3 lần; thí nghiệm khôi phục ở nhiều thời điểm dừng.
- Viết script chạy tự động và ghi số đo ra file, không đo tay.
- **Kết quả:** lưới 36 lần chạy trên job làm sạch: năng lực khoảng 100 nghìn thông điệp/giây ở 1 lõi, 262–267 nghìn ở 4 lõi với 4–8 partition; thêm partition khi chỉ có 1 lõi không có tác dụng. Khôi phục: 19 kịch bản, 24 lần giết trên cả bốn job, đầu ra trùng lần chạy chuẩn. Ba job chạy đồng thời: dự báo ra sau 9,6 giây (trung vị) và trùng tuyệt đối với bước 6.
- **Chưa làm / lưu ý cho bước 8:** lưới không đo job 1 (stateful Python); mỗi bậc tải chỉ 10 giây; 4 lõi theo kịp cả bậc cao nhất (200 nghìn) nên chưa biết trần bền vững; nhánh dead letter (sink Kafka) lặp 10 bản tin trong 1/6 kịch bản; đọc thẳng thư mục Parquet sau sự cố sẽ dính file rác, phải đọc theo `_spark_metadata`; job 3 cần `--max-files 64` khi chạy trực tiếp (mặc định 4 không theo kịp); dự báo vẫn chậm theo watermark (10 ngày dữ liệu).

**Bước 8. Viết báo cáo, slide, demo (tuần 8; nhưng chương 2 và 3 nên viết dần từ tuần 1)** — ✅ XONG 05/12/2026, xem `BUOC-8-BAO-CAO-SLIDE-DEMO.md`
- Demo gợi ý: phát lại một đợt ô nhiễm thật ở Hà Nội và một lỗi cảm biến chèn vào, cho thấy hệ thống phân biệt hai trường hợp.
- **Đã làm:** báo cáo 8 chương `BAO-CAO.md` + `BAO-CAO.docx`; slide 14 trang (https://claude.ai/artifact/ASe8XPKp8P5v2yUKiZ86xm); demo `scripts/buoc8/demo.py` chạy ba job đồng thời trên Hà Nội 12/2024–02/2025: đợt ô nhiễm thật 17–20/01/2025 không bị báo (bước nhảy thật ở Vân Hà được xếp diện rộng), ba lỗi chèn (2 gai +250, 1 đoạn đứng yên 12 giờ) đều bị báo cục bộ.
- **Chưa làm:** điền họ tên, MSSV, giảng viên vào bìa; xem lại slide và file Word bằng mắt; trang bìa theo mẫu trường, đánh số hình/bảng; chương 2 mới trích ở mức tóm tắt với phần lớn tài liệu; demo chỉ là một lần chạy minh hoạ, chưa có cho TP.HCM, chưa quay video.

**Thứ tự ưu tiên nếu thiếu thời gian:** giữ bước 0–4 và 7 (lõi streaming + bất thường + đo hệ thống); dự báo có thể dừng ở mức ngoại tuyến (bước 5), bỏ bước 6.

---

## Phần 7. Rủi ro chính

| Rủi ro | Dấu hiệu | Cách xử lý |
|---|---|---|
| Quá ít trạm ở TP.HCM (đã xác nhận ở bước 0) | Không giờ nào đủ 3 trạm | Lớp 3 chỉ đánh giá ở Hà Nội; TP.HCM ghi "không xác định" và nêu trong giới hạn |
| Trạm lân cận Hà Nội chạy đứt quãng | Nhiều trạm phủ dưới 50% | Chọn trạm theo độ phủ; yêu cầu tối thiểu 2 trạm lân cận có giá trị mỗi giờ |
| Dữ liệu thiếu nhiều, đứt quãng dài | Tỉ lệ thiếu cao ở EDA | Chọn giai đoạn tốt nhất; coi thiếu là đặc trưng |
| LightGBM không thắng persistence ở +1h | Skill ≈ 0 | Vẫn là kết quả hợp lệ và có tiền lệ [D02]; tập trung phân tích +6h, +24h |
| Không đạt "không trùng" ở sink Kafka | Thí nghiệm khôi phục thấy khoá lặp | Chuyển sang sink file hoặc ghi idempotent theo khoá |
| Máy yếu, số đo dao động | Độ lệch giữa các lần chạy lớn | Tăng số lần lặp, cố định tài nguyên Docker, báo cáo khoảng dao động |
