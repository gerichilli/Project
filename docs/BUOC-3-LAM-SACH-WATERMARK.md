# Bước 3 — Làm sạch, watermark, khử trùng

Ngày chạy: 03/12/2026. Dữ liệu thử: Hà Nội 01/10–31/10/2024, 20 cảm biến, 13.176 bản ghi gốc, 4 partition. Gây nhiễu: đảo thứ tự 5% (trễ 1–3 giờ), đến trễ 1% (tới 48 giờ), trùng 2%, 25 thông điệp hỏng.

## Kết luận

1. **Khử trùng và watermark chạy đúng.** Khi chạy trực tiếp với watermark 6 giờ, đầu ra có 13.075 dòng, không khoá nào lặp, giá trị khớp bản gốc. 101 bản ghi gốc bị loại, tất cả thuộc nhóm "đến trễ" với độ trễ từ 11 đến 48 giờ. Không bản ghi đảo thứ tự nào bị mất.
2. **Đếm đúng số bản ghi bị loại vì quá trễ.** Một bản mô phỏng độc lập bằng pandas cho ra đúng tập dòng mà Spark ghi (khớp từng offset) và đúng số dòng Spark tự báo bị loại (104 = 104).
3. **Khôi phục checkpoint đạt.** Giết Spark giữa batch thứ 30, khởi động lại cùng checkpoint: đầu ra giống hệt lần chạy không sự cố (10.514 dòng, không khoá thiếu, không khoá thừa, không khoá lặp).
4. **Phát hiện cần lưu ý cho bước 7:** khi Spark đọc dồn dữ liệu tồn sẵn trong Kafka, watermark 6 giờ loại oan 20,2% bản ghi, trong đó 2.409 bản ghi không hề bị gây nhiễu. Chi tiết ở mục "Đọc dồn dữ liệu tồn".

## Thiết kế

File: `streaming/spark/job_lam_sach.py`, kiểm tra bằng `streaming/tools/kiem_tra_b3.py`.

- **Sai schema:** thông điệp không parse được hoặc thiếu `sensor_id`, `event_time`, `value` đi vào `pm25.deadletter`.
- **Làm sạch:** không xoá dòng. Giữ nguyên giá trị, thêm cột `status` (`ok` / `invalid`) và `ly_do`:
  - `am_hoac_co`: giá trị âm, gồm cờ -999
  - `co_985`: giá trị cờ thấy ở EDA
  - `vuot_nguong_vat_ly`: lớn hơn 1.000 µg/m³
- **Watermark:** `withWatermark("event_time", T)`, mặc định T = 6 giờ.
- **Khử trùng:** `dropDuplicates(["sensor_id", "event_time"])`, giữ bản đến trước.
- **Đầu ra:** Parquet `silver/` phân vùng theo ngày, có thêm `event_hour`, `partition`, `offset`, `kafka_ts`. Sink file nên ghi đúng một lần.
- **Nhật ký:** mỗi micro-batch ghi một dòng vào `progress.jsonl` (có `numRowsDroppedByWatermark`).

Chưa làm ở bước này: gộp nhiều bản ghi trong một giờ về lưới giờ và đánh dấu giờ thiếu. Hai việc đó cần cửa sổ theo giờ nên sẽ nằm cùng job tính điểm bất thường ở bước 4.

## Cách Spark 3.5 thật sự loại bản ghi trễ

Hai điều không có trong mô tả ngắn của tài liệu, tìm ra khi mô phỏng lệch với kết quả thật:

- Bản ghi bị loại khi `event_time` nhỏ hơn hoặc bằng watermark của **batch trước đó**, không phải batch hiện tại. Watermark của batch hiện tại chỉ dùng để dọn trạng thái.
- Watermark chỉ cập nhật ở ranh giới micro-batch. Sau một batch có dữ liệu, Spark chạy thêm một batch rỗng để đẩy watermark.

Hệ quả: dung sai thực tế là T cộng thêm tối đa khoảng hai batch. Ở lần chạy trực tiếp (mỗi batch khoảng 4 giờ dữ liệu), 115 bản ghi gốc trễ hơn 6 giờ nhưng chỉ 101 bị loại; bản bị loại sớm nhất trễ 11 giờ.

## Kết quả

| Chỉ số | Chạy trực tiếp (run4) | Đọc dồn (run3) | Đọc dồn + giết Spark (run3k) |
|---|---:|---:|---:|
| Cách chạy | Spark trigger 1 giây, producer 4 giờ dữ liệu/giây | dữ liệu nạp sẵn, 200 thông điệp/batch | như run3, giết ở batch 30 |
| Số micro-batch | 182 | 69 | 69 |
| Thông điệp hợp lệ / hỏng | 13.467 / 25 | 13.467 / 25 | 13.467 / 25 |
| Đầu ra silver | 13.075 | 10.514 | 10.514 |
| Khớp mô phỏng từng offset | có | có | có |
| Khoá lặp ở đầu ra | 0 | 0 | 0 |
| Bản sao bị khử | 288 | 206 | 206 |
| Dòng bị loại vì quá trễ (mô phỏng / Spark báo) | 104 / 104 | 2.747 / 2.747 | 2.747 / thiếu nhật ký 1 batch |
| Bản ghi gốc mất | 101 (0,77%) | 2.662 (20,2%) | 2.662 |
| Mất mà không do quá trễ | 0 | 0 | 0 |
| Lệch thời gian giữa partition trong một batch (trung vị / lớn nhất) | 0,5 / 3 giờ | 25 / 33 giờ | 25 / 33 giờ |
| Nhãn làm sạch đúng | có | có | có |

Ở run4, 291 bản sao gửi vào thì 288 bị khử và 3 bị loại vì quá trễ. Nhãn làm sạch: 13.000 `ok`, 67 `am_hoac_co`, 8 `vuot_nguong_vat_ly`.

### Đánh đổi theo T (chạy trực tiếp)

Tính bằng mô phỏng trên đúng ranh giới batch của run4. Mô phỏng đã được đối chiếu khớp với Spark ở T = 6 giờ; các giá trị T khác chưa chạy Spark thật.

| T | Bản ghi gốc trễ hơn T | Bản ghi gốc bị loại | Tỉ lệ mất |
|---|---:|---:|---:|
| 1 giờ | 529 | 111 | 0,84% |
| 3 giờ | 121 | 106 | 0,80% |
| 6 giờ | 115 | 101 | 0,77% |
| 12 giờ | 98 | 84 | 0,64% |
| 24 giờ | 69 | 54 | 0,41% |
| 48 giờ | 0 | 0 | 0% |

Phân bố trễ do producer tạo: 94% bản ghi không trễ, nhóm đảo thứ tự trễ 1–3 giờ, nhóm đến trễ có trung vị 26 giờ. 99% bản ghi trễ không quá 3 giờ. T = 6 giờ giữ được toàn bộ nhóm đảo thứ tự và chỉ bỏ nhóm trễ dài; tăng lên 24 giờ chỉ cứu thêm 47 bản ghi nhưng trạng thái phải giữ lâu gấp bốn. Vì vậy giữ mặc định T = 6 giờ.

Ở T = 1 giờ số bị loại thấp hơn nhiều so với số trễ hơn T (111 so với 529) vì dung sai cộng thêm hai batch đã nói ở trên. Con số này phụ thuộc tốc độ phát và trigger, không phải tính chất cố định.

### Đọc dồn dữ liệu tồn

Ở run3, toàn bộ dữ liệu đã nằm sẵn trong Kafka trước khi Spark chạy. Spark chia hạn mức mỗi batch cho các partition theo tỉ lệ lượng tồn, nên partition ít dữ liệu tiến chậm hơn về thời gian sự kiện. Các partition lệch nhau trung vị 25 giờ. Watermark của Spark là một giá trị chung cho cả luồng, tính từ `event_time` lớn nhất đã thấy, nên bản ghi của partition đi sau bị coi là quá trễ.

Mô phỏng trên ranh giới batch của run3:

| T | Bản ghi gốc mất |
|---|---:|
| 6 giờ | 2.662 (20,2%) |
| 12 giờ | 746 (5,7%) |
| 24 giờ | 57 (0,43%) |
| 48 giờ | 9 (0,07%) |
| 72 giờ | 0 |

Ảnh hưởng tới các bước sau:

- Thí nghiệm throughput ở bước 7 phát ở tốc độ tối đa sẽ gặp đúng tình huống này. Cần hoặc đặt T lớn (từ 72 giờ với bộ dữ liệu này), hoặc báo cáo tỉ lệ mất kèm theo throughput.
- Sau sự cố kéo dài, lúc Spark đọc bù cũng sẽ mất dữ liệu theo cùng cơ chế nếu T nhỏ.

### Khôi phục checkpoint

- Giết container Spark (`docker kill`) khi đã commit 30 batch và batch thứ 31 đã ghi offsets nhưng chưa commit; lúc đó thư mục silver có 4.663 dòng.
- Khởi động lại cùng thư mục checkpoint, job chạy tiếp tới hết.
- So với run3 theo khoá (`sensor_id`, `event_time`): 10.514 so với 10.514 dòng, 0 khoá thiếu, 0 khoá thừa, giá trị và nhãn giống hệt.
- Batch 29 không có dòng nhật ký tiến độ vì Spark bị giết trước khi kịp ghi, nên không so được con số Spark tự báo ở lần này; phần dữ liệu vẫn khớp mô phỏng từng offset.

## Sự cố gặp phải

- **Spark tự xoá file offsets cũ.** Mặc định chỉ giữ 100 batch gần nhất, làm bộ kiểm tra mất ranh giới các batch đầu. Đã đặt `spark.sql.streaming.minBatchesToRetain=100000` trong `submit.sh` và cho bộ kiểm tra lấy thêm ranh giới từ `progress.jsonl`.
- **Thông báo lỗi py4j lúc job kết thúc** ở lần chạy đầu là do listener Python còn mở khi JVM tắt; không ảnh hưởng dữ liệu. Đã thêm bước gỡ listener trước khi thoát.

## Giới hạn

- Mới thử giết Spark tại một thời điểm, ở chế độ đọc dồn. Dàn ý mục 4.8 yêu cầu lặp lại ở vài thời điểm, kể cả lúc đang ghi sink; phần đó thuộc bước 7.
- Topic dead letter ghi qua sink Kafka (at-least-once) nên có thể lặp sau sự cố; chưa kiểm phần này.
- Ở chế độ chạy trực tiếp, ranh giới batch phụ thuộc thời gian thực nên hai lần chạy có thể loại các bản ghi trễ khác nhau một chút. So sánh "giống hệt" chỉ có nghĩa ở chế độ đọc dồn.
- Bảng đánh đổi theo T là mô phỏng, trừ dòng 6 giờ.
- Chỉ thử một tháng dữ liệu của một thành phố.

## Cách chạy lại

Chạy trong thư mục Project, sau khi `docker compose up -d kafka` và `init-topics`.

Đọc dồn:

```bash
docker compose --profile tools run --rm producer producer/replay.py --city hanoi --start 2024-10-01 --end 2024-11-01 --speed 0 --p-reorder 0.05 --p-late 0.01 --p-dup 0.02 --n-bad 25 --manifest /data/stream_out/run3/manifest.parquet
docker compose --profile tools run --rm spark spark/job_lam_sach.py --out /data/stream_out/run3 --watermark "6 hours"
docker compose --profile tools run --rm producer tools/kiem_tra_b3.py /data/stream_out/run3 --quet 6h,12h,24h,48h,72h
```

Chạy trực tiếp: khởi động Spark trước với `--trigger "1 second" --max-offsets 50000` (thêm `-d` sau `run` để chạy nền), rồi chạy producer với `--speed 4`, chờ đọc hết rồi `docker stop` container Spark và chạy `kiem_tra_b3.py`.

Kết quả chi tiết: `data/stream_out/run3/kiem_tra_b3.json`, `run3k/kiem_tra_b3.json`, `run4/kiem_tra_b3.json`.
