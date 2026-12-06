# Bước 2 — Hạ tầng tối thiểu (Kafka + Spark + producer phát lại)

Ngày chạy: 03/12/2026. Máy: Apple M4 10 lõi, Docker Desktop cấp 10 CPU và 8,2 GB RAM.

## Kết luận

Hạ tầng chạy được trên một máy và qua cả hai phép kiểm tra:

- **Không gây nhiễu:** 13.176 bản ghi gửi vào Kafka, 13.176 dòng ra Parquet, nội dung giống hệt từng bản ghi.
- **Có gây nhiễu:** 13.467 thông điệp hợp lệ (gồm 291 bản sao) ra đủ 13.467 dòng Parquet; 25 thông điệp hỏng vào đúng topic dead letter; không mất và không ghi lặp bản ghi nào.
- **Chạy lại trên checkpoint cũ:** Spark đọc 0 dòng mới, Parquet vẫn 13.176 dòng, không trùng offset.

Bước này chưa đo throughput và độ trễ theo partition/lõi, chưa thử giết tiến trình giữa chừng. Hai việc đó thuộc bước đánh giá hệ thống.

## Thành phần

| Thành phần | Image | Ghi chú |
|---|---|---|
| Kafka | `apache/kafka:3.9.0` | KRaft, 1 broker, giới hạn 2 CPU / 2 GB, cổng máy chủ 29092 |
| Spark | `apache/spark:3.5.3-python3` | `local[SPARK_CORES]`, giới hạn 3 GB, gói `spark-sql-kafka-0-10_2.12:3.5.3` |
| Producer | build từ `streaming/producer/Dockerfile` | Python 3.11, confluent-kafka 2.6.1 |

Topic: `pm25.raw` (key = `sensor_id`, số partition theo biến `PARTITIONS`, mặc định 4) và `pm25.deadletter` (1 partition).

File:

- `docker-compose.yml`
- `streaming/producer/replay.py` — phát lại bronze theo đồng hồ mô phỏng, ghi manifest làm đáp án
- `streaming/spark/job_toi_thieu.py` — Kafka → parse JSON → Parquet phân vùng theo ngày; bản ghi hỏng → dead letter
- `streaming/spark/submit.sh`
- `streaming/tools/kiem_tra.py` — đối chiếu manifest với Kafka và Parquet

## Tham số producer

| Tham số | Ý nghĩa |
|---|---|
| `--speed` | số giờ dữ liệu phát mỗi giây; 0 = nhanh tối đa |
| `--p-reorder`, `--reorder-max` | xác suất đảo thứ tự, trễ ngắn 1 đến `reorder-max` giờ (mặc định 3) |
| `--p-late`, `--late-max` | xác suất đến trễ, trễ dài tới `late-max` giờ (mặc định 48) |
| `--p-dup`, `--dup-max` | xác suất gửi bản sao, bản sao đến sau tối đa `dup-max` giờ |
| `--n-bad` | số thông điệp sai định dạng chèn vào |
| `--replicas` | nhân bản thành cảm biến ảo để tăng tải |
| `--city`, `--start`, `--end`, `--seed` | chọn dữ liệu và hạt giống ngẫu nhiên |

## Kết quả

Dữ liệu thử: Hà Nội, 01/10–31/10/2024, 20 cảm biến, 13.176 bản ghi gốc, 4 partition, tốc độ tối đa.

| Chỉ số | Thử 1 (sạch) | Thử 2 (gây nhiễu) |
|---|---:|---:|
| Tham số nhiễu | không | đảo 5%, trễ 1%, trùng 2%, 25 hỏng |
| Producer gửi hợp lệ | 13.176 | 13.467 |
| Producer gửi hỏng | 0 | 25 |
| Kafka `pm25.raw` | 13.176 | 13.492 |
| Spark ghi Parquet | 13.176 | 13.467 |
| Dead letter | 0 | 25 |
| Bản ghi gốc khác nhau vào / ra | 13.176 / 13.176 | 13.176 / 13.176 |
| Bản sao vào / ra | 0 / 0 | 291 / 291 |
| Trùng offset ở đầu ra | 0 | 0 |
| Nội dung giống hệt | có | có |
| Mỗi cảm biến một partition | có | có |
| Bản ghi đến sau bản mới hơn cùng cảm biến | 0 | 760 |
| Độ trễ p50 / p99 / lớn nhất (giờ dữ liệu) | – | 2 / 44 / 47 |

Ghi chú về thử 2:

- Producer chèn 664 bản đảo thứ tự và 131 bản trễ (tổng 795), nhưng chỉ 760 bản thực sự đến sau một bản mới hơn của cùng cảm biến. Phần còn lại bị trễ đúng vào chỗ cảm biến thiếu dữ liệu nên thứ tự không đổi.
- Bản sao được giữ nguyên ở tầng này. Khử trùng và xử lý trễ bằng watermark là việc của bước 3.
- Phân bố theo partition không đều (2.190 đến 5.063 bản ghi) vì chỉ có 20 khoá. Cần nhớ điều này khi đọc kết quả throughput theo partition.
- Producer gửi khoảng 13.000 thông điệp/giây trên tập nhỏ này; con số chỉ để tham khảo, chưa phải phép đo tải.

Kết quả chi tiết: `data/stream_out/run1/kiem_tra.json`, `data/stream_out/run2/kiem_tra.json`.

## Cách chạy lại

Chạy trong thư mục Project:

```bash
docker compose up -d kafka
docker compose --profile tools run --rm init-topics
docker compose --profile tools run --rm producer producer/replay.py --city hanoi --start 2024-10-01 --end 2024-11-01 --speed 0 --manifest /data/stream_out/run1/manifest.parquet
docker compose --profile tools run --rm spark spark/job_toi_thieu.py --out /data/stream_out/run1
docker compose --profile tools run --rm producer tools/kiem_tra.py /data/stream_out/run1
```

Đổi số partition: `PARTITIONS=8 docker compose --profile tools run --rm init-topics` (lệnh này xoá topic cũ). Đổi số lõi Spark: đặt `SPARK_CORES=4` trước lệnh chạy spark.

## Sự cố gặp phải

- **`docker pull` treo vô hạn.** Tiến trình `docker-credential-desktop get` của Docker Desktop không trả lời, nên mọi lệnh kéo image đứng yên. Cách vượt: kéo ẩn danh bằng một thư mục cấu hình riêng không có `credsStore` (đặt biến `DOCKER_CONFIG` trỏ tới thư mục chứa `config.json` là `{}`). Image đã nằm trên máy nên các lần chạy sau không cần kéo lại. Nếu gặp lại, thử khởi động lại Docker Desktop hoặc đăng nhập lại trong ứng dụng.
- Cảnh báo `Coordinator load in progress` ở lần gửi đầu tiên sau khi tạo topic là bình thường; producer tự thử lại.

## Giới hạn

- Mới chạy chế độ `availableNow` (đọc hết rồi dừng). Chế độ chạy liên tục với `--trigger "5 seconds"` có trong mã nhưng chưa thử.
- Chưa thử giết Spark giữa lô để kiểm tra khôi phục; mới thử chạy lại sau khi kết thúc bình thường.
- Kafka không gắn volume, nên dừng hẳn container (`docker compose down`) là mất topic; chạy lại `init-topics` và producer để có lại.
