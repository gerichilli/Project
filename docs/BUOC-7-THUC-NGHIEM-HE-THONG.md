# Bước 7. Thực nghiệm hệ thống

Làm ngày 05/12/2026. Mọi con số lấy từ `data/buoc7/tong_hop.json`; không có số nào đo tay.

## Kết quả chính

1. **Khôi phục từ checkpoint đạt ở cả bốn job (RQ1).** 19 kịch bản, 24 lần giết Spark bằng SIGKILL ở nhiều thời điểm khác nhau; sau khi khởi động lại, đầu ra trùng lần chạy không sự cố ở mọi kịch bản: không khoá thiếu, không khoá thừa, không khoá lặp, không ô nào khác giá trị.
2. **Số lõi Spark quyết định throughput, số partition chỉ có tác dụng khi còn lõi rảnh (RQ2).** Năng lực xử lý tăng từ khoảng 100 nghìn lên 262–267 nghìn thông điệp/giây khi đi từ 1 lên 4 lõi (với 4 hoặc 8 partition). Với 1 partition, 4 lõi chỉ được 143 nghìn.
3. **Ba job chạy đồng thời cho dự báo sau 9,6 giây (trung vị), p99 10,8 giây**, và dự báo trùng tuyệt đối với bước 6 ở cả 6 lần chạy. Điều kiện: job 3 phải đọc 64 file mỗi batch; với mặc định 4 file nó không theo kịp (trung vị 110 giây).
4. **Hai chỗ không đạt exactly-once, đúng như dự đoán:** nhánh dead letter ghi ra Kafka sinh 10 bản lặp trong 1 trên 6 kịch bản; và nếu đọc thẳng thư mục Parquet (bỏ qua nhật ký của sink) thì dính file rác của batch dở.

## 1. Throughput và độ trễ theo partition × lõi

### Cách đo

- **Hệ được đo:** job làm sạch (`job_lam_sach.py`: đọc Kafka, parse, gắn nhãn, watermark 6 giờ, khử trùng, ghi Parquet), trigger 1 giây, không chạy nhánh dead letter.
- **Lưới:** partition {1, 2, 4, 8} × lõi Spark {1, 2, 4}, mỗi ô 3 lần, tổng 36 lần chạy. Thứ tự cấu hình xáo lại ở mỗi vòng lặp.
- **Tải:** bộ phát riêng (`phat_tai.py`) gửi theo tốc độ thông điệp định trước. Dữ liệu là Hà Nội 10/2024–01/2025 nhân thành 192 bản (3.840 cảm biến ảo), đúng thứ tự thời gian, không gây nhiễu.
- **Mỗi lần chạy:** 10 giây khởi động (bỏ khỏi số đo), rồi 6 chặng 10 giây ở 20, 40, 80, 120, 160, 200 nghìn thông điệp/giây, cuối cùng xả 2 triệu thông điệp nhanh nhất có thể. Tổng 8,25 triệu thông điệp mỗi lần.
- **Năng lực xử lý:** số dòng chia thời gian của các batch đọc đầy trần (300.000 dòng) trong pha xả, bỏ batch đầy đầu tiên. Lấy từ `StreamingQueryProgress`.
- **Độ trễ đầu-cuối:** lúc batch chứa bản ghi ghi xong trừ timestamp Kafka của bản ghi đó, tính cho từng bản ghi.
- **Throughput bền vững:** mức phát cao nhất mà ở đó và ở mọi mức thấp hơn, độ trễ trung vị cuối chặng không cao hơn đầu chặng quá 0,5 giây và không quá 3 giây. Ngưỡng này do tôi đặt.

Cả 36 lần: 297 triệu thông điệp vào, 297 triệu dòng ra, không dòng nào bị watermark loại, không khoá lặp.

### Năng lực xử lý (nghìn thông điệp/giây, trung bình 3 lần; trong ngoặc là min–max)

| Partition | 1 lõi | 2 lõi | 4 lõi |
|---|---|---|---|
| 1 | 102 (96–107) | 119 (118–120) | 143 (140–147) |
| 2 | 98 (88–104) | 165 (162–168) | 227 (224–231) |
| 4 | 99 (95–101) | 165 (162–168) | 267 (258–279) |
| 8 | 98 (95–100) | 156 (145–165) | 262 (253–268) |

- **Thêm lõi:** ở 4 partition, 2 lõi được 1,7 lần và 4 lõi được 2,7 lần so với 1 lõi. Không tuyến tính.
- **Thêm partition khi chỉ có 1 lõi:** không có tác dụng (98–102 nghìn ở mọi số partition).
- **1 partition:** thêm lõi vẫn tăng nhưng ít (1,2 lần và 1,4 lần), vì chỉ khâu đọc Kafka bị dồn vào một luồng; khâu khử trùng sau shuffle vẫn chạy song song.
- **Partition nhiều hơn lõi:** 8 partition không hơn 4 partition ở cả ba mức lõi; chênh lệch nằm trong dao động giữa các lần chạy.
- 97–99% thời gian mỗi batch đầy nằm ở khâu xử lý và ghi (`addBatch`).

### Throughput bền vững (nghìn thông điệp/giây, từng lần chạy)

| Partition | 1 lõi | 2 lõi | 4 lõi |
|---|---|---|---|
| 1 | 40 / 40 / 80 | 80 / 80 / 80 | 120 / 120 / 120 |
| 2 | 40 / 80 / 40 | 160 / 160 / 160 | ≥200 ở cả 3 lần |
| 4 | 80 / 80 / 40 | 120 / 160 / 160 | ≥200 ở cả 3 lần |
| 8 | 40 / 40 / 80 | 120 / 120 / 120 | ≥200 ở cả 3 lần |

- 4 lõi với từ 2 partition trở lên theo kịp cả mức cao nhất của thang (200 nghìn), nên con số thật nằm đâu đó giữa 200 nghìn và năng lực xử lý; tôi chưa đo mức trên.
- Thang chỉ có 6 bậc nên kết quả nhảy theo bậc. Ở 1 lõi, ba lần chạy rơi vào hai bậc khác nhau (40 và 80).
- Ở 1 lõi, mức bền vững (40–80 nghìn) thấp hơn hẳn năng lực xử lý (khoảng 100 nghìn). Tôi chưa tìm nguyên nhân; có thể do batch nhỏ chịu chi phí cố định cao hơn batch đầy, nhưng đây là phỏng đoán.

### Độ trễ đầu-cuối (giây; trung vị của 3 lần)

| Cấu hình | Tải 20 nghìn/s: p50 / p95 / p99 | Tải 80 nghìn/s | Tải 200 nghìn/s |
|---|---|---|---|
| 1 partition, 1 lõi | 1,22 / 1,70 / 1,79 | 2,32 / 3,78 / 4,18 | 16,3 / 20,8 / 21,2 (quá tải) |
| 4 partition, 1 lõi | 1,26 / 1,74 / 1,90 | 2,46 / 3,32 / 3,44 | 17,4 / 22,2 / 22,6 (quá tải) |
| 4 partition, 2 lõi | 0,92 / 1,38 / 1,45 | 1,16 / 1,62 / 1,72 | 3,27 / 4,79 / 5,10 (quá tải) |
| 4 partition, 4 lõi | 0,80 / 1,25 / 1,30 | 0,94 / 1,39 / 1,46 | 1,27 / 1,74 / 2,01 |
| 8 partition, 4 lõi | 0,80 / 1,25 / 1,33 | 0,95 / 1,39 / 1,47 | 1,34 / 1,80 / 2,03 |

- Khi còn theo kịp, độ trễ trung vị nằm quanh 0,8–1,3 giây. Phần lớn là do trigger 1 giây: bản ghi chờ trung bình nửa giây mới tới lượt batch.
- Khi quá tải, độ trễ tăng liên tục theo thời gian chứ không dừng ở một mức; các số "quá tải" ở trên chỉ là giá trị trong 10 giây của chặng đó.
- p99 cao hơn p50 khoảng 0,5–0,7 giây khi tải nhẹ.

![Throughput](../hinh/buoc7/throughput.png)

![Độ trễ theo tải](../hinh/buoc7/do_tre.png)

## 2. Ba job chạy đồng thời: độ trễ của dự báo

Việc này bước 6 còn để ngỏ. `scripts/buoc7/chuoi.py` bật cả job 1, job 2, job 3 (mỗi job 2 lõi, trigger 1 giây) trong lúc producer đang phát Hà Nội 02/2024–04/2025 ở tốc độ 60 giờ dữ liệu mỗi giây, có nhiễu đường truyền như bước 6. Độ trễ của một dự báo = lúc job 3 tạo ra nó trừ timestamp Kafka của thông điệp đầu tiên mang giờ đó. Mỗi cấu hình 3 lần; số dưới là trung vị của 3 lần.

| Chặng | Job 3 đọc 4 file/batch (mặc định): p50 / p99 | Job 3 đọc 64 file/batch: p50 / p99 |
|---|---|---|
| Kafka → job 1 ghi xong | 3,5 / 4,6 s | 3,5 / 4,6 s |
| Job 1 → job 2 ghi xong | 4,8 / 6,0 s | 4,8 / 5,9 s |
| Job 2 → job 3 có dự báo | 101 / 171 s | 1,3 / 2,4 s |
| **Đầu-cuối** | **110 / 180 s** | **9,6 / 10,8 s** |

- **Job 3 với mặc định 4 file/batch không theo kịp.** Mỗi batch nó nhận khoảng 400 giờ-cảm biến và mất 0,9 giây, trong khi luồng đẩy vào khoảng 650 mỗi giây. Hàng tồn tăng suốt lần chạy.
- **Với 64 file/batch nó theo kịp.** Thời gian mỗi batch gần như không đổi (0,85 giây) dù số dòng tăng hơn gấp đôi, vì phần lớn thời gian là đọc lại kho lịch sử.
- **Dự báo trùng tuyệt đối với bước 6** ở cả 6 lần chạy: 232.062 dòng, đủ khoá, không khoá lặp, độ lệch 0,0. Tức là chạy trực tiếp ba job đồng thời hay chạy lần lượt đều cho cùng kết quả. Việc này cũng thay cho lần chạy lại `chay.sh` còn nợ ở bước 6.
- **Con số 9,6 giây không nói rằng dự báo ra kịp thời.** Trong 9,6 giây đó, khoảng 4 giây là chờ watermark (72 giờ + 7 ngày dữ liệu, phát ở 60 giờ/giây). Nếu chạy thật với tốc độ 1 giờ dữ liệu mỗi giờ, phần chờ này là 10 ngày. Vấn đề "dự báo +1h đã quá hạn khi ra tới nơi" của bước 6 vẫn còn nguyên.

![Độ trễ từng chặng](../hinh/buoc7/do_tre_chuoi.png)

## 3. Khôi phục từ checkpoint

### Cách thử

- Dữ liệu: Hà Nội 10/2024, 13.467 thông điệp hợp lệ (5% đảo thứ tự, 1% trễ, 291 bản trùng) cộng 500 bản tin hỏng, nạp sẵn vào Kafka (4 partition). Job dự báo dùng kho `final` của bước 6.
- Mỗi job chạy một lần chuẩn không sự cố, rồi chạy lại từ đầu và bị `docker kill` (SIGKILL) khi script thấy một điều kiện trong thư mục checkpoint hoặc sink (kiểm tra 5 ms một lần). Sau đó khởi động lại cùng checkpoint cho tới hết.
- Điểm giết nhắm vào bốn trạng thái: giữa hai batch; batch đã chốt offsets nhưng chưa ghi gì; đang ghi sink (đã có file dữ liệu nhưng sink chưa ghi nhận); sink đã ghi nhận nhưng checkpoint chưa commit. Có kịch bản giết 2–3 lần liên tiếp. Điều kiện chỉ là lúc ra lệnh; container chết sau đó vài chục mili giây nên trạng thái thật có thể đã trôi sang bước kế.
- So với lần chạy chuẩn theo khoá, mọi cột giá trị phải bằng nhau tuyệt đối.

### Kết quả

| Job | Sink | Số batch | Dòng ra | Kịch bản | Lần giết | Trùng lần chuẩn |
|---|---|---|---|---|---|---|
| Làm sạch (khử trùng + watermark) | file | 72 | 11.022 | 6 | 8 | 6 / 6 |
| Job 1 chấm điểm (kho trạng thái) | file | 72 | 12.389 | 5 | 6 | 5 / 5 |
| Job 2 lân cận (nguồn file) | file | 133 | 9.197 | 3 | 3 | 3 / 3 |
| Job 3 dự báo (`foreachBatch`) | file theo `batch_id` | 65 | 232.062 | 5 | 7 | 5 / 5 |

Trạng thái thật lúc container chết (đọc lại từ đĩa sau khi giết):

| Trạng thái lúc chết | Số lần |
|---|---|
| Batch đã chốt offsets, chưa có file dữ liệu mới | 11 |
| Đang ghi sink, có file dữ liệu dở trên đĩa | 5 |
| Giữa hai batch | 6 |
| Sink đã xong batch nhưng checkpoint chưa commit | 2 (job 2 và job 3, mỗi job 1 lần) |

### Hai chỗ không đạt exactly-once

- **Nhánh dead letter (sink Kafka).** Một kịch bản (giết lúc đang ghi batch 35) làm topic `pm25.deadletter` có 510 bản tin thay vì 500, tức 10 bản lặp. Năm kịch bản còn lại không lặp. Đây là rủi ro đã ghi trong dàn ý; tôi chưa sửa (hướng sửa: tầng đọc dead letter tự khử trùng theo partition và offset gốc, hai trường này đã có sẵn trong bản tin).
- **Đọc thẳng thư mục Parquet.** Spark không dọn file của batch dở; nó chỉ không ghi chúng vào nhật ký `_spark_metadata`. Đọc bằng Spark thì đúng. Đọc bằng pandas theo kiểu quét thư mục thì:
  - Job làm sạch: 4–6 file rác, sinh 34–41 khoá lặp.
  - Job 1 và job 2: 1–2 file rác, đều bị cắt cụt (0 byte) nên pandas báo lỗi nếu không bỏ qua.
  - Các script phân tích ở bước 4–6 đọc bằng pandas trên những thư mục chưa từng bị giết nên không bị ảnh hưởng, nhưng sau một sự cố thật thì phải đọc theo nhật ký (hàm `file_da_ghi_nhan` trong `khoi_phuc.py`).

## Giới hạn và việc chưa làm

- **Lưới chỉ đo job làm sạch.** Job 1 (tính toán có trạng thái bằng Python) chắc chắn chậm hơn nhiều nhưng tôi không chạy lưới cho nó; số duy nhất về nó là thời gian batch trong thí nghiệm ba job (trung vị 0,77 giây ở khoảng 670 thông điệp/giây).
- **Một máy.** Docker được cấp 10 CPU và 7,6 GB; Kafka bị giới hạn 2 CPU, bộ phát tải chạy cùng máy. Kết quả nói về xu hướng theo partition và lõi, không phải năng lực cụm. Tôi không kiểm tra Kafka hay bộ phát có phải là nút cổ chai ở mức 4 lõi hay không.
- **Mỗi bậc tải chỉ 10 giây** (khoảng 10 micro-batch), và mỗi cấu hình 3 lần. Đủ để thấy xu hướng, chưa đủ cho khoảng tin cậy.
- **Tải thử là dữ liệu sạch, đúng thứ tự.** Không có bản ghi trễ nên watermark không loại gì; chi phí khử trùng khi có nhiều bản trùng chưa được đo.
- **Trigger cố định 1 giây.** Độ trễ sàn khoảng 0,8 giây là hệ quả của lựa chọn này; không thử trigger ngắn hơn.
- **Khôi phục thử ở chế độ đọc dồn** (dữ liệu nạp sẵn), vì chỉ khi đó hai lần chạy mới so được từng dòng. Chỉ giết Spark, không giết Kafka.
- **Với job 3, chưa lần nào giết trúng lúc file tạm đang ghi dở** (khoảng thời gian đó quá ngắn so với chu kỳ kiểm tra). Trường hợp gần nhất bắt được là file batch đã ghi xong nhưng checkpoint chưa commit; khi chạy lại, batch đó ghi đè và không sinh trùng.
- **Dự báo vẫn ra chậm theo watermark** (10 ngày dữ liệu). Chưa làm nhánh dự báo không chờ lớp 3.
- Chưa chạy TP.HCM.

## Cách chạy lại

```bash
python3 scripts/buoc7/luoi.py                      # 36 lần, khoảng 75 phút
python3 scripts/buoc7/chuoi.py --lap 3             # job 3 đọc 4 file/batch
python3 scripts/buoc7/chuoi.py --lap 3 --ra chuoi_mf64 --max-files-3 64
python3 scripts/buoc7/khoi_phuc.py                 # 19 kịch bản, khoảng 45 phút
python3 scripts/buoc7/tong_hop.py                  # bảng + hình
```

Ba script đầu bỏ qua những lần đã có kết quả; thêm `--lai` để chạy lại từ đầu. Không chạy song song với nhau vì dùng chung topic và CPU.

## File

| File | Nội dung |
|---|---|
| `streaming/producer/phat_tai.py` | Bộ phát tải theo tốc độ thông điệp, có thang tăng dần |
| `streaming/spark/doc_topic.py` | Đọc lại topic kèm timestamp Kafka |
| `scripts/buoc7/luoi.py` | Lưới partition × lõi |
| `scripts/buoc7/chuoi.py` | Ba job đồng thời, đo độ trễ từng chặng |
| `scripts/buoc7/khoi_phuc.py` | Giết và khôi phục bốn job |
| `scripts/buoc7/tong_hop.py` | Gom số đo, vẽ hình |
| `data/buoc7/luoi/*/so_do.json` | Số đo từng lần chạy của lưới (kèm nhật ký tiến độ Spark) |
| `data/buoc7/kp/ket_qua.json` | Kết quả từng kịch bản khôi phục |
| `data/buoc7/tong_hop.json` | Mọi con số trong báo cáo này |
| `hinh/buoc7/` | Ba hình |

Sửa nhỏ ở file cũ: `job_lan_can.py` thêm `--trigger`; `submit.sh` và `docker-compose.yml` nhận thêm biến `SPARK_DRIVER_MEM`, `SPARK_MEM` (mặc định như cũ).
