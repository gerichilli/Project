# DS200 – Pipeline streaming phát hiện bất thường và dự báo PM2.5

Đồ án môn DS200 (Big Data Analytics). Hệ thống nhận số đo bụi mịn PM2.5 theo giờ của Hà Nội và TP.HCM (nguồn OpenAQ), xử lý liên tục bằng Kafka và Spark Structured Streaming để:

1. làm sạch luồng dữ liệu (bản ghi tới trễ, lộn thứ tự, gửi trùng, sai định dạng);
2. phát hiện lỗi cảm biến bằng ba lớp (luật, z-score bền vững, đối chiếu trạm lân cận);
3. dự báo PM2.5 sau 1, 6 và 24 giờ bằng LightGBM.

Toàn bộ chạy bằng Docker trên một máy.

## Xem nhanh

| Muốn | Mở |
|---|---|
| Xem kết quả từng bước, có bảng và hình | `DO-AN-DS200.ipynb` (Run All, không cần Docker) |
| Chạy demo trực tiếp | `./demo.sh` (cần Docker, khoảng 3–5 phút) |
| Đọc báo cáo | `BAO-CAO.md` hoặc `BAO-CAO.docx` |
| Đọc ghi chép chi tiết từng bước | `docs/BUOC-0…` đến `docs/BUOC-8…` |

## Kiến trúc

```
Bộ phát lại ──► Kafka ──► Job 1 ──► Job 2 ──► Job 3 ──► Parquet
(gây trễ,      pm25.raw   lưới giờ,  đối chiếu  dự báo    cảnh báo,
 đảo, trùng)              luật,      trạm lân   +1, +6,   dự báo
                          z-score    cận        +24 giờ
```

Giữa các job là thư mục Parquet. Mọi phép tính dùng giờ đo (event time) và watermark.

## Cấu trúc thư mục

```
streaming/                 HỆ THỐNG chạy trong Docker
  producer/replay.py         bộ phát lại: đọc dữ liệu lịch sử, gửi vào Kafka, cố ý gây nhiễu
  producer/phat_tai.py       bộ tạo tải cho thí nghiệm hiệu năng
  spark/job_lam_sach.py      job làm sạch và khử trùng (thí nghiệm watermark, bước 3)
  spark/job_cham_diem.py     job 1: lưới giờ + lớp 1 (luật) + lớp 2 (z-score)
  spark/job_lan_can.py       job 2: lớp 3 (đối chiếu trạm lân cận)
  spark/job_du_bao.py        job 3: dự báo trong luồng
  spark/phat_hien_online.py  lõi phát hiện bất thường, xử lý từng giờ một
  spark/job_toi_thieu.py     job tối thiểu của bước 2 (Kafka → Parquet), để kiểm tra hạ tầng
  dac_trung.py               hàm tạo đặc trưng, dùng chung cho lúc học và lúc chạy trong luồng
  tham_so_bat_thuong.json    tham số phát hiện bất thường đã khoá
  tools/                     script đối chiếu đầu ra với đáp án

scripts/                   PHÂN TÍCH VÀ THÍ NGHIỆM chạy trên máy
  buoc0/                     khảo sát trạm đo trên OpenAQ
  buoc1/                     gom dữ liệu, dựng lưới giờ, phân tích khám phá (EDA)
  buoc4/                     chèn lỗi có nhãn, dò tham số, chấm điểm phát hiện bất thường
  buoc5/                     huấn luyện và đánh giá dự báo ngoại tuyến
  buoc6/                     so dự báo trong luồng với ngoại tuyến
  buoc7/                     thông lượng, độ trễ, khôi phục sau sự cố
  buoc8/demo.py              kịch bản demo

data/                      dữ liệu và kết quả (bronze, silver, stream_out, forecast, demo…)
models/                    mô hình LightGBM đã huấn luyện
hinh/                      hình vẽ của từng bước
docs/                      ghi chép chi tiết từng bước và dàn ý
TLTK/                      tài liệu tham khảo
docker-compose.yml         Kafka 3.9 (KRaft) + Spark 3.5.3 + bộ phát lại
```

## Cài đặt

Cần Docker Desktop và Python 3.10 trở lên.

```bash
pip install -r requirements.txt
```

Thư viện của các job Spark và bộ phát lại được cài trong ảnh Docker (xem `streaming/*/Dockerfile`), không cần cài trên máy.

## Chạy demo

```bash
./demo.sh
```

Lệnh này bật Kafka, tạo topic, chạy ba job Spark và bộ phát lại, rồi in ra màn hình các cảnh báo quanh đợt ô nhiễm thật 17–20/01/2025 cùng ba lỗi cảm biến được chèn vào. Kết quả ghi ở `data/demo/lan_demo/`, không đè lên lần chạy chính thức ở `data/demo/run/`.

Nếu không có Docker, xem lại kết quả đã lưu:

```bash
./demo.sh xem
```

## Chạy lại từng bước

Các lệnh chạy từ thư mục gốc của project. Chi tiết và kết quả mong đợi nằm trong file `docs/BUOC-…` tương ứng.

| Bước | Lệnh | Cần Docker | Thời gian |
|---|---|---|---|
| 1. Dữ liệu và EDA | `python3 scripts/buoc1/chuan_hoa.py && python3 scripts/buoc1/eda.py` | không | 1 phút |
| 3. Làm sạch, watermark | xem `docs/BUOC-3-LAM-SACH-WATERMARK.md` | có | 10 phút |
| 4. Phát hiện bất thường | `python3 scripts/buoc4/chen_loi.py && python3 scripts/buoc4/do_tham_so.py` | phần streaming: có | 5 phút |
| 5. Dự báo ngoại tuyến | `python3 scripts/buoc5/chuan_bi.py && python3 scripts/buoc5/du_bao.py` | không | 3 phút |
| 6. Dự báo trong luồng | `bash scripts/buoc6/chay.sh b6` | có | 5 phút |
| 7. Thực nghiệm hệ thống | `python3 scripts/buoc7/luoi.py`, `khoi_phuc.py`, `tong_hop.py` | có | 2 giờ |
| 8. Demo | `./demo.sh` | có | 3–5 phút |

Bước 0 (tải dữ liệu từ OpenAQ) cần API key đặt trong file `.env` dạng `OPENAQ_API_KEY=...`. Dữ liệu đã tải sẵn trong `data/openaq_raw/` nên không cần chạy lại bước này.

## Kết quả chính

| Câu hỏi | Kết quả |
|---|---|
| Luồng có đúng khi dữ liệu trễ, trùng? | Watermark 6 giờ: mất 0,77% bản ghi, không khoá lặp, khớp mô phỏng độc lập |
| Khôi phục sau sự cố? | 19/19 kịch bản giết đột ngột cho đầu ra trùng lần chạy chuẩn |
| Bắt lỗi cảm biến? | Mức sự kiện: precision 0,69, recall 0,875, F1 0,77 |
| Lớp lân cận có giảm báo nhầm? | Giờ báo nhầm trong sự kiện diện rộng giảm từ 91 xuống 43 |
| Dự báo có hơn persistence? | Sai số RMSE giảm 6,5–23,7% tuỳ mốc và thành phố |
| Tốc độ xử lý? | 102 nghìn tin/giây với 1 lõi, 267 nghìn với 4 lõi và 4 partition |

## Hạn chế đã biết

- Thời gian chờ bản ghi trễ đặt dài (72 giờ ở job 1, 7 ngày ở job 2) nên cảnh báo và dự báo ra chậm.
- Lỗi dùng để chấm điểm là lỗi tự chèn, một bộ số ngẫu nhiên.
- Lớp lân cận chỉ chạy được ở Hà Nội; chưa dùng dữ liệu thời tiết.
- Mọi phép đo hiệu năng làm trên một máy.
- Nhánh ghi tin hỏng ra Kafka có thể ghi lặp sau khi job bị giết.
- Job 3 cần chạy với `--max-files 64` khi phát lại nhanh; `scripts/buoc7/luoi.py` và `chuoi.py` không báo lỗi khi thiếu đầu vào.
