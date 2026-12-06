# Bước 4 — Phát hiện bất thường

Ngày chạy: 03/12/2026. Nền: Hà Nội 02/2024–04/2025, 23 cảm biến, 118.370 bản ghi theo giờ. Tham số chọn trên 02–09/2024 (validation), kết quả chính trên 10/2024–02/2025 (test).

## Kết luận

1. **Bản streaming cho đúng kết quả của bản batch.** Trên 141.262 giờ-cảm biến, mọi cờ, nhãn lớp 3 và số đếm giống hệt; z-score lệch tối đa 7×10⁻¹⁴. Luồng thử có đảo thứ tự 5%, trễ 1% (tới 48 giờ), trùng 2%, 25 thông điệp hỏng.
2. **Trên tập test, đủ ba lớp bắt được 175/200 sự kiện lỗi** (recall 0,875), precision mức sự kiện 0,69, F1 0,77. Ở mức điểm (giờ-cảm biến): precision 0,87, recall 0,34, F1 0,49.
3. **Lỗi có hình dạng rõ thì bắt tốt, lỗi tinh vi thì kém.** Đứng yên và mất tín hiệu bắt 100% sự kiện, nhảy vọt 95%. Nhiễu lớn 72,5%, trôi dần 70%; ở mức điểm hai loại này chỉ đạt 17% và 9% số giờ.
4. **Phần lớn kết quả đến từ luật.** Chỉ riêng luật đã đạt F1 sự kiện 0,71. Thêm z-score được +0,02, thêm lớp lân cận được +0,04.
5. **Lớp lân cận giảm báo nhầm trong sự kiện diện rộng từ 91 xuống 43 giờ-cảm biến** (2,5% xuống 1,2%), nhưng 8/10 sự kiện diện rộng vẫn có ít nhất một giờ bị báo nhầm, có hay không có lớp này.

## Sản phẩm

| File | Nội dung |
|---|---|
| `scripts/buoc4/chen_loi.py` | chèn lỗi tổng hợp có nhãn, seed 42 |
| `scripts/buoc4/phat_hien_batch.py` | bộ phát hiện bản pandas (chuẩn đối chiếu) và bộ chấm điểm |
| `scripts/buoc4/do_tham_so.py` | dò tham số trên validation, khoá vào `streaming/tham_so_bat_thuong.json` |
| `streaming/spark/phat_hien_online.py`, `job_cham_diem.py` | job 1: lưới giờ + lớp 1 + lớp 2, có trạng thái theo cảm biến |
| `streaming/spark/job_lan_can.py` | job 2: lớp 3 |
| `scripts/buoc4/so_batch_stream.py` | so streaming với batch |
| `scripts/buoc4/danh_gia.py` | P/R/F1; ghi `data/stream_out/b4/danh_gia.json`, `hinh/buoc4/recall_theo_loai.png` |
| `data/inject/` | dữ liệu đã chèn, nhãn sự kiện, nhãn điểm, bảng dò tham số |

## Lỗi tổng hợp đã chèn

Mỗi tập 40 sự kiện mỗi loại (tổng 200 lỗi) và 10 sự kiện diện rộng. Các sự kiện trên cùng cảm biến cách nhau ít nhất 24 giờ; lỗi cảm biến không đặt chồng lên sự kiện diện rộng. Không chèn vào trạm Minh Khai.

| Loại | Cách chèn | Số giờ bị ảnh hưởng (cả hai tập) |
|---|---|---:|
| Nhảy vọt | 1–2 giờ, cộng 60–300 µg/m³ | 121 |
| Đứng yên | 6–24 giờ, giữ giá trị giờ đầu | 1.165 |
| Mất tín hiệu | 3–24 giờ, xoá bản ghi | 980 |
| Trôi dần | 24–72 giờ, lệch tăng tuyến tính tới ±30–120 µg/m³ | 3.601 |
| Nhiễu lớn | 6–24 giờ, nhân với exp(N(0, σ)), σ 0,5–1,0 | 1.086 |
| Diện rộng (mẫu âm) | 8–36 giờ, nhân mọi cảm biến với 1,8–3,0, dốc 3 giờ | 5.674 |

## Thiết kế bộ phát hiện

**Lưới giờ.** Mỗi cảm biến một dòng mỗi giờ; giờ không có giá trị hợp lệ thì để trống, không điền. Sau 72 giờ trống liên tiếp coi như cảm biến đã tắt và ngừng phát dòng cho tới khi có dữ liệu lại.

**Lớp 1, luật**

| Cờ | Luật | Tham số |
|---|---|---|
| `ngoai_khoang` | giờ chỉ có bản ghi âm, cờ 985 hoặc trên 1.000 µg/m³ | từ EDA |
| `mat_tin_hieu` | trống từ 3 giờ liên tiếp | g = 3, từ EDA |
| `dung_yen` | cùng một giá trị 6 giờ liên tiếp (số nguyên) hoặc 4 giờ (số thập phân) | từ EDA |
| `nhay_vot` | chênh với giờ trước từ 80 µg/m³ | D dò trên validation |

**Lớp 2, robust z-score** trên log(1 + PM2.5), công thức `0,6745·(giá trị − median)/max(MAD, sàn)`:

- `z_cao`: so với cùng giờ trong ngày của 14 ngày trước, ngưỡng |z| ≥ 10, sàn MAD 0,2.
- `bien_thien_cao`: z-score của biến thiên theo giờ (hiệu log giữa hai giờ liền nhau) trên cửa sổ 72 giờ, ngưỡng 10, sàn 0,1.

**Lớp 3, đối chiếu lân cận.** Lấy median z của các cảm biến khác trong 25 km (bỏ Minh Khai). Dưới 3 trạm thì `khong_xac_dinh`; median có độ lớn từ 2 và cùng dấu với z của cảm biến thì `dien_rong`; còn lại `cuc_bo`. Cờ theo giá trị (`nhay_vot`, `z_cao`, `bien_thien_cao`) bị bỏ khi lớp 3 nói `dien_rong`; cờ `mat_tin_hieu`, `dung_yen`, `ngoai_khoang` giữ nguyên.

### Khác với dàn ý

- **Thêm z-score của biến thiên theo giờ.** Z-score theo mức gần như không bắt được nhiễu lớn vì PM2.5 tự nhiên đã dao động mạnh; biến thiên giờ-sang-giờ thì ổn định hơn (tự tương quan lag 1 là 0,92). Trên validation nó nâng recall sự kiện của nhiễu lớn từ 22,5% lên 47,5%.
- **Luật nhảy vọt không kiểm tra "quay lại ngay".** Kiểm tra đó cần biết giờ sau, làm cảnh báo chậm thêm một giờ. Hệ quả: lúc một lỗi kết thúc và giá trị trở về bình thường, luật báo thêm một lần.
- **Job 1 ghi Parquet thay vì topic Kafka `pm25.scored`**, job 2 đọc thư mục đó như một luồng. Sink file ghi đúng một lần nên job 2 không phải khử trùng.
- **Đã thử và bỏ:** cờ "lệch so với lân cận" (|z − z lân cận| lớn). Trên validation nó không cải thiện tổng F1 nên không đưa vào.

## Dò tham số (chỉ trên validation)

Tiêu chí: F1 mức điểm + F1 mức sự kiện. Thứ tự: D, rồi lớp 2, rồi lớp 3.

| Tham số | Giá trị thử | Chọn |
|---|---|---|
| D | 80, 100, 130, 150, 200 | 80 |
| Kiểu cửa sổ z | trượt 24 / 72 / 168 giờ; cùng giờ 14 ngày | cùng giờ 14 ngày |
| Ngưỡng z | 5, 7, 10 | 10 |
| Cửa sổ biến thiên | 72, 168 giờ | 72 |
| Sàn MAD biến thiên | 0,05; 0,1 | 0,1 |
| Ngưỡng biến thiên | 6, 8, 10, 15 | 10 |
| R | 10, 15, 25 km | 25 |
| c | 0,5; 1; 1,5; 2; 3 | 2 |

Lưu ý khi đọc bảng:

- D và ngưỡng z đều rơi vào mép lưới thử, nên chưa chắc đã là điểm tốt nhất.
- Dàn ý đề xuất ngưỡng z 2,5–3,5. Trong lần dò sơ bộ (cửa sổ trượt 168 giờ), ngưỡng 3,5 chỉ cho precision 0,67–0,70; ngưỡng phải lên 5–10 mới giữ được precision quanh 0,9. Ở ngưỡng 10, `z_cao` gần như không còn đóng góp.
- Các cấu hình đứng đầu chênh nhau rất ít (tổng F1 1,39 so với 1,38), nên lựa chọn giữa "cùng giờ" và "trượt 168 giờ" không chắc chắn.
- Với R = 10 km, 89% số giờ bị gắn cờ rơi vào `khong_xac_dinh`; R = 15 km là 64%; R = 25 km còn 23%.

## Kết quả

### Theo lớp (đã loại ±6 giờ quanh 21 bước nhảy có sẵn)

| Tập | Mức | Lớp | Precision | Recall | F1 |
|---|---|---|---:|---:|---:|
| Test | sự kiện | chỉ luật | 0,607 | 0,850 | 0,708 |
| Test | sự kiện | luật + z | 0,624 | 0,880 | 0,730 |
| Test | sự kiện | đủ ba lớp | 0,692 | 0,875 | 0,773 |
| Test | điểm | chỉ luật | 0,838 | 0,324 | 0,467 |
| Test | điểm | luật + z | 0,841 | 0,340 | 0,484 |
| Test | điểm | đủ ba lớp | 0,873 | 0,339 | 0,488 |
| Validation | sự kiện | đủ ba lớp | 0,883 | 0,880 | 0,881 |
| Validation | điểm | đủ ba lớp | 0,922 | 0,378 | 0,536 |

Nếu giữ 21 bước nhảy có sẵn trong mẫu âm, kết quả test đủ ba lớp là 0,677 / 0,875 / 0,763 (sự kiện) và 0,861 / 0,338 / 0,485 (điểm).

Test: 48.217 giờ-cảm biến được chấm, 3.523 giờ dương. Một sự kiện tính là bắt được khi có ít nhất một giờ bị gắn cờ từ lúc bắt đầu tới 3 giờ sau khi kết thúc.

### Theo loại lỗi (test, đủ ba lớp)

| Loại | Recall sự kiện | Recall điểm | Cờ bắt được nhiều nhất |
|---|---:|---:|---|
| Đứng yên | 1,000 | 0,785 | `dung_yen` |
| Mất tín hiệu | 1,000 | 0,843 | `mat_tin_hieu` |
| Nhảy vọt | 0,950 | 0,581 | `nhay_vot` 58%, `bien_thien_cao` 23% |
| Nhiễu lớn | 0,725 | 0,175 | `nhay_vot` 16%, `bien_thien_cao` 7% |
| Trôi dần | 0,700 | 0,091 | `dung_yen` 6% (khi trôi âm chạm 0) |

Recall điểm của đứng yên và mất tín hiệu không thể đạt 1 vì luật chỉ gắn cờ từ giờ thứ k (hoặc g). Hình: `hinh/buoc4/recall_theo_loai.png`.

### Báo nhầm ở lớp "luật + z" (test)

227 giờ-cảm biến bị báo nhầm, gồm:

- 91 giờ nằm trong sự kiện diện rộng đã chèn.
- 136 giờ bình thường, trong đó 67 giờ rơi vào 6 giờ ngay sau khi một lỗi đã chèn kết thúc (cú trở về bình thường làm luật nhảy vọt báo lại).
- Gần như toàn bộ đến từ `nhay_vot` (221 giờ); `dung_yen` và `mat_tin_hieu` không báo nhầm giờ nào.

Precision trên test thấp hơn validation chủ yếu vì mùa đông giá trị nền cao hơn, nên cùng một hệ số nhân tạo ra bước nhảy tuyệt đối lớn hơn ngưỡng 80.

### Lớp 3 và sự kiện diện rộng

| | Validation | Test |
|---|---:|---:|
| Giờ-cảm biến báo nhầm trong sự kiện diện rộng, không lớp 3 | 12 / 2.010 | 91 / 3.646 |
| Như trên, có lớp 3 | 4 | 43 |
| Số sự kiện diện rộng có ít nhất một giờ báo nhầm, không / có lớp 3 | 5 / 3 trên 10 | 8 / 8 trên 10 |
| Giờ bị gắn cờ rơi vào `khong_xac_dinh` | 23% | 10% |

Trên test, trong 91 giờ báo nhầm đó lớp 3 xếp 48 giờ là `dien_rong`, 41 giờ là `cuc_bo`, 2 giờ không xác định. Lớp 3 cũng xếp nhầm 39 giờ đứng yên là `dien_rong`, nhưng không ảnh hưởng vì cờ đứng yên không bị lớp 3 bỏ.

### Trên dữ liệu thật chưa gán nhãn

- **21 bước nhảy có sẵn:** cả 21 đều bị gắn cờ. Lớp 3 xếp 18 là cục bộ, 3 là diện rộng (trong đó có đêm giao thừa 10/02/2024 tại trạm 7441).
- **Trạm Minh Khai (hỏng thật):** 2.219 / 8.557 giờ bị gắn cờ (25,9%), chủ yếu `mat_tin_hieu` 2.130 giờ, `nhay_vot` 59, `ngoai_khoang` 25. Các trạm khác: 17,0% (gồm cả lỗi đã chèn và các đoạn thiếu tự nhiên).

## Bản streaming

Chạy trực tiếp: Spark trigger 1 giây, producer phát 60 giờ dữ liệu mỗi giây, watermark job 1 là 72 giờ.

| | Job 1 (chấm điểm) | Job 2 (lân cận) |
|---|---:|---:|
| Số micro-batch | 184 | 33 |
| Dòng vào | 119.726 thông điệp | 143.398 dòng |
| Dòng bị Spark loại vì watermark | 0 | 0 |
| Thời gian mỗi batch có dữ liệu (trung vị) | 661 ms | – |

So với bản batch: 141.262 dòng chung, 0 dòng chỉ có ở batch, 0 khoá lặp, 0 lệch ở mọi cột. Bản streaming có thêm 1.296 dòng "thiếu" sau bản ghi cuối cùng của các cảm biến đã ngừng, vì bản batch dừng lưới ở bản ghi cuối.

**Không chạy được kiểu đọc dồn.** Lần thử đầu nạp sẵn 15 tháng dữ liệu rồi mới chạy Spark: các cảm biến có thời gian hoạt động rất khác nhau nên các partition lệch nhau hàng tháng, Spark loại 57.388 dòng. Đây là vấn đề đã ghi ở bước 3, ở quy mô lớn hơn.

**Độ trễ cảnh báo bằng watermark.** Một giờ chỉ được chốt khi watermark đã qua, nên với watermark 72 giờ cảnh báo ra chậm 72 giờ dữ liệu. Chọn 72 giờ ở đây để không mất bản ghi trễ tới 48 giờ; vận hành thật nên dùng 6 giờ như bước 3 và chấp nhận mất nhóm trễ dài.

## Lỗi của tôi đã sửa trong lúc làm

- Danh sách 21 bước nhảy của bước 1 ghi theo giờ Việt Nam, ban đầu bộ chấm điểm đọc như UTC nên che lệch 7 giờ. Đã sửa; tham số khoá không đổi sau khi dò lại.
- Bảng dò lớp 3 lúc đầu bị trùng tên cột R (bán kính và recall). Đã đổi tên và dò lại.
- Job 1 lúc đầu tính sai giờ về năm 1970 do đơn vị thời gian của cột khác nanô giây. Đã sửa trước khi lấy kết quả.

## Giới hạn

- Lỗi là tổng hợp; lỗi thật có thể khó hơn. Nền "sạch" vẫn có bất thường thật chưa gán nhãn.
- Trôi dần và nhiễu lớn phần lớn bị bỏ sót ở mức điểm. Hướng khả thi là so với dự báo của mô hình ở bước 5–6.
- Lớp 3 tách "diện rộng" với "cục bộ", không tách lỗi cảm biến với nguồn thải cục bộ. TP.HCM không đủ trạm nên lớp 3 luôn trả không xác định; chưa chạy bộ phát hiện trên TP.HCM.
- Sự kiện diện rộng tổng hợp là nhân đều mọi trạm cùng lúc, đơn giản hơn đợt ô nhiễm thật.
- Chỉ một seed chèn lỗi; chưa có khoảng tin cậy.
- Chưa thử giết Spark với hai job này.
- 72 giờ cuối của luồng không được chốt khi luồng dừng.

## Cách chạy lại

```bash
python3 scripts/buoc4/chen_loi.py
python3 scripts/buoc4/do_tham_so.py
```

Sau đó, với Kafka đã chạy và topic vừa tạo lại: khởi động job 1 ở chế độ nền (`docker compose --profile tools run -d --name ds200-live spark spark/job_cham_diem.py --out /data/stream_out/b4 --watermark "72 hours" --trigger "1 second" --max-offsets 50000`), chạy producer với `--input /data/inject/pm25_raw_inj.parquet --city hanoi --start 2024-02-01 --end 2025-05-01 --speed 60` cùng các tham số gây nhiễu, chờ đọc hết rồi `docker stop ds200-live`. Cuối cùng:

```bash
docker compose --profile tools run --rm spark spark/job_lan_can.py --out /data/stream_out/b4
python3 scripts/buoc4/so_batch_stream.py data/stream_out/b4
python3 scripts/buoc4/danh_gia.py data/stream_out/b4
```
