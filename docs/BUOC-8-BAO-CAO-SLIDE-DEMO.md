# Bước 8. Báo cáo, slide, demo

Làm ngày 05/12/2026.

## Sản phẩm

| Sản phẩm | Ở đâu |
|---|---|
| Báo cáo cuối kỳ, 8 chương + tóm tắt + TLTK + phụ lục | `BAO-CAO.md` (nguồn), `BAO-CAO.docx` (xuất bằng pandoc, 7 hình, 20 bảng) |
| Slide, 14 trang | https://claude.ai/artifact/ASe8XPKp8P5v2yUKiZ86xm (tải được .pptx / PDF từ trang đó) |
| Demo | `scripts/buoc8/demo.py`, kết quả `data/demo/run/ket_qua.json`, hình `hinh/buoc8/demo.png` |

Xuất lại file Word sau khi sửa báo cáo: `pandoc BAO-CAO.md -o BAO-CAO.docx --toc --toc-depth=2` (chạy trong thư mục Project).

## Demo

Chạy: `docker compose up -d kafka` rồi `python3 scripts/buoc8/demo.py --speed 20` (khoảng 3 phút). Chỉ vẽ lại hình và tổng kết từ lần chạy trước: thêm `--chi-tong-ket`.

Script phát lại Hà Nội 10/12/2024–07/02/2025 (18.121 thông điệp hợp lệ + 25 bản tin hỏng, 16 cảm biến, đảo 5% / trễ 1% / trùng 2%) qua cả ba job chạy đồng thời và in cảnh báo khi job 2 chốt. Ba lỗi được chèn ở thời điểm cố định, chọn trước khi chạy (`data/demo/nhan.json`).

| Ca | Nội dung | Kết quả |
|---|---|---|
| A | Đợt ô nhiễm thật 17–20/01/2025, không sửa (trung vị thành phố tới 147,9 µg/m³) | 1.181 giờ-cảm biến; giờ duy nhất có giá trị hợp lệ bị gắn cờ là bước nhảy thật ở Vân Hà 00:00 ngày 20/01 (z lân cận 2,60, 6 trạm): xếp diện rộng, không báo |
| B | Gai +250 trong 1 giờ, Đại sứ quán, 13:00 ngày 13/01 | Báo cục bộ (z lân cận −0,60, 8 trạm); báo thêm 1 giờ khi giá trị trở về |
| C | Gai +250 trong 1 giờ, Đào Duy Từ, 23:00 ngày 19/01, giữa đỉnh | Báo cục bộ (z lân cận 1,72, 9 trạm); báo thêm 1 giờ sau |
| D | Đứng yên 12 giờ, An Khánh, từ 07:00 ngày 22/01 | Báo 9 / 12 giờ, từ giờ thứ 4 |

(Giờ Việt Nam.) Đầu ra: 14.746 dòng ở kho final, 29.352 dự báo, không khoá lặp. Dự báo tại Đại sứ quán 10–25/01, RMSE mô hình `mang_tram` / persistence: +1h 24,15 / 28,32; +6h 39,04 / 47,86; +24h 41,29 / 48,45.

## Phần chưa làm, chưa kiểm chứng

- **Bìa báo cáo và bìa slide còn để trống** họ tên, MSSV, tên giảng viên (`[Họ tên – MSSV]`, `[tên giảng viên]`).
- **Slide chưa được xem lại bằng mắt sau khi publish.** Bố cục tính theo kích thước khung; cần mở link kiểm tra tràn chữ trước khi trình bày.
- **File Word chưa mở xem định dạng.** Chỉ kiểm bằng script: đủ 7 hình, 20 bảng. Chưa có trang bìa theo mẫu của trường, chưa đánh số hình/bảng.
- **Chương 2** chỉ trích ý chính: A01–A04, C04, D01 đã đọc toàn văn, các bài còn lại mới đọc tóm tắt. C06 và D02 là preprint.
- **Demo là một lần chạy minh hoạ với ba lỗi chọn tay**, không phải đánh giá. Ca C qua được vì z lân cận lúc đó 1,72 < 2; nếu cả thành phố tăng mạnh hơn thì gai này sẽ bị xếp diện rộng.
- Trong cửa sổ 10–25/01 còn 8 giờ báo cục bộ ở dữ liệu thật chưa có nhãn; ca B trùng ngày với một bước nhảy thật ở cùng trạm sáng 13/01.
- Trong demo, cảnh báo ra chậm 10 ngày dữ liệu so với lúc đo (watermark 72 giờ + 7 ngày). Hạn chế này của hệ thống chưa sửa.
- Chưa có demo cho TP.HCM (không đủ trạm lân cận). Chưa quay video demo.
