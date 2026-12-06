#!/bin/bash
# Demo một lệnh: phát lại Hà Nội 12/2024–02/2025 qua cả ba job Spark, in cảnh báo ra màn hình.
#
# Dùng:   ./demo.sh            chạy demo (khoảng 3–5 phút)
#         ./demo.sh xem        không chạy lại, chỉ in tổng kết của lần chạy đã lưu
#
# Kết quả ghi vào data/demo/lan_demo/ nên không đè lên lần chạy chính thức ở data/demo/run/.
# Hình hinh/buoc8/demo.png được vẽ lại.
set -e
cd "$(dirname "$0")"

if [ "$1" = "xem" ]; then
  exec python3 scripts/buoc8/demo.py --ra run --chi-tong-ket
fi

if ! docker info >/dev/null 2>&1; then
  echo "Docker chưa chạy. Hãy mở Docker Desktop, chờ nó sẵn sàng rồi chạy lại ./demo.sh"
  exit 1
fi

# demo.py tự bật Kafka, tạo topic, chạy ba job và bộ phát lại
python3 scripts/buoc8/demo.py --speed 20 --ra lan_demo

echo
echo "Tắt Kafka..."
docker compose stop kafka >/dev/null 2>&1 || true
echo "Xong. Kết quả: data/demo/lan_demo/ket_qua.json, hình: hinh/buoc8/demo.png"
