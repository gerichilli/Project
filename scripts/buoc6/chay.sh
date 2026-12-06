#!/bin/bash
# Bước 6: chạy cả chuỗi trên dữ liệu SẠCH Hà Nội 02/2024–04/2025 (vẫn có nhiễu đường truyền: đảo thứ tự, trễ, trùng, bản tin hỏng).
#   Kafka → job 1 (lưới giờ + lớp 1, 2; chạy trực tiếp) → job 2 (lớp 3) → job 3 (dự báo, hai mô hình).
# Dùng: bash scripts/buoc6/chay.sh [thư_mục_ra, mặc định b6]
set -e; cd "$(dirname "$0")/../.."; R=${1:-b6}; O=/data/stream_out/$R
rm -rf data/stream_out/$R; mkdir -p data/stream_out/$R
docker compose up -d kafka; docker compose --profile tools run --rm init-topics
docker rm -f ds200-live 2>/dev/null || true
docker compose --profile tools run -d --name ds200-live spark spark/job_cham_diem.py --out $O --watermark "72 hours" --trigger "1 second" --max-offsets 50000
docker compose --profile tools run --rm producer producer/replay.py --input /data/bronze/pm25_raw.parquet --city hanoi --start 2024-02-01 --end 2025-05-01 \
  --speed 60 --p-reorder 0.05 --reorder-max 3 --p-late 0.01 --late-max 48 --p-dup 0.02 --dup-max 6 --n-bad 25 --seed 42 --manifest $O/manifest.parquet
# chờ job 1 đọc hết: tổng số dòng đã đọc bằng số thông điệp producer đã gửi, rồi chờ thêm 15 giây cho batch cuối ghi xong
python3 - "$R" <<'P'
import json, sys, time
d = f"data/stream_out/{sys.argv[1]}"; m = json.load(open(f"{d}/manifest.json")); can = m["thong_diep_hop_le_da_gui"] + m["thong_diep_hong"]; t0 = time.time()
while time.time() - t0 < 900:
    try: n = sum(json.loads(l)["numInputRows"] for l in open(f"{d}/progress_job1.jsonl"))
    except FileNotFoundError: n = 0
    if n >= can: print("job 1 đã đọc", n, "/", can); time.sleep(15); break
    time.sleep(5)
else: sys.exit("job 1 chưa đọc xong sau 15 phút")
P
docker stop ds200-live; docker rm ds200-live
docker compose --profile tools run --rm spark spark/job_lan_can.py --out $O
docker compose --profile tools run --rm spark spark/job_du_bao.py --out $O
docker compose stop kafka
