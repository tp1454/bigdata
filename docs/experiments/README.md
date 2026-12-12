# Chương 5 — Log thực nghiệm và kết quả đo

Thư mục này chứa log, dữ liệu thô và kết quả của các thực nghiệm có kiểm soát
cho Chương 5. Nó tách rõ hai loại:

- **Kiểm thử đã tích hợp trong project**: các test/script có sẵn (`make check`,
  `make smoke`, `make test-topics`, `make check-data`).
- **Thực nghiệm cần thực hiện thêm**: các phép đo có mức tải, biến kiểm soát và
  chỉ số đánh giá (E01–E06, E10), chạy trên cùng một phiên bản mã nguồn.

## 1. Môi trường và phiên bản

| Trường | Giá trị |
|---|---|
| Ngày | 2026-12-12 (UTC) |
| Git commit | `b69e15e40bd518ad52eea311801b2d850af8ffcf` (`master`) |
| Host | Intel Core Ultra 7 255H, 16 CPU, 30.8 GiB RAM |
| Docker | 29.10.1 |
| Flink | 4 job Java DataStream, parallelism **6**, 24 task slot |
| Kafka | 3 broker, 13 topic, 6 partition/topic, RF=3 |
| ClickHouse | 2 shard × 2 replica (24.8), batch **10.000 rows**, flush **2 s** |
| Checkpoint | interval 60 s (compose default), timeout 30 min |
| Dữ liệu tải | `loadgen`: crypto 200 trades/message; `rampgen`: ảnh OHLCV tổng hợp |

Chi tiết máy đọc được: `metadata.json`.

## 2. Kiểm thử tích hợp đã có (không phải benchmark)

| ID | Lệnh | Kết quả | Log |
|---|---|---|---|
| T01 | `make test` | 34 pytest pass | `logs/2026-12-12_make_check.log` |
| T02 | `make java-test` | **skip** — host không có `mvn` (test chạy trong image build) | cùng log |
| T03 | `make lint` | pass | cùng log |
| T04 | `make api-test` + `api-typecheck` | 27 Bun test pass, `tsc --noEmit` pass | cùng log |
| T05 | `docker compose config -q` | pass | cùng log |
| T06 | `make test-topics` | 13 topic, 6 partition, message count đọc được | `logs/2026-12-12_make_test-topics.log` |
| T07 | `make check-data` | 14 bảng đọc được, row count + timestamp mới nhất | `logs/2026-12-12_make_check-data.log` |
| T08 | `make smoke` | lần đầu FAIL (không có row mới trong 30 s), retry PASS; sau thực nghiệm PASS | `logs/2026-12-12_make_smoke*.log` |

Lần smoke đầu fail vì các feed live đang im lặng trong đúng cửa sổ 30 s; đây là
hành vi của smoke test (nó đòi row mới), không phải lỗi pipeline. Retry và lần
chạy sau thực nghiệm đều PASS.

## 3. Thực nghiệm bổ sung

### E01 — Kafka ingestion throughput

5 mức tải, mỗi mức 60 s, topic `crypto.trades`, 200 trades/message.
`RATE` là rows/s yêu cầu; throughput đo bằng Kafka offset delta và row count
trong ClickHouse.

| RATE (rows/s) | Kafka msg/s | Kafka rows/s | CH rows | CH rows/s | stored/sent | lag cuối |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0,50 | 100 | 6.000 | 100 | 1,000 | 9 |
| 500 | 2,50 | 500 | 30.000 | 500 | 1,000 | 57 |
| 1.000 | 5,00 | 1.000 | 60.000 | 1.000 | 1,000 | 141 |
| 2.000 | 10,00 | 2.000 | 120.000 | 2.000 | 1,000 | -3 |
| 5.000 | 25,00 | 5.000 | 300.000 | 5.000 | 1,000 | 102 |

Nguồn: `data/e01_ingestion.csv`, log `logs/e01e02_rate_<rate>.log`.
Kết luận: Kafka và ClickHouse theo kịp mức yêu cầu đến 5.000 rows/s (25 msg/s);
không mất bản ghi.

### E02 — Flink processing throughput

Dùng counter thật (`numRecordsIn/Out`) đọc trực tiếp từ TaskManager
(`:9249/metrics`), không dùng Prometheus scrape 15 s để tránh giá trị trễ.

| RATE | source msg/s | parser rows/s | sink rows/s | backpressure | checkpoint | TM CPU | TM RAM |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0,50 | 100 | 100 | 0 % | 9 ms | 19,4 % | 1.533 MiB |
| 500 | 2,50 | 500 | 500 | 0 % | 15 ms | 7,7 % | 1.497 MiB |
| 1.000 | 5,00 | 1.000 | 1.000 | 0 % | 24 ms | 7,8 % | 1.485 MiB |
| 2.000 | 10,00 | 2.000 | 2.000 | 0 % | 16 ms | 20,8 % | 1.471 MiB |
| 5.000 | 25,00 | 5.000 | 5.000 | 0 % | 10 ms | 8,0 % | 1.427 MiB |

Nguồn: `data/e02_flink.csv`, sample 5 s trong `data/e02_samples_rate_*.csv`.
Kết luận: không có backpressure; lag cuối ≤ 141 message (chủ yếu là độ trễ
commit offset tại checkpoint).

### E03 — End-to-end latency

Công thức: `ingested_at` (ClickHouse lúc insert) − `timestamp` (mốc gửi của
loadgen). Với dữ liệu tổng hợp, `timestamp` được loadgen neo theo wall clock và
nhịp gửi, nên dùng làm `t_produced`; **không** áp dụng công thức này cho
timestamp thị trường thật.

| RATE | n | avg (ms) | p50 | p95 | p99 | max |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 6.000 | 402,7 | 400 | 626 | 678 | 713 |
| 500 | 30.000 | 948,1 | 938 | 1.859 | 1.968 | 2.058 |
| 1.000 | 60.000 | 961,0 | 957 | 1.876 | 1.988 | 2.090 |
| 2.000 | 120.000 | 942,1 | 938 | 1.864 | 1.972 | 2.084 |
| 5.000 | 300.000 | 901,2 | 903 | 1.810 | 1.917 | 2.012 |

Nguồn: `data/e03_latency.csv`. p95/p99 bám sát flush interval 2 s của sink;
p50 khoảng 0,9 s ở tải ≥ 500 rows/s.

### E04 — Load ramp

Hai lần chạy nối tiếp trên `equities.prices`:

1. 3.000 → 9.000 rows/s, step 3.000, 20 s/bước. Dừng ở 9.000 vì ngưỡng
   `max-lag` mặc định 200.000 của `rampgen`; stored/sent vẫn = 1,000.
2. 12.000 → 24.000 rows/s, step 3.000, 20 s/bước, `--max-lag 2000000`,
   `--skip-rows 360000` để không lặp key của lần 1.

| Offered | Accepted | Stored | stored/sent | lag cuối (committed) |
|---:|---:|---:|---:|---:|
| 3.000 | 2.999,8 | 2.999,7 | 1,000 | 60.000 |
| 6.000 | 5.999,7 | 5.998,6 | 0,9998 | 107.514 |
| 9.000 | 8.999,5 | 8.999,5 | 1,000 | 287.514 |
| 12.000 | 11.999,0 | 11.999,0 | 1,000 | 240.000 |
| 15.000 | 14.999,3 | 14.999,3 | 1,000 | 0 |
| 18.000 | 17.997,8 | 17.997,8 | 1,000 | 360.000 |
| 21.000 | 20.997,7 | 20.997,7 | 1,000 | 165.057 |
| 24.000 | 23.998,8 | 23.998,8 | 1,000 | 645.054 |

Nguồn: `data/e04_ramp_low.csv`, `data/e04_ramp.csv`, log `logs/e04_*.log`.
Kết luận: **không tìm thấy điểm bão hòa ≤ 24.000 rows/s**; 0 dropped, 0 failed.
Lag dao động 0 → 645k theo chu kỳ checkpoint 60 s, nên **không** dùng lag này
làm backlog thật. Dữ liệu replay là 30 file × 80.000 dòng (2,4 M key duy nhất),
nằm trong cửa sổ TTL 90 ngày.

### E05 — ClickHouse insert performance

Lọc riêng INSERT do sink gửi vào bảng `Distributed` trên node điều phối để
tránh cộng trùng các insert local ở 2 shard (fan-out). Cửa sổ 09:25–09:44 UTC.

| Bảng | Insert | Rows | Rows/insert | avg | p95 | max | RAM tối đa |
|---|---:|---:|---:|---:|---:|---:|---:|
| `crypto_trades` | 183 | 871.797 | 4.764 | 14,8 ms | 30 ms | 95 ms | 5 MiB |
| `equities_prices` | 271 | 3.119.980 | 11.513 | 16,0 ms | 32 ms | 478 ms | 23 MiB |
| **Tổng** | **454** | **3.991.777** | **8.793** | **15,5 ms** | **32 ms** | **478 ms** | **23 MiB** |

Nguồn: `data/e05_inserts.csv`, log `logs/e05_run.log`.

**Lỗi quan sát được**: 76 exception `TOO_MANY_PARTS` (code 252) trên 2 shard,
phát sinh khi job fundamentals replay dữ liệu cũ từ Kafka và một batch 10.000
row trải qua >100 partition tháng (`company_filings`, `corporate_actions`).
Lỗi này không thuộc E01/E04 (dữ liệu mới chỉ vài partition), nhưng cho thấy
batch 10k có thể vượt giới hạn partition khi replay lịch sử dài. Job tự retry
và vẫn chạy; nếu replay sâu hơn cần giảm `CLICKHOUSE_BATCH_SIZE` hoặc partition
theo tháng/năm phù hợp.

### E06 — Query performance

Mỗi query chạy 5 lần (lần đầu = cold, 4 lần sau = warm); thời gian server lấy
từ `system.query_log`.

| Query | cold (ms) | warm p50 (ms) | rows read | bytes read |
|---|---:|---:|---:|---:|
| `single_symbol` (500 row mới nhất) | 21,4 | 17,0 | 49.152 | 481 KB |
| `time_range` (1 ngày, count/avg) | 32,2 | 15,0 | 278.105 | 4,4 MB |
| `minute_avg` (1 symbol, 1 ngày) | 36,6 | 14,0 | 24.576 | 287 KB |
| `multi_symbol` (7 ngày, top 20) | 26,2 | 21,5 | 477.473 | 8,1 MB |
| `indicators_snapshot` (LIMIT 100) | 32,7 | 16,5 | 400 | 46 KB |
| `distributed` (count theo symbol) | 26,3 | 15,5 | 73.728 | 107 KB |
| `local_shard` (count trên shard local) | 9,6 | 8,5 | 32.768 | 49 KB |

Nguồn: `data/e06_query_perf.csv`, log `logs/e06_run.log`.

**Lỗi quan sát được**: view `analytics.equities_indicators` (live window view)
vượt memory limit 2,70 GiB và trả `MEMORY_LIMIT_EXCEEDED` với tập dữ liệu
~3 M row sau E04. Bảng snapshot `equities_indicators_snapshot` trả lời trong
~17 ms. Đây là chất liệu trực tiếp cho mục 5.5.2/5.7.2: view live không phù hợp
với dữ liệu lớn; dashboard nên đọc snapshot.

### E10 — Replay và deduplication

Hai lần gửi giống nhau (cùng symbol `ETHUSDT`, trade_id 1..10.000, rate 500
rows/s trong 20 s), tổng 20.000 bản ghi vật lý.

| Chỉ số | Giá trị |
|---|---:|
| Physical rows | 13.800 |
| Unique keys `(source, symbol, trade_id)` | 10.000 |
| `FINAL` rows | 10.000 |
| Duplicate quan sát được | 3.800 (27,54 %) |

Nguồn: `data/e10_dedup.csv`, log `logs/e10_run.log`.
ReplacingMergeTree đã merge mất 6.200 bản ghi trùng trước khi đếm, nên 27,54 %
là **cận dưới** của tỷ lệ trùng; số bản ghi logic sau dedup đúng 10.000.

## 4. Hình cho báo cáo

Sinh bằng `scripts/report_plots.py`; file SVG/PDF/PNG nằm trong `docs/plots/`.

| Hình | Nội dung |
|---|---|
| `fig10_ingestion_throughput` | Kafka msg/s và ClickHouse rows/s theo mức tải |
| `fig11_flink_throughput` | Throughput Flink (counter thật) + lag cuối |
| `fig12_e2e_latency` | p50/p95/p99/max và mốc flush 2 s |
| `fig13_e04_ramp` | Ramp 3k→24k, offered vs accepted vs stored |
| `fig14_clickhouse_inserts` | Insert duration trung bình/p95, rows/insert |
| `fig15_dedup_replay` | Physical rows vs unique keys vs FINAL |
| `fig16_query_performance` | Query latency warm, kèm rows read |

## 5. Cảnh báo khi đọc số liệu

1. `RATE` là tốc độ **yêu cầu** của load generator, không phải throughput.
   Throughput thật lấy từ Kafka offset delta, Flink counter và ClickHouse count.
2. Với crypto, 1 message = 200 trades. Phải phân biệt **message/s** và **rows/s**.
3. `kafka_consumergroup_lag` là lag theo **committed offset**, chỉ nhảy theo
   checkpoint 60 s; nó không phản ánh backlog xử lý thật. E04 lần đầu dừng ở
   9k chỉ vì ngưỡng lag 200k, dù stored/sent = 1,000. Dùng stored/sent,
   `numRecordsIn/Out` và backpressure để kết luận.
4. E03 dùng timestamp tổng hợp của loadgen làm mốc gửi. Không dùng
   `event timestamp` của dữ liệu thị trường để tính latency.
5. E05 chỉ lấy insert trên node điều phối; nếu cộng `clusterAllReplicas` sẽ
   double-count insert fan-out xuống shard.
6. Dataset ramp là dữ liệu tổng hợp sinh trong `data/stocks_us/1m` (bị gitignore),
   không phải dữ liệu thị trường thật. Nó nằm trong TTL 90 ngày và đủ 2,4 M key
   duy nhất cho ramp 3k→24k.
7. `make check` skip Java test vì host không có Maven; test Java chạy trong
   image build (`flink-jobs/Dockerfile`).
8. CPU/RAM trong E01/E02 là một mẫu `docker stats` giữa mỗi lần chạy, không
   phải time series. TaskManager 6 GiB dùng chung cho cả 4 job.
9. Lag âm (ví dụ -3) là sai số đối chiếu offset của Kafka exporter; đọc là 0.

## 6. Thực nghiệm chưa chạy

| ID | Lý do |
|---|---|
| E07 — parallelism | Cần đổi `FLINK_PARALLELISM`/`TASKMANAGER_SLOTS` và resubmit 4 job cho từng mức 1/2/3; chưa chạy để giữ cấu hình 6 đang tối ưu cho E01–E04 |
| E08 — batch size | Cần đổi `CLICKHOUSE_BATCH_SIZE` + job-reset cho từng mức; số liệu 2k/10k cũ đã có trong `docs/java-sink.md` |
| E09 — fault injection | Cần dừng broker/TaskManager/ClickHouse; sẽ làm gián đoạn stack và cần cửa sổ riêng |
| E11 — recovery | Phụ thuộc E09 |
| E12 — resource đầy đủ | Đã ghi CPU/RAM của TM, Kafka, ClickHouse trong E01; chưa có time series và disk I/O riêng |

Thứ tự đề xuất tiếp theo: E07 (parallelism) → E08 (batch size) → E09/E11
(fault + recovery), mỗi cấu hình chạy ít nhất 60 s với cùng một mức tải.

## 7. Cấu trúc file

```
docs/experiments/
├── README.md                 # file này
├── metadata.json             # commit, host, cấu hình, topology
├── data/                     # CSV kết quả và sample thô
│   ├── e01_ingestion.csv
│   ├── e02_flink.csv
│   ├── e02_samples_rate_*.csv
│   ├── e03_latency.csv
│   ├── e04_ramp_low.csv
│   ├── e04_ramp.csv
│   ├── e05_inserts.csv
│   ├── e06_query_perf.csv
│   └── e10_dedup.csv
└── logs/                     # log của test tích hợp và từng lần chạy
```

## 8. Lệnh tái lập

```bash
make up
.venv/bin/python scripts/experiments.py metadata
docker compose stop yahoo-producer binance-producer coingecko-producer \
  sec-edgar-producer fundamentals-producer insider-producer \
  corporate-actions-producer forex-producer bls-producer treasury-producer \
  commodities-producer index-producer options-producer symbol-catalog-producer \
  institutional-producer binance-ohlcv-producer
.venv/bin/python scripts/experiments.py e01e02e03 --rates 100 500 1000 2000 5000
.venv/bin/python scripts/experiments.py e04 --generate-data \
  --start 3000 --step 3000 --max 24000 --step-seconds 20 --max-lag 200000
.venv/bin/python scripts/experiments.py e04 --start 12000 --step 3000 \
  --max 24000 --step-seconds 20 --skip-rows 360000
.venv/bin/python scripts/experiments.py e06
.venv/bin/python scripts/experiments.py e10
.venv/bin/python scripts/report_plots.py --only \
  ingestion flink latency e04 inserts queries dedup
```

`e05` cần truyền cửa sổ thời gian của lần chạy:

```bash
.venv/bin/python scripts/experiments.py e05 --since-ms <epoch_ms>
```

Sau khi đo, khởi động lại producer và chạy `make smoke` để xác nhận stack
trở lại trạng thái vận hành bình thường.
