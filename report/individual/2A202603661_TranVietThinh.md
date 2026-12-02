# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox và Crash/Replay)

## 1. Thông tin

- **Họ và tên:** Trần Việt Thịnh
- **MSSV:** 2A202603661
- **Lớp:** K5 · L3/L4 · Track 2 (Điền thêm mã lớp cụ thể nếu có)
- **Repo bài nộp:** `https://github.com/ThinhTran-codee/K5-L3L4-Track2-DAY18-TranVietThinh-2A202603661-Data-Pipelines`
- **Commit được nộp:** `43e5fef` (code + log; cập nhật hash mới nhất sau khi commit báo cáo)
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python `3.12.0`, Windows (`win32`), `pytest==8.4.2`, `pluggy==1.7.0`, `iniconfig==2.3.1`, `packaging==26.4`, `colorama==0.4.6`, `pygments==2.21.0`.

---

## 2. Tóm tắt cách làm

Trong Lab 18, mình đã hoàn thiện toàn bộ 5 checkpoint cốt lõi (**CP0 → CP5**, tương ứng **M1–M5**, `TODO 1–7`) trong [`lab/src/template.py`](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN:

1. **Luồng CDC → Outbox → Sink:**
   - **M1 (Delete Visibility):** Đối chiếu đọc snapshot theo kiểu Nightly Batch với đọc Log-based CDC từ WAL (`wal_log`) qua replication slot để thấy rõ sự khác biệt khi có cập nhật nhiều bước và xóa cứng (`hard delete`).
   - **M2 (Transactional Outbox & Keyed Routing):** Ghi đồng thời bảng nghiệp vụ `cod_shipments` và bảng `outbox_events` trong cùng 1 SQLite ACID transaction để tránh lỗi dual-write, sau đó định tuyến sự kiện sang Kafka topic `logix.outbox.event.<aggregatetype>` với key là `aggregateid` để bảo toàn thứ tự theo partition.
   - **M3 (Crash-and-Replay Proof):** Xây dựng consumer theo ngữ nghĩa **at-least-once** (xử lý ghi sink xong cả batch mới commit offset, bỏ qua an toàn bản ghi tombstone `value=None`) và chạy đủ **4 lượt đối chứng** (Golden Merge, Merge Crash/Replay, Append Baseline, Append Crash/Replay) để tách bạch sai lệch do bản chất Append với sai lệch cộng thêm do Replay.
   - **M4 (Replication Slot Hygiene):** Mô phỏng connector bị tạm dừng trong khi nguồn vẫn phát sinh WAL từ bảng ngoài publication (`audit_noise`), quan sát lag vượt ngưỡng cảnh báo, rồi diễn tập 2 hướng phục hồi: **Heartbeat** và **Drop Slot + Reclaim WAL**.
   - **M5 (Schema Evolution `BACKWARD`):** Cài đặt kiểm tra tương thích ngược trên `LocalSchemaRegistry`: cho phép thêm trường mới có `default`, từ chối thêm trường bắt buộc không có `default` hoặc đổi kiểu dữ liệu của trường đã tồn tại.

2. **Giới hạn của môi trường mô phỏng cục bộ:**
   - `SourceDatabase` dùng SQLite in-memory mô phỏng WAL, publication và replication slot; không phản ánh cơ chế WAL segment thực tế trên đĩa, checkpoint/VACUUM hay giới hạn `max_slot_wal_keep_size` của PostgreSQL production.
   - `LocalKafkaBroker` mô phỏng partition bằng MD5 và lưu offset trong bộ nhớ; chưa có cơ chế rebalance consumer group, log compaction thực sự trên broker hay network partition.
   - `LocalSchemaRegistry` chỉ kiểm tra một tập quy tắc `BACKWARD` rút gọn, không thay thế toàn bộ đặc tả Avro/Protobuf trong Confluent Schema Registry.

---

## 3. Kết quả và bằng chứng

- **Code bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Kiểm tra file khóa (`FROZEN`):** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Log kiểm thử Core (10/10 passed):** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Log kiểm thử Edge Cases & FROZEN (18/18 passed):** [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility

- **Commit:** `bbf9fb8` (`feat(m1): implement delete visibility drill comparing batch vs log-based CDC`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` → **2/2 PASSED** ([`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát được:**
  - **Nightly Batch:** Trả về 9 vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`). `batch_saw_delete = False` (không thấy `LX-DEL-001` đã bị xóa cứng) và `batch_saw_intermediate_failed = False` (chỉ thấy trạng thái cuối `COD_COLLECTED` của `LX-HOP-001`, mất trạng thái trung gian `DELIVERY_FAILED`).
  - **Log-based CDC:** Đọc từ WAL qua slot `logix_m1_slot` thu được đúng 1 sự kiện xóa (`op="d"`, `lsn=14`, `before.shipment_id="LX-DEL-001"`, `after=None`), 1 bản ghi **tombstone** (`key="LX-DEL-001"`, `value=None`), và đầy đủ chuỗi trạng thái của `LX-HOP-001`: `["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`.

### M2 — Transactional Outbox

- **Commit:** `b5a6bc8` (`feat(m2): implement atomic transactional outbox and keyed event router`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` → **3/3 PASSED** ([`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát được:**
  - Khi `fail_after_order=False`: cả bảng `cod_shipments` và `outbox_events` đều có 1 bản ghi khớp `aggregateid = "LX-OBX-01"`, hàm trả về `True`.
  - Khi `fail_after_order=True`: `RuntimeError` được ném ra giữa giao dịch khiến `with db.transaction():` tự động `ROLLBACK`; cả 2 bảng đều rỗng (`0` dòng), triệt tiêu lỗi dual-write.
  - `route_outbox_event`: định tuyến đúng topic `logix.outbox.event.Shipment`, key `"LX-KEY-99"`, headers `{"event_id": ..., "event_type": ...}`, parse JSON payload thành dict và đưa toàn bộ 3 sự kiện của cùng `shipment_id` vào đúng 1 partition duy nhất.

### M3 — Crash-and-Replay Proof

- **Commit:** `7291ba3` (`feat(m3): implement at-least-once consumer and 4-run crash-and-replay proof`)
- **Lệnh kiểm tra:**
  - `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` → **2/2 PASSED** ([`pytest-core.txt`](../../lab/results/pytest-core.txt))
  - `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` → **5/5 PASSED** ([`pytest-edge.txt`](../../lab/results/pytest-edge.txt))
- **Bảng đối chứng 4 lượt chạy (`crash_after_n=4` trên `logix_cod_events.jsonl`):**

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 | Nhận xét |
|---|---:|---:|---|---|
| 1. Golden Run (Merge, không crash) | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Mốc chuẩn (6 tạo mới trừ 1 đơn xóa `LX-2003`) |
| 2. Merge Crash & Replay | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Khớp 100% Golden (`merge_matches_golden = True`) |
| 3. Append Baseline (không crash) | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Lệch sẵn so với Merge vì append mọi bản ghi `c`/`u` và bỏ qua `d` |
| 4. Append Crash & Replay | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | Tăng thêm đúng `4` dòng (`replay_extra_rows = 4`, `+3,050,000 VND`) do replay |

- **Giải thích:** Nhờ Merge Sink dùng `ON CONFLICT(shipment_id)` kết hợp monotonic LSN guard và delete watermark (`_delete_lsn`), khi consumer crash trước khi commit offset và đọc lại từ đầu, dữ liệu đích vẫn hoàn toàn bất biến và khớp SHA-256 với Golden Run. Ngược lại, đối chứng Append Baseline vs. Append Crash/Replay cho thấy Append vốn đã phình từ `5` lên `12` dòng do lưu cả các lần update/delete, và khi có crash/replay sau 4 thông điệp thì bị nhân đôi thêm đúng `4` dòng lên `16` dòng.

### M4 — Replication Slot Hygiene

- **Commit:** `19c0dfb` (`feat(m4): implement replication slot hygiene drill with heartbeat and WAL reclaim`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` → **1/1 PASSED** ([`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát được:**
  - Sau khi `pause_connector("logix_cod_slot")` và ghi 12 sự kiện nhiễu (`4096` byte/event) vào bảng ngoài publication: `lag_while_paused_bytes = 50,918` bytes (`> 32,768` bytes → `alert_triggered = True`).
  - Phục hồi bằng **Heartbeat** (`resume_connector` → `emit_heartbeat`): `confirmed_flush_lsn` tiến qua các bản ghi WAL nhiễu, đưa `lag_after_heartbeat_bytes = 0`.
  - Phục hồi dài hạn bằng **Drop Slot + Reclaim WAL** (`drop_replication_slot` → `reclaim_wal`): giải phóng toàn bộ WAL bị giữ, `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Commit:** `08b46f1` (`feat(m5): implement BACKWARD schema evolution compatibility check`)
- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` → **2/2 PASSED** ([`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát được:**
  - `v1_baseline`: đăng ký thành công (`compatible=True`, `registered_version=1`).
  - `v2_additive_with_default`: thêm `cod_fee_vnd` (`required=False`, `default=0`) → chấp nhận (`compatible=True`, `registered_version=2`, `breaking_fields=[]`).
  - `v3_breaking_required_no_default`: thêm `customs_clearance_code` (`required=True`, không có `default`) → từ chối (`compatible=False`, `registered_version=None`, `breaking_fields=["customs_clearance_code"]`).
  - `v4_breaking_type_change`: đổi `cod_amount_vnd` từ `int` sang `string` → từ chối (`compatible=False`, `registered_version=None`, `breaking_fields=["cod_amount_vnd"]`).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Bỏ qua không chạy cụm Docker/dbt (chỉ tập trung hoàn thiện 5 milestone cốt lõi M1–M5 theo phạm vi bài).

---

## 4. Quyết định kỹ thuật

- **Quyết định chọn phân tích:** Đặt bước `commit_offset` **sau khi** hoàn tất xử lý toàn bộ batch vào sink (ngữ nghĩa **at-least-once**) thay vì commit offset ngay khi vừa đọc tin nhắn (**at-most-once**), đồng thời xử lý riêng bản ghi tombstone (`msg.value is None`) trước khi đọc payload.
- **Đầu vào / Đầu ra:** Đầu vào là luồng sự kiện CDC có thể chứa `op="d"`, `value=None` (tombstone) và bản ghi trùng lặp LSN; đầu ra là bảng đích `cod_settlement` nhất quán về số dòng, tổng COD và mã băm SHA-256 ngay cả khi consumer crash giữa chừng.
- **Đánh đổi (Trade-off):** At-least-once chấp nhận chi phí xử lý lặp lại một số bản ghi khi crash/replay, nhưng đổi lại **không bao giờ mất dữ liệu** nếu sink có tính idempotent (Merge/Upsert kèm LSN guard). Trong production thực tế (Kafka + Debezium + ClickHouse/Postgres/Iceberg), vẫn cần lưu ý thêm về chi phí compaction, kích thước batch commit và chiến lược dead-letter queue (DLQ) cho message lỗi định dạng — những yếu tố chưa xuất hiện trong engine mô phỏng cục bộ.

---

## 5. Khó khăn và cách xử lý

- **Tách lỗi Tombstone trong consumer & M1:** Bản ghi tombstone có `value = None` nên nếu truy cập trực tiếp `msg.value["op"]` hoặc `evt["value"]["op"]` sẽ gây `TypeError`. Cách xử lý: luôn kiểm tra `isinstance(..., dict)` (ở M1) và kiểm tra `if msg.value is None:` (ở M3) trước khi đọc các trường bên trong, vẫn tăng biến đếm `processed` và cập nhật `max_offset_by_partition` để không bị kẹt offset.
- **Tách ảnh hưởng của Append và Replay ở M3:** Nếu chỉ so sánh Append Crash/Replay (16 dòng) với Golden Merge (5 dòng) sẽ dễ quy nhầm toàn bộ 11 dòng dư cho replay. Cách xử lý: bổ sung lượt đối chứng thứ 3 (**Append Baseline**, không crash = 12 dòng) để chứng minh rõ 7 dòng dư đến từ bản chất append-only và đúng 4 dòng dư (`replay_extra_rows = 4`) đến từ crash/replay.
- **Quản lý commit theo từng milestone:** Thực hiện kiểm tra `python lab/tools/check_frozen.py` và chạy `pytest` riêng cho từng milestone (`-k m1` .. `-k m5`) rồi commit từng bước trước khi chạy full suite và xuất log cuối cùng.

---

## 6. Tự đánh giá và sử dụng AI

### Đối chiếu Rubric (`docs/RUBRIC.md`)

| Tiêu chí | Điểm tối đa | Tự đánh giá | Trạng thái |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15 | Đạt (2/2 test M1 passed) |
| CP2 / M2 — Transactional Outbox | 20 | 20 | Đạt (3/3 test M2 passed) |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35 | Đạt (2/2 autograder + 5/5 edge passed) |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15 | Đạt (1/1 test M4 passed) |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | 15 | Đạt (2/2 test M5 passed) |
| **Tổng** | **100** | **100** | Đủ điều kiện đạt (≥ 75 & đạt M3, `FROZEN OK`) |

### Phần sử dụng AI 

- **Công cụ AI đã dùng:** Antigravity
- **Mục đích sử dụng:** Tóm tắt những việc cần làm trong bài lab, hướng dẫn làm bài lab 
- **Cách tự kiểm chứng:** Tự chạy các câu lệnh để kiểm chứng kết quả

---

## 7. Tài liệu tham khảo

- Tài liệu đề bài và hướng dẫn cục bộ trong repo: `README.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`.
- Không sử dụng thêm nguồn code hay dữ liệu bên ngoài nào khác.
