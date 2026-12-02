# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- **Họ và tên:** Mai Lê Bá Vương
- **MSSV:** 2A202603872
- **Lớp:** L3B
- **Repo bài nộp:** https://github.com/bavuong2005/K5-L3L4-Track2-DAY18-MaiLeBaVuong-2A202603872-Data-Pipelines
- **Commit được nộp:** `6a1dcec` (`feat(lab18): complete M1-M5, test logs and individual report`)
- **Python, hệ điều hành và phiên bản dependency thực tế:** Python 3.11.9, Windows (win32), pytest 8.4.2

---

## 2. Tóm tắt cách làm

Trong Lab 18, tôi hoàn thiện 7 hàm TODO trong [template.py](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN nhằm triển khai và kiểm chứng toàn bộ luồng **OLTP (WAL + Replication Slot) → Transactional Outbox & Event Router → Partitioned Broker → Analytical Sink (Merge vs. Append) → Schema Registry (`BACKWARD`)**:

- **CP0:** Tạo `.venv` với Python 3.11.9, cài `pytest==8.4.2`, xác nhận `check_frozen.py` báo `FROZEN OK: 17/17 protected files match.`, chạy smoke test và đổi tên báo cáo cá nhân.
- **CP1 (M1 — Delete Visibility):** Đối chiếu nightly batch polling với log-based CDC trên 10 vận đơn seed sau khi cập nhật nhiều trạng thái và xóa cứng 1 vận đơn.
- **CP2 (M2 — Transactional Outbox):** Ghi đồng thời bảng `cod_shipments` và `outbox_events` trong cùng một ACID transaction (`with db.transaction():`) để tránh dual write, kết hợp định tuyến sự kiện theo `aggregatetype` và đặt Kafka key bằng `aggregateid`.
- **CP3 (M3 — Crash-and-Replay Proof):** Cài đặt consumer at-least-once (ghi sink trước khi commit offset, bỏ qua an toàn bản ghi tombstone `value=None`) và chạy **4 lượt đối chứng** (Merge không crash, Merge có crash/replay, Append không crash, Append có crash/replay) để tách riêng ảnh hưởng của kiểu sink khỏi ảnh hưởng tăng thêm do replay.
- **CP4 (M4 — Replication Slot Hygiene):** Mô phỏng connector dừng nhưng chưa xóa slot khiến WAL giữ lại phình vượt ngưỡng cảnh báo, sau đó kiểm chứng hai hướng xử lý: Heartbeat và Drop Slot + Reclaim WAL.
- **CP5 (M5 — Schema Evolution BACKWARD):** Cài đặt bộ kiểm tra tương thích ngược đơn giản hóa cho `LocalSchemaRegistry`.

**Giới hạn mô phỏng:** Toàn bộ engine trong `lab/src/pipeline_engine.py` sử dụng SQLite in-memory để mô phỏng PostgreSQL WAL, replication slot, Kafka broker và Schema Registry. Đây là mô hình giảng dạy cục bộ (zero-key, không cần Docker/cloud), không thay thế việc vận hành cụm PostgreSQL/Debezium/Kafka/Schema Registry thật ngoài production (nơi phát sinh thêm các yếu tố như network partition, rebalancing, compaction, Avro/Protobuf wire format đầy đủ, hay `max_slot_wal_keep_size` thực tế).

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [lab/src/template.py](../../lab/src/template.py)
- **Log kiểm thử Core (10/10 PASSED):** [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt)
- **Log kiểm thử Edge Cases & FROZEN (18/18 PASSED):** [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt)
- **Kiểm tra toàn vẹn FROZEN:** `.venv\Scripts\python.exe lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`
- **Kiểm tra phạm vi nội dung:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_content_scope.py -q` → `5 passed in 0.07s`

### M1 — Delete Visibility

- **Hàm triển khai:** `run_delete_visibility_drill` trong [lab/src/template.py](../../lab/src/template.py).
- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -v` → **2/2 PASSED** (xem tổng hợp tại [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi quan sát được:**
  - **Nightly Batch (`extract_nightly_batch`):** Chỉ trả về 9 vận đơn còn tồn tại; `batch_saw_delete = False` (hoàn toàn không thấy `LX-DEL-001` đã bị xóa cứng) và `batch_saw_intermediate_failed = False` (với `LX-HOP-001`, batch chỉ thấy trạng thái cuối `COD_COLLECTED`, mất trạng thái trung gian `DELIVERY_FAILED`).
  - **Log-based CDC (`read_cdc_events` với `include_tombstones=True`):** Bắt đủ toàn bộ chuỗi trạng thái `cdc_hop_statuses = ["CREATED", "IN_TRANSIT", "DELIVERY_FAILED", "COD_COLLECTED"]`, 1 sự kiện xóa `op="d"` (`lsn=14`, `after=None`, `before["shipment_id"]="LX-DEL-001"`) và 1 bản ghi tombstone `{"key": "LX-DEL-001", "value": None}`. Khi lọc sự kiện cần kiểm tra `isinstance(e["value"], dict)` trước để tránh lỗi trên bản ghi tombstone.

### M2 — Transactional Outbox

- **Hàm triển khai:** `write_order_and_outbox_atomic` và `route_outbox_event` trong [lab/src/template.py](../../lab/src/template.py).
- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m2 -v` → **3/3 PASSED** (xem [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi quan sát được:**
  - Khi `fail_after_order=False`: cả hai bảng `cod_shipments` và `outbox_events` đều có 1 bản ghi (`committed=True`, `aggregateid="LX-OBX-01"`).
  - Khi `fail_after_order=True`: ngoại lệ `RuntimeError` được ném bên trong `with db.transaction():`, SQLite rollback nguyên tử khiến cả hai bảng đều có `0` bản ghi — triệt tiêu hoàn toàn lỗi dual write / dữ liệu mồ côi.
  - `route_outbox_event` định tuyến đúng tới topic `logix.outbox.event.Shipment`, đặt `key = aggregateid` (`LX-KEY-99`) nên 3 thông điệp liên tiếp (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) rơi vào đúng cùng 1 partition, giữ nguyên thứ tự FIFO và gắn đủ headers `event_id`, `event_type`.

### M3 — Crash-and-Replay Proof

- **Hàm triển khai:** `consume_batch_with_sink` và `run_crash_and_replay_proof` trong [lab/src/template.py](../../lab/src/template.py).
- **Lệnh kiểm tra:**
  - `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m3 -v` → **2/2 PASSED** ([pytest-core.txt](../../lab/results/pytest-core.txt)).
  - `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py --basetemp=.pytest_cache/tmp -q` → **18/18 PASSED** ([pytest-edge.txt](../../lab/results/pytest-edge.txt)), bao gồm cả kiểm thử tombstone-only batch, crash tại `crash_after_n=2` và `8`, và đối chứng append baseline.
- **Kết quả 4 lượt đối chứng (`crash_after_n=4` trên `logix_cod_events.jsonl`):**

| Lượt đối chứng | Số dòng (`count`) | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Golden (Merge, không crash) | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 2. Merge + Crash & Replay (`n=4`) | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| 3. Append Baseline (không crash) | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| 4. Append + Crash & Replay (`n=4`) | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- **Giải thích và tách bạch nguyên nhân sai số:**
  - **Merge Sink sau crash/replay khớp 100% Golden** (`merge_matches_golden=True`: 5 dòng, 2.650.000 VND, cùng SHA-256) vì `upsert_shipment` mang tính idempotent với LSN guard (`excluded.last_lsn >= cod_settlement.last_lsn`) và `delete_shipment` lưu delete watermark để bản ghi cũ khi replay không làm sống lại vận đơn `LX-2003` đã bị xóa.
  - **Append Baseline (không crash)** đã có `12` dòng và tổng `7.850.000` VND (lệch so với `5` dòng của Merge) do bản chất append lưu mọi bản ghi `c`/`u` (kể cả cập nhật và bản ghi duplicate retry `LX-2002` ở `lsn=109`) và không xóa được `LX-2003`.
  - **Append có Crash & Replay (`crash_after_n=4`)** tăng thêm đúng **`replay_extra_rows = 4`** dòng (từ `12` lên `16` dòng, tổng COD tăng từ `7.850.000` lên `10.900.000` VND, `append_corrupted=True`) do 4 thông điệp đầu bị xử lý lặp lại sau khi consumer crash trước lúc commit offset. Việc chạy đủ 4 lượt giúp tách rõ sai số do kiểu sink (7 dòng chênh so với Merge) khỏi sai số tăng thêm thuần túy do replay (+4 dòng).

### M4 — Replication Slot Hygiene

- **Hàm triển khai:** `run_slot_hygiene_drill` trong [lab/src/template.py](../../lab/src/template.py).
- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m4 -v` → **1/1 PASSED** ([pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi quan sát được:**
  - Sau khi pause connector `logix_cod_slot` và ghi `12` sự kiện noise (`4096` bytes mỗi sự kiện) vào bảng `audit_noise` (ngoài publication), độ trễ WAL đạt `lag_while_paused_bytes = 50918` bytes (> ngưỡng `32768` bytes → `alert_triggered = True`).
  - **Phục hồi A (Heartbeat):** Resume connector và gọi `emit_heartbeat("logix_cod_slot")` giúp tiến `confirmed_flush_lsn`, đưa `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop Slot + Reclaim WAL):** Gọi `drop_replication_slot("logix_cod_slot")` và `reclaim_wal()` giải phóng toàn bộ WAL bị ghim, đưa `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution BACKWARD

- **Hàm triển khai:** `check_schema_evolution_backward` trong [lab/src/template.py](../../lab/src/template.py).
- **Lệnh kiểm tra:** `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m5 -v` → **2/2 PASSED** ([pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Hành vi quan sát được trên `schema_versions.json`:**
  - `v1_baseline`: `compatible=True`, `registered_version=1`.
  - `v2_additive_with_default` (thêm `cod_fee_vnd` có `default=0`, `required=False`): `compatible=True`, `registered_version=2`, `breaking_fields=[]`.
  - `v3_breaking_required_no_default` (thêm `customs_clearance_code` có `required=True` nhưng không có `default`): bị từ chối (`compatible=False`, `registered_version=None`, `breaking_fields=["customs_clearance_code"]`, lý do: `"New required field 'customs_clearance_code' has no default value"`).
  - `v4_breaking_type_change` (đổi `cod_amount_vnd` từ `int` sang `string`): bị từ chối (`compatible=False`, `registered_version=None`, `breaking_fields=["cod_amount_vnd"]`, lý do: `"Field 'cod_amount_vnd' changed type from 'int' to 'string'"`).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Bỏ qua phần chạy thực tế và không nộp log stretch theo quy định của đề; tập trung hoàn thiện 100% Core M1–M5.

---

## 4. Quyết định kỹ thuật

- **Quyết định chọn cơ chế At-Least-Once (ghi sink trước, chỉ `commit_offset` sau khi hoàn tất toàn bộ batch không lỗi) kết hợp Merge Sink có LSN guard:**
  - **Đầu vào / Đầu ra:** Nhận danh sách thông điệp chưa commit theo thứ tự LSN từ `poll_ordered_by_lsn`; cập nhật trạng thái vào `CodSinkTable` và chỉ gọi `commit_offset(..., highest_offset + 1)` sau khi vòng `for` chạy hết không phát sinh `SimulatedCrashError`.
  - **Đánh đổi (Trade-off):** Nếu commit offset trước khi ghi sink (at-most-once), khi crash sẽ mất dữ liệu; ngược lại, ghi sink trước rồi mới commit offset (at-least-once) tránh mất dữ liệu nhưng chắc chắn gây xử lý trùng khi replay. Vì vậy, đích lưu trữ (sink) bắt buộc phải **idempotent** (Merge/Upsert kèm LSN guard và delete watermark), nếu dùng Append Sink sẽ bị nhân đôi dòng và sai lệch tổng tiền COD.
  - **Phân biệt mô phỏng vs. production:** Trong mô phỏng, broker và sink cùng nằm trong RAM trên 1 tiến trình nên `SimulatedCrashError` dừng tuần tự dễ tái hiện; ngoài production với Kafka + Debezium + Warehouse (dbt/Snowflake/BigQuery), còn phải xử lý commit offset theo từng batch/partition khi rebalance, cơ chế deduplication trên staging table và chi phí `MERGE` trên bảng lớn.

---

## 5. Khó khăn và cách xử lý

1. **Lỗi tìm môi trường Python mặc định trên Windows (`WindowsApps\python.exe`):**
   - *Tái hiện:* Chạy lệnh `python` trực tiếp bị trỏ tới alias của Windows Store và không truy cập được.
   - *Xử lý:* Xác định đường dẫn cài đặt thật `C:\Users\ASUS\AppData\Local\Programs\Python\Python311\python.exe`, tạo `.venv` và chạy toàn bộ lệnh kiểm thử qua `.venv\Scripts\python.exe`.
2. **Lỗi quyền thư mục tạm `tmp_path` khi chạy `test_frozen.py`:**
   - *Tái hiện:* Chạy `test_frozen.py` gặp `PermissionError` khi pytest quét `C:\Users\ASUS\AppData\Local\Temp\pytest-of-ASUS`.
   - *Xử lý:* Truyền cờ `--basetemp=.pytest_cache/tmp` (nằm trong thư mục đã được `.gitignore`), sau đó toàn bộ `18/18` test trong `test_edge_cases.py` và `test_frozen.py` đều PASSED và không sửa bất kỳ file khóa nào.

---

## 6. Tự đánh giá và sử dụng AI

- **Tự đánh giá theo [docs/RUBRIC.md](../../docs/RUBRIC.md):**
  - CP1 / M1 — Delete Visibility: **15/15** (2/2 test pass, đủ bằng chứng).
  - CP2 / M2 — Transactional Outbox: **20/20** (3/3 test pass, kiểm chứng rollback & partition routing).
  - CP3 / M3 — Crash-and-Replay Proof: **35/35** (2/2 core test + 5/5 edge case pass, đủ 4 lượt đối chứng & SHA-256 khớp Golden).
  - CP4 / M4 — Replication Slot Hygiene: **15/15** (1/1 test pass, đủ alert + heartbeat + drop/reclaim).
  - CP5 / M5 — Schema Evolution BACKWARD: **15/15** (2/2 test pass, từ chối đúng `v3` & `v4`).
  - **Tổng tự đánh giá:** **100/100** (không có mục chưa đạt; FROZEN 17/17 OK).
- **Sử dụng AI và cách tự kiểm chứng:**
  - **Công cụ AI đã dùng:** Trợ lý AI coding (Antigravity / Gemini) trong IDE.
  - **Mục đích sử dụng:** Tóm tắt yêu cầu các file hướng dẫn trong repo, hỗ trợ thiết lập môi trường `.venv`, gợi ý/hoàn thiện code TODO 1–7 trong `lab/src/template.py` và dựng nháp khung báo cáo từ số liệu chạy thật.
  - **Cách tự kiểm chứng:** Tự kiểm tra toàn bộ code trong `lab/src/template.py`, chạy thật các lệnh `check_frozen.py`, `template.py`, `lab/tests/autograder` (10/10 passed), `test_edge_cases.py` + `test_frozen.py` (18/18 passed), `test_content_scope.py` (5/5 passed), đối chiếu trực tiếp 2 file log không chỉnh sửa trong `lab/results/` và rà soát lại toàn bộ nội dung báo cáo để nắm rõ cơ chế phục vụ kiểm tra vấn đáp tại lớp.

---

## 7. Tài liệu tham khảo

- Tài liệu đề bài trong repo: `README.md`, `docs/CHECKPOINTS.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`.
- PostgreSQL Logical Decoding: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium Outbox Event Router: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
