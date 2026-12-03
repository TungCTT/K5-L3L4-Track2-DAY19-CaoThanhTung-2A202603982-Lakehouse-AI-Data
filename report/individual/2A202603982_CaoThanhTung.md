# Báo cáo cá nhân — Lab 19

## 1. Thông tin

- **Họ và tên:** Cao Thanh Tùng
- **MSSV:** 2A202603982
- **Lớp:** K5 - L3/L4 - Track 2
- **Repo bài nộp:** https://github.com/TungCTT/K5-L3L4-Track2-DAY19-CaoThanhTung-2A202603982-Lakehouse-AI-Data
- **Commit được nộp:** `5da61e96d9edc9e9273fff6dca2577b9bbc017c5`
- **Python, hệ điều hành và phiên bản dependency thực tế:** `Windows-11-10.0.26200-SP0`, `Python 3.14.2`, `numpy 2.4.6`, `pytest 9.0.3`

## 2. Tóm tắt cách làm

Bài thực hành hoàn thiện 7 hàm `TODO` trong [`../../lab/src/template.py`](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN nhằm giải quyết vòng đời dữ liệu AI trên kiến trúc Lakehouse:

1. **CP1 / M1 (`build_run_manifest`, `run_time_travel_proof`):** Ghim chặt hợp đồng tái lập (`run_id`, `table`, `snapshot_id`, `model_id`, `dimension`, `prompt_version`, `index_version`) xuống `run_manifest.json` tại `snap_v1`, cập nhật dữ liệu lên `snap_v2` bằng `replace_rows_by_key`, sau đó đọc ngược manifest để Time Travel về `snap_v1` mà không làm rollback `current_snapshot_id`.
2. **CP2 / M2 (`run_direct_vs_catalog_drill`):** Đối chiếu đọc trực tiếp qua file metadata (`DirectPathTableReader` chỉ đọc và chặn `write_rows` bằng `PermissionError`) với thao tác đọc/ghi nguyên tử qua `LocalIcebergCatalog`.
3. **CP3 / M3 (`run_delete_but_still_there_drill`):** Nạp chunk thu hồi `CHUNK-RECALL-01` trong một commit riêng rồi thực hiện đủ 3 pha: `logical_delete` (ẩn khỏi latest nhưng vẫn đọc được ở snapshot cũ và còn file vật lý) → `expire_snapshots(keep_last=1)` (ngắt khả năng truy vấn snapshot cũ nhưng file vẫn chưa bị xóa) → `remove_orphan_files()` (dọn file vật lý không còn tham chiếu).
4. **CP4 / M4 (`reembed_incremental`):** Dùng khóa tổng hợp `(chunk_hash, model_id, dimension)` để chỉ gọi embedder cho các chunk có nội dung hoặc cấu hình mới, đồng thời giữ nguyên toàn bộ `existing_embeddings` để vector 64d và 128d tồn tại song song khi cutover.
5. **CP5 / M5 (`run_partition_pruning_drill`):** Tạo bảng có `partition_spec={"depot_buckets": 4, "region_truncate": 2}`, tách 8 chunks v1 thành 4 data files theo `depot_id` để `explain_pruning` bỏ qua các file không khớp ở tầng manifest.
6. **S1 Stretch (`run_v2_to_v3_upgrade_drill`):** Nâng cấp bảng từ `format-version: 2` lên `3` (`upgrade_to_v3()`), xóa logic `CHUNK-SLA-04B` để sinh sidecar `puffin/dv-*.json` và kiểm chứng đọc Time Travel qua cả snapshot v2 (8 dòng) lẫn v3 (7 dòng có `_row_id`).

**Giới hạn của engine mô phỏng:**
- `LocalIcebergCatalog` và `LocalIcebergTable` lưu metadata/manifest bằng JSON và dữ liệu bằng JSONL cục bộ (khóa writer bằng `msvcrt`/`fcntl` + `os.replace`), không tạo bảng Iceberg/Parquet/Avro chuẩn hay REST Catalog phân tán để DuckDB/Spark mở trực tiếp.
- `puffin/dv-*.json` là JSON sidecar mô phỏng vai trò Deletion Vector, không phải định dạng Puffin binary chuẩn.
- `bucket_transform` dùng MD5 (thay vì Murmur3 của Iceberg production) và `DeterministicMrlEmbedder` là test double tạo vector L2-normalized từ SHA-256 token để đếm chính xác số lần gọi, không tải model Qwen thật và không đánh giá chất lượng truy hồi ngữ nghĩa.

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Kiểm tra toàn vẹn file khóa (`check_frozen.py`):**
  ```powershell
  python lab/tools/check_frozen.py
  # Output: FROZEN OK: 17/17 protected files match.
  ```
- **Smoke run (`template.py`):**
  ```powershell
  python lab/src/template.py
  ```
- **Log kiểm thử tự động đã lưu:**
  - Core M1–M5 (`8 passed, 2 deselected in 1.14s`): [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
  - Edge & Frozen (`20 passed in 3.86s`): [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
  - Stretch S1 (`2 passed, 8 deselected in 0.49s`): [`../../lab/results/pytest-stretch.txt`](../../lab/results/pytest-stretch.txt)
  - Manifest trích từ M1: [`../../lab/results/run_manifest.json`](../../lab/results/run_manifest.json)

### M1 — Time Travel và Run Manifest

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` → **2/2 PASSED** (nằm trong [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát khi chạy thực tế:**
  - `snap_v1`: `1001`, `snap_v2`: `1002`, `current_snapshot_after_time_travel`: `1002`, `read_did_not_rollback`: `True`
  - `historical_cod_text`: `"Chinh sach thu ho COD LogiX-VN v1: Phi dich vu COD ap dung la 1.5% gia tri don hang tai 12 buu cuc Ha Noi."`
  - `latest_cod_text`: `"Chinh sach thu ho COD LogiX-VN v2: Phi dich vu COD cap nhat thanh 2.0% gia tri don hang ap dung tu thang 12/2026."`
  - Số lượng `historical_chunk_hashes`: `8`
  - Nội dung đã lưu tại [`../../lab/results/run_manifest.json`](../../lab/results/run_manifest.json): `run_id="run-20261202-1610-001"`, `table="logix.policy_chunks"`, `snapshot_id=1001`, `model_id="Qwen3-Embedding-0.6B-LocalZeroKey"`, `dimension=64`, `prompt_version="ops-assistant-v2.3"`, `index_version="cosine-mrl64-v1"`.
- **Giải thích:** Khi cập nhật v2 bằng `replace_rows_by_key`, engine tạo snapshot mới (`1002`) và giữ nguyên lịch sử snapshot `1001` trong metadata. Việc truyền `snapshot_id=1001` từ `run_manifest.json` vào `table.read_rows(...)` chỉ đọc đúng manifest-list của phiên bản cũ (`1.5%`) mà không thay đổi con trỏ `current-snapshot-id` (`1002` — `2.0%`).

### M2 — Direct Path và Catalog

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` → **1/1 PASSED** (nằm trong [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát khi chạy thực tế:**
  - `direct_read_count`: `8`, `direct_write_blocked`: `True`
  - `catalog_count_after_write`: `9`, `catalog_snapshot_advanced`: `True`
- **Giải thích:** `DirectPathTableReader` mở thẳng file `vN.metadata.json` nên chỉ phục vụ truy vấn read-only (8 chunks v1) và từ chối mọi thao tác ghi bằng `PermissionError` để tránh race condition ghi đè metadata. Khi đi qua `LocalIcebergCatalog`, thao tác `append_rows` được cấp khóa và commit CAS nguyên tử qua `os.replace`, tăng số dòng lên 9 và tạo snapshot mới.

### M3 — Delete-But-Still-There

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` → **2/2 PASSED** (nằm trong [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát khi chạy thực tế:**
  - Sau `logical_delete(["CHUNK-RECALL-01"])`: `present_in_latest: False`, `present_in_prior_snapshot: True`, `physical_file_exists_after_delete: True`
  - Sau `expire_snapshots(keep_last=1)`: `prior_snapshot_readable_after_expire: False` (ném `KeyError`), `physical_file_exists_after_expire_before_orphan: True`
  - Sau `remove_orphan_files()`: `physical_file_exists_after_orphan_cleanup: False`, `removed_orphan_files: ["data/part-0258e28b1c.jsonl"]` *(tên file `part-<uuid>.jsonl` thay đổi ngẫu nhiên theo từng lần chạy)*
- **Giải thích:** Ở bước `logical_delete`, bảng v2 chỉ tạo snapshot mới loại bỏ tham chiếu đến manifest chứa `CHUNK-RECALL-01`; snapshot cũ vẫn tham chiếu file nên dữ liệu vật lý chưa thể xóa. Sau `expire_snapshots(keep_last=1)`, metadata của snapshot cũ bị gỡ khỏi danh sách snapshot sống nên không đọc qua API catalog được nữa, nhưng file `.jsonl` chỉ thực sự biến mất khỏi ổ đĩa sau khi `remove_orphan_files()` quét và unlink các file không còn được snapshot nào trỏ tới.

### M4 — Hash-Keyed Incremental Re-Embed

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` → **2/2 PASSED** (nằm trong [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát khi chạy thực tế:**
  - `initial_embed_calls`: `8`, `incremental_embed_calls`: `2`, `cutover_dim128_calls`: `8`
  - `total_embedding_rows`: `18`, `has_both_dim64_and_dim128`: `True`
- **Giải thích:** Ở lượt v1 (`64d`), toàn bộ 8 chunks đều chưa có trong cache nên gọi embedder 8 lần. Sang v2 (`64d`), chỉ có 2 chunks thuộc `POL-COD-01` (`CHUNK-COD-01A`, `CHUNK-COD-01B`) thay đổi text → thay đổi `chunk_hash`, nên 6 chunks còn lại khớp khóa `(chunk_hash, model_id, 64)` được tái sử dụng và chỉ tính lại đúng 2 lần. Khi chuyển sang `128d`, khóa `(chunk_hash, model_id, 128)` chưa tồn tại nên tính 8 vector mới, đồng thời giữ nguyên 10 dòng `64d` cũ thành tổng cộng 18 dòng phục vụ cutover an toàn.

### M5 — Partition Pruning

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` → **1/1 PASSED** (nằm trong [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát khi chạy thực tế:**
  - `total_files`: `4`, `files_scanned`: `1`, `files_pruned`: `3`
  - `matched_chunk_ids`: `["CHUNK-COD-01A", "CHUNK-COD-01B"]`
- **Giải thích:** Việc nhóm 8 chunks v1 theo 4 giá trị `depot_id` (`HN-CG`, `HN-DD`, `SG-Q1`, `DN-HC`) trước khi gọi `append_rows` tạo ra 4 file dữ liệu và 4 manifest entry với `depot_buckets` và `region_prefixes` riêng biệt. Khi lọc `region_prefix="HN"` và `depot_id="HN-CG"`, `explain_pruning` loại bỏ được 3/4 file ngay ở tầng manifest và chỉ cần đọc đúng 1 file của `HN-CG` để trả về `CHUNK-COD-01A`, `CHUNK-COD-01B`.

### Stretch S1: v2→v3 (tùy chọn, +5)

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -m stretch -v` → **2/2 PASSED** (nằm trong [`pytest-stretch.txt`](../../lab/results/pytest-stretch.txt)).
- **Kết quả quan sát khi chạy thực tế:**
  - `format_version_after_upgrade`: `3`, `v2_snapshot_count`: `8`, `v3_snapshot_count`: `7`
  - `puffin_dv_created`: `True`, `row_ids_present`: `True`
- **Giải thích:** `upgrade_to_v3()` nâng `format-version` lên `3` và bật `row-lineage-enabled` với cột ẩn `_row_id`. Khi gọi `logical_delete(["CHUNK-SLA-04B"])` trên bảng v3, engine không ghi `pos-delete-*.jsonl` mà sinh file sidecar `puffin/dv-*.json` chứa `deleted_row_ids` cho `referenced_data_file` tương ứng, giúp vẫn Time Travel đọc đủ 8 dòng ở `snap_v2` và 7 dòng còn lại ở `snap_v3`.

## 4. Quyết định kỹ thuật

- **Quyết định chọn phân tích:** Trong `reembed_incremental` (M4), thiết kế giữ nguyên toàn bộ các hàng vector cũ (`output = list(existing_embeddings)`) và định danh mỗi vector bằng khóa 3 thành phần `(chunk_hash, model_id, dimension)` thay vì ghi đè tại chỗ khi đổi chiều MRL từ `64` lên `128`.
  - **Đầu vào / Đầu ra:** Nhận danh sách `chunks` mới kèm `existing_embeddings`, `embedder`, `model_id`, `dimension`; trả về danh sách hợp nhất chứa cả các bản ghi cũ (`64d` của v1 và v2) lẫn bản ghi mới (`128d` của v2), tổng 18 dòng với đúng 8 + 2 + 8 lần gọi embedder.
  - **Đánh đổi (Trade-off):** Tốn thêm dung lượng lưu trữ tạm thời do lưu song song hai phiên bản dimension, nhưng đổi lại tránh được downtime hoặc mất đồng bộ chỉ mục tìm kiếm trong lúc chuyển đổi mô hình/dimension (blue-green cutover), và vẫn tái sử dụng 100% vector nếu rollback về cấu hình `64d`.
- **Phân biệt mô phỏng vs. Production:**
  - Trong bài lab, metadata/manifest lưu bằng JSON thuần cục bộ, khóa đồng thời dựa trên OS file lock (`msvcrt`/`fcntl`) và `os.replace`, `bucket` dùng MD5, deletion vector là JSON sidecar.
  - Ở môi trường production (Apache Iceberg / DuckDB 1.5.3+ / REST Catalog), metadata dùng Avro manifest + Parquet data files trên object storage (S3/GCS), phân vùng `bucket` dùng Murmur3 32-bit, deletion vector dùng định dạng nhị phân Puffin Roaring Bitmap, và REST Catalog đảm bảo giao dịch nguyên tử phân tán qua HTTP `updateTable` kèm CAS ở phía server.

## 5. Khó khăn và cách xử lý

- **Tổ chức file cho M3 và M5:** Ở M3, cần nạp riêng `logix_recalled_chunk.json` trong một commit độc lập thay vì gộp chung với `logix_corpus_v1.json`, nhờ đó `recall_file` tách riêng và có thể quan sát rõ `recall_file.exists()` chuyển từ `True` sang `False` sau `remove_orphan_files()`. Tương tự ở M5, cần nhóm chunks theo `depot_id` và gọi `append_rows` thành 4 lần riêng biệt để tạo 4 data files; nếu append cả 8 dòng trong 1 lần thì chỉ có 1 file và không thể quan sát cơ chế prune (`files_pruned >= 2`).
- **Bảo toàn tệp khóa (`FROZEN`):** Không chỉnh sửa `lakehouse_engine.py`, `raw-data`, hay bộ test; luôn kiểm tra lại bằng `python lab/tools/check_frozen.py` trước và sau khi chạy pytest.

## 6. Tự đánh giá và sử dụng AI

### Đối chiếu với [`docs/RUBRIC.md`](../../docs/RUBRIC.md)

| Tiêu chí | Điểm tối đa | Tự đánh giá | Bằng chứng đối chiếu |
|---|---:|---:|---|
| CP1 / M1 — Time Travel và Run Manifest | 25 | 25 | 2/2 test M1 đạt; [`run_manifest.json`](../../lab/results/run_manifest.json), [`pytest-core.txt`](../../lab/results/pytest-core.txt) |
| CP2 / M2 — Direct Path và Catalog | 10 | 10 | 1/1 test M2 đạt; [`pytest-core.txt`](../../lab/results/pytest-core.txt) |
| CP3 / M3 — Delete-But-Still-There | 25 | 25 | 2/2 test M3 đạt; [`pytest-core.txt`](../../lab/results/pytest-core.txt) |
| CP4 / M4 — Hash-Keyed Incremental Re-Embed | 25 | 25 | 2/2 test M4 đạt; [`pytest-core.txt`](../../lab/results/pytest-core.txt) |
| CP5 / M5 — Partition Pruning | 15 | 15 | 1/1 test M5 đạt; [`pytest-core.txt`](../../lab/results/pytest-core.txt) |
| **Tổng điểm chính (Core)** | **100** | **100** | Đạt ngưỡng ≥ 75 và đủ cả 3 mốc bắt buộc M1, M3, M4; [`pytest-edge.txt`](../../lab/results/pytest-edge.txt) đạt 20/20 |
| Stretch S1 — Iceberg v2 → v3 (+5 bonus) | +5 | +5 | 2/2 test stretch đạt; [`pytest-stretch.txt`](../../lab/results/pytest-stretch.txt) |

### Sử dụng AI và tự kiểm chứng

- **Công cụ & mục đích sử dụng:** Sử dụng trợ lý AI trong IDE để phân tích yêu cầu từng milestone của bài lab, hỗ trợ viết khung hàm cho 7 `TODO` trong [`template.py`](../../lab/src/template.py) và rà soát cấu trúc báo cáo mẫu phục vụ hướng dẫn học viên.
- **Cách tự kiểm chứng:** Đọc đối chiếu trực tiếp mã nguồn [`lakehouse_engine.py`](../../lab/src/lakehouse_engine.py) và [`test_lab.py`](../../lab/tests/autograder/test_lab.py); trực tiếp chạy lệnh `check_frozen.py` (`17/17` OK), `template.py`, `test_lab.py` cho core (`8 passed`), edge/frozen (`20 passed`), stretch (`2 passed`), và trích xuất trực tiếp output từng milestone từ Python để đối chiếu vào báo cáo.

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và đặc tả trong repo: [`README.md`](../../README.md), [`docs/student_guide.md`](../../docs/student_guide.md), [`docs/CHECKPOINTS.md`](../../docs/CHECKPOINTS.md), [`docs/RUBRIC.md`](../../docs/RUBRIC.md), [`docs/references/duckdb/iceberg_duckdb_reference.sql`](../../docs/references/duckdb/iceberg_duckdb_reference.sql).
- Đặc tả tham chiếu chính thức: Apache Iceberg Specification (`https://iceberg.apache.org/spec/`) và Puffin Specification (`https://iceberg.apache.org/puffin-spec/`).
