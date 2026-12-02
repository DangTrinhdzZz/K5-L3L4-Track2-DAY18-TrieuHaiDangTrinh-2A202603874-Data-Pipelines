# Báo cáo cá nhân — Lab 18: Data Pipelines

> **Lưu ý về quyền tác giả:** Các số liệu và mô tả kỹ thuật dưới đây được đối chiếu từ code, test và evidence artifact. Sinh viên cần tự đọc, xác nhận hiểu, bổ sung phần tự đánh giá cá nhân và rà soát nội dung trước khi nộp.

## 1. Thông tin

- Họ và tên: Triệu Hải Đăng Trình
- MSSV: 2A202603874
- Lớp: K5 — L3/L4 — Track 2
- Repo bài nộp: <https://github.com/DangTrinhdzZz/K5-L3L4-Track2-DAY18-TrieuHaiDangTrinh-2A202603874-Data-Pipelines>
- Nhánh: `main`
- Commit kỹ thuật: `6320b1550ab8d6cfb1651e06552744ab7fc76b0d`
- Hệ điều hành: Windows
- Python: 3.14.6
- pytest: 8.4.2
- Môi trường: `.venv\Scripts\python.exe`
- Dependency: `pip check` không phát hiện dependency lỗi.

## 2. Tóm tắt cách làm

Lab triển khai bảy hàm được yêu cầu trong năm checkpoint: delete visibility, transactional outbox, crash-and-replay, replication slot hygiene và schema evolution BACKWARD. Luồng chính được mô phỏng bằng `SourceDatabase`, `LocalKafkaBroker`, `CodSinkTable` và `LocalSchemaRegistry` trong [template.py](../../lab/src/template.py).

Batch extraction đọc trạng thái hiện tại trong bảng nên không còn thấy bản ghi đã hard-delete và không giữ được các trạng thái trung gian. CDC đọc lịch sử WAL theo LSN, vì vậy quan sát được update, delete envelope và tombstone. Transactional outbox ghi shipment và outbox event trong cùng transaction. Router dùng `aggregateid` làm Kafka key; các event cùng key vào cùng partition, nhưng điều này không tạo ordering toàn cục giữa mọi partition.

Consumer ghi sink trước khi commit offset. Nếu crash xảy ra sau khi ghi sink nhưng trước khi commit offset, message được replay. Merge sink dùng upsert và LSN guard để giữ materialized state ổn định; append sink giữ lịch sử insert nên replay tạo thêm dòng. Bốn điều kiện M3 được chạy độc lập để tách ảnh hưởng của append semantics khỏi ảnh hưởng tăng thêm của replay.

Đây là mô phỏng cục bộ dựa trên SQLite in-memory, WAL giả lập, broker Kafka cục bộ và schema registry giản lược. Không có PostgreSQL, Kafka, Debezium, dbt hay cloud service production nào được triển khai.

## 3. Kết quả và bằng chứng

Evidence machine-readable nằm tại [milestone-evidence.json](../../lab/results/milestone-evidence.json). Log kiểm thử: [pytest-core.txt](../../lab/results/pytest-core.txt) và [pytest-edge.txt](../../lab/results/pytest-edge.txt).

### M1 — Delete Visibility

Kết quả thực tế:

- Batch trả về 9 shipment IDs và không chứa `LX-DEL-001`.
- `batch_saw_delete = false`.
- `batch_saw_intermediate_failed = false`.
- CDC có 1 delete event cho `LX-DEL-001`, LSN `14`.
- CDC có 1 tombstone với key `LX-DEL-001`.
- Chuỗi trạng thái CDC của `LX-HOP-001`: `IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.
- Test M1: 2/2 passed.

Batch là current-state polling, còn CDC là historical change capture. Delete envelope chứa `op = d`, `before` và LSN. Tombstone có `value = null`, dùng để biểu thị việc xóa key trong log và không chứa payload row.

Lệnh tái hiện:

```powershell
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -v
```

### M2 — Transactional Outbox

Transaction thành công trả về `True`, tạo 1 shipment và 1 outbox event (`evt-1`) với aggregate ID `EVID-01`. Khi inject `fail_after_order=True`, hàm ném `RuntimeError: simulated failure after order insert`; sau rollback, cả shipment và outbox đều có 0 dòng.

Routing thực tế:

| Trường | Giá trị |
|---|---|
| Topic | `logix.outbox.event.Shipment` |
| Key | `EVID-01` |
| Partition | `3` cho cả ba event cùng key |
| Offsets | `0`, `1`, `2` |
| Headers | `event_id`, `event_type` |

Transaction outbox loại bỏ khoảng trống giữa ghi order và ghi event trong cùng database transaction. Tuy nhiên atomicity của database không tự động mở rộng thành atomic delivery với hệ thống bên ngoài. Kafka key chỉ đảm bảo thứ tự theo key trong partition tương ứng, không phải global ordering.

Test M2: 3/3 passed.

### M3 — Crash-and-Replay Proof

Chạy `run_crash_and_replay_proof(crash_after_n=4)` trên dataset thật:

| Điều kiện | Rows | Total COD (VND) | SHA-256 |
|---|---:|---:|---|
| Golden merge | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash/replay | 5 | 2,650,000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append baseline | 12 | 7,850,000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash/replay | 16 | 10,900,000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Phân tích:

- Merge replay so với golden: chênh lệch 0 dòng, 0 VND, checksum bằng nhau.
- Append baseline so với golden: thêm 7 dòng và 5.200.000 VND. Đây là ảnh hưởng của append semantics, không phải chỉ do replay.
- Append crash/replay so với append baseline: thêm 4 dòng và 3.050.000 VND; số dòng tăng `4/12 = 33,33%`, COD tăng `3.050.000/7.850.000 ≈ 38,85%`.
- Append crash/replay so với golden: thêm 11 dòng và 8.250.000 VND.

Consumer poll các message chưa commit theo LSN. Sink write được thực hiện trước offset commit. Crash sau message thứ tư xảy ra trước commit nên các message chưa commit được đọc lại. Merge/upsert dùng shipment ID và LSN để stale replay không ghi đè trạng thái mới; append insert mù nên giữ thêm các dòng replay. So sánh SHA-256 cùng với count và total COD mạnh hơn chỉ so sánh số dòng, vì checksum còn kiểm tra nội dung và thứ tự canonical của snapshot.

Kết quả này chứng minh hành vi của local simulation dưới điều kiện đã kiểm soát; không chứng minh exactly-once end-to-end trong hệ thống phân tán production.

Test M3: 2/2 passed.

### M4 — Replication Slot Hygiene

Với 12 noise writes và ngưỡng `32,768` bytes:

- Lag khi connector paused: `50,918` bytes.
- Vượt ngưỡng: `18,150` bytes, tương đương khoảng `55,38%` trên ngưỡng.
- Alert: `True`.
- Lag sau heartbeat: `0` bytes.
- Retained WAL sau drop slot và reclaim: `0` bytes.
- Test M4: 1/1 passed.

Replication slot giữ tiến độ CDC và có thể khiến WAL bị giữ lại khi connector dừng. Heartbeat cho phép slot tiến qua phần WAL phù hợp trong mô phỏng. Drop một slot không còn dùng giúp reclaim WAL, nhưng nếu slot vẫn cần cho CDC thì sẽ làm mất continuity và cần cơ chế snapshot/recovery. Con số trên là accounting của engine mô phỏng, không phải đo checkpoint hoặc WAL reclamation thực tế của PostgreSQL.

### M5 — Schema Evolution BACKWARD

| Schema | Kết quả | Version | Breaking field / lý do |
|---|---|---:|---|
| v1 baseline | Accepted | 1 | — |
| v2 additive | Accepted | 2 | `cod_fee_vnd`, `required=false`, default `0` |
| v3 breaking | Rejected | — | `customs_clearance_code` required nhưng không có default |
| v4 breaking | Rejected | — | `cod_amount_vnd`: `int` đổi thành `string` |

Sau cả hai candidate bị reject, latest accepted version vẫn là `2`. Registry chỉ register schema tương thích; vì vậy rejected candidate không tăng version. Đây là BACKWARD compatibility giản lược theo contract của lab, không phải đầy đủ mọi luật tương thích của Avro/production Schema Registry.

### Docker/dbt tham khảo

Các file Docker/dbt chỉ là tài liệu tham khảo; không triển khai stack thật. Phần production tương ứng có thể dùng PostgreSQL logical WAL, replication slot, Debezium `pgoutput`, Outbox Event Router, Kafka KRaft và dbt incremental merge. Những cấu hình này không được dùng làm bằng chứng đã vận hành production trong lab.

## 4. Quyết định kỹ thuật

Quyết định quan trọng là ghi sink trước khi commit offset và dùng merge/upsert cho current-state materialization. Nếu commit offset trước sink write, crash có thể làm mất message khỏi lần poll sau. Với write-before-commit, failure window chuyển thành replay; merge LSN guard giúp replay an toàn trong mô phỏng. Đổi lại, append semantics không idempotent và thể hiện rõ duplicate/history accumulation.

Trade-off này phù hợp với mục tiêu chứng minh at-least-once processing, nhưng production cần thêm transactional sink, idempotency key, retry policy, monitoring và xử lý network/partition failure thực tế.

## 5. Khó khăn và cách xử lý

Các vấn đề đã ghi nhận:

1. Interpreter ban đầu trỏ về Conda base; dùng explicit `.venv\Scripts\python.exe` để thống nhất môi trường.
2. Starter có 10 assertion failures do bảy hàm bắt buộc chưa triển khai; sau implementation, core đạt 10/10.
3. Codex từng gặp `fatal: Unable to create '.git/index.lock': Permission denied`; không sửa ACL hoặc xóa `.git`. Các thao tác Git sau đó được thực hiện bằng PowerShell với quyền phù hợp.
4. Pytest từng gặp `PermissionError: [WinError 5] Access is denied: C:\Users\Admin\AppData\Local\Temp\pytest-of-Admin`; dùng thư mục `--basetemp` mới bên trong `.venv` và toàn bộ suite đạt 33 passed.
5. Log được lưu bằng encoding UTF-8 để tránh bị nhận diện như binary.
6. Implementation được commit và push tại commit `6320b1550ab8d6cfb1651e06552744ab7fc76b0d`.

Milestone-by-milestone commits không được tạo; lịch sử thực tế được giữ nguyên, không tạo commit giả.

## 6. Tự đánh giá và sử dụng AI

### Ma trận rubric kỹ thuật

| Checkpoint | Điểm tối đa | Bằng chứng thực tế | Trạng thái |
|---|---:|---|---|
| M1 — Delete visibility | 15 | M1 tests 2/2; CDC/delete/tombstone evidence | Hoàn thành kỹ thuật |
| M2 — Outbox và routing | 20 | M2 tests 3/3; rollback và partition evidence | Hoàn thành kỹ thuật |
| M3 — Crash/replay | 35 | M3 tests 2/2; bốn điều kiện và checksum | Hoàn thành kỹ thuật |
| M4 — Slot hygiene | 15 | M4 test 1/1; lag/heartbeat/reclaim evidence | Hoàn thành kỹ thuật |
| M5 — BACKWARD schema | 15 | M5 tests 2/2; version giữ ở 2 sau reject | Hoàn thành kỹ thuật |
| **Tổng** | **100** | **Không thay thế điểm TA/oral defense** | — |

Tổng kiểm thử: core 10 passed, edge + FROZEN 18 passed, content scope 5 passed, tổng 33 passed, exit code 0. FROZEN đạt 17/17; smoke test thành công.

AI assistance được sử dụng để phân tích assignment, hỗ trợ triển khai, troubleshooting, chạy kiểm thử, tổ chức evidence và chuẩn bị ghi chú kỹ thuật. Sinh viên cần tự đọc code, tự xác nhận các giải thích, tự hoàn thiện phần reflection/self-assessment và khai báo đúng mức hỗ trợ thực tế. Không nên tuyên bố đây là bài hoàn toàn không có AI hỗ trợ.

**Phần sinh viên cần tự hoàn thiện:** nhận xét cá nhân về điều đã học, đánh giá điểm mạnh/yếu của implementation, câu trả lời vấn đáp theo hiểu biết của bản thân và xác nhận thông tin hành chính trước khi nộp.

## 7. Tài liệu tham khảo

- [Implementation](../../lab/src/template.py)
- [Pipeline engine](../../lab/src/pipeline_engine.py)
- [Core test log](../../lab/results/pytest-core.txt)
- [Edge/FROZEN test log](../../lab/results/pytest-edge.txt)
- [Milestone evidence](../../lab/results/milestone-evidence.json)
- [Rubric](../../docs/RUBRIC.md)
- [Checkpoints](../../docs/CHECKPOINTS.md)
- [Submission instructions](../../docs/SUBMISSION.md)
- [PostgreSQL logical decoding](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html)
- [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)

## Phạm vi mô phỏng và giới hạn

Engine dùng SQLite in-memory để mô phỏng database, WAL và replication slot; broker cục bộ mô phỏng partition, offset và consumer group; crash được inject có kiểm soát; schema registry chỉ kiểm tra các rule được assignment yêu cầu. Không có network failure, process crash thật, rebalance, replication lag production, throughput benchmark hoặc exactly-once guarantee end-to-end.

> **Xác nhận cuối của sinh viên:** Tôi đã đọc và hiểu implementation, đã kiểm tra số liệu, đã bổ sung phần tự đánh giá bằng lời của mình và chịu trách nhiệm về nội dung report trước khi nộp.
