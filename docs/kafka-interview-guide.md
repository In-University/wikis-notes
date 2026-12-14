# Apache Kafka — Cẩm nang học sâu & ôn phỏng vấn Backend Engineer

> **Phiên bản tham chiếu:** Apache Kafka **4.4.x** (4.4.0 phát hành 22/10/2026) [BLOG44] · **Ngày biên soạn:** 13/12/2026 · **Ngôn ngữ:** Tiếng Việt (giữ nguyên thuật ngữ gốc tiếng Anh khi quan trọng)
>
> **Đối tượng:** Backend Developer (Java/Go, REST, DB, distributed systems, microservices) chuẩn bị phỏng vấn Backend Engineer ở mức Mid → Senior.
>
> **Mục tiêu:** hiểu *tại sao* Kafka được thiết kế như vậy (không học thuộc định nghĩa), nắm cơ chế bên trong, biết trade-off khi dùng thật, và trả lời được chuỗi câu hỏi đào sâu của người phỏng vấn.

---

## 0. Cách dùng tài liệu & quy ước nguồn

### 0.1 Quy ước đánh dấu độ tin cậy (đọc kỹ phần này)

Mọi tuyên bố kỹ thuật quan trọng trong tài liệu được gắn một trong ba nhãn:

| Nhãn | Ý nghĩa | Cách dùng khi phỏng vấn |
|---|---|---|
| `[KEY]` — ví dụ `[DESIGN]`, `[CFG-P]`, `[KIP-98]` | Đã **đọc trực tiếp nội dung** nguồn tương ứng (tải trang ngày 13/12/2026, HTTP 200) và đối chiếu. `KEY` tra ở **Phụ lục A** (URL đầy đủ). | Có thể trình bày như sự thật; nêu version nếu có. |
| `🧠 Suy luận` | Nhận định kỹ thuật/kinh nghiệm vận hành do người biên soạn tổng hợp từ các cơ chế đã có nguồn. **Không phải** tuyên bố chính thức của Apache Kafka. | Trình bày như "theo kinh nghiệm/ suy ra từ cơ chế", không nói như spec. |
| `⚠️ CHƯA KIỂM CHỨNG` | Kiến thức đến từ trí nhớ/kinh nghiệm nhưng **chưa đối chiếu được** với nguồn trong phiên biên soạn (nguồn không tải được, hoặc không tìm thấy câu tương ứng). | Phải xác minh lại (xem Phụ lục C) trước khi khẳng định chắc chắn. |

**Ký hiệu tham chiếu chéo.** Mã mục của các Phần A–E (A1–A5, B1–B6, C1–C5, D1–D3, E1–E9) và mã câu hỏi Level 2 (A1–A16) dùng chung chữ `A`. Quy ước: **`§A1`–`§A5`** = mục trong *Phần A*; **`câu A1`–`câu A16`** = câu hỏi Level 2; `A6`–`A16` không trùng nên có thể viết gọn. `F#`/`S#` = câu hỏi Level 1/Level 3; `P#`/`G#` = kịch bản production/pattern.

Nguyên tắc: **không có nhãn nguồn = không phải tuyên bố kỹ thuật mới** (chỉ là cách diễn đạt/ví dụ minh hoạ). Ví dụ code và số liệu minh hoạ là **giả định ví dụ**, không phải benchmark.

**Gắn version:** hành vi phụ thuộc version luôn ghi rõ, ví dụ `(≥ 4.0)`, `(từ 4.1)`. Nếu không ghi version thì hành vi đó đúng với dòng 4.4 theo tài liệu 4.4.

### 0.2 Thang độ sâu

| Mức | Nghĩa | Ví dụ |
|---|---|---|
| **L1 – Giải thích được** | Nói rõ khái niệm, dùng đúng thuật ngữ | "Partition là gì, offset là gì" |
| **L2 – Thiết kế được** | Biết cấu hình, trade-off, hành vi khi lỗi | "Chọn `acks`/`min.insync.replicas` cho payment" |
| **L3 – Suy ra được từ cơ chế** | Truy vết giao thức, tự suy hành vi trong tình huống chưa gặp | "Vì sao truncate theo HW có thể mất dữ liệu, leader epoch sửa thế nào" |

### 0.3 Template cho mỗi khái niệm chính

Mỗi khái niệm lớn đi theo 7 mục cố định: **(1) Định nghĩa & mục đích → (2) Cơ chế bên trong & luồng thực thi → (3) Kiến trúc & tương tác thành phần → (4) Ví dụ cụ thể → (5) Use case thực tế → (6) Ưu/nhược & trade-off → (7) Lỗi thường gặp & kịch bản hỏng.** Khi một mục không áp dụng thì được ghi rõ là "không áp dụng".

### 0.4 Lộ trình đọc theo thời gian

| Quỹ thời gian | Đọc gì |
|---|---|
| **1 đêm trước phỏng vấn** | §1 (baseline), §A1, §B1–B4 (replication/durability), §C (producer/consumer — đọc kỹ rebalance & idempotence), §D1–D2 (delivery semantics), Phần F (câu hỏi Level 1–2), Phụ lục B (cheat-sheet) |
| **3 ngày** | Toàn bộ Phần A–D, Phần E §E1–E4, câu hỏi cả 3 level |
| **1–2 tuần** | Toàn bộ + tự chạy lab nhỏ (docker KRaft, kill broker, quan sát ISR/leader epoch; xem gợi ý lab ở Phụ lục D) |

---

## Mục lục

- **§1 Baseline phiên bản: Kafka 4.4 và những gì khác so với 3.x**
- **Phần A — Nền tảng:** A1 Mô hình commit log · A2 Data model · A3 Storage engine của broker · A4 Retention & Log Compaction · A5 Tiered Storage
- **Phần B — Phân tán cốt lõi:** B1 Replication, ISR, HW/LEO · B2 Leader epoch & truncation · B3 Durability matrix (`acks` × `min.insync.replicas` × RF) · B4 Unclean election & ELR · B5 KRaft & control plane · B6 Kịch bản lỗi của broker
- **Phần C — Client:** C1 Producer internals · C2 Idempotent producer & ordering · C3 Consumer & offset · C4 Consumer group & rebalance (Classic → Cooperative → KIP-848) · C5 Share groups (KIP-932)
- **Phần D — Delivery semantics:** D1 At-most/least/exactly-once · D2 Transactions · D3 Giới hạn của EOS & pattern outbox/inbox
- **Phần E — Hệ sinh thái & vận hành:** E1 Schema & serialization · E2 Kafka Connect · E3 Kafka Streams · E4 MirrorMaker 2 & multi-region · E5 Security · E6 Quotas & multi-tenancy · E7 Performance & capacity · E8 Monitoring & troubleshooting · E9 Go & Java clients
- **Phần P — Kịch bản production (8 chủ đề bắt buộc)**
- **Phần G — Pattern kiến trúc & so sánh công nghệ**
- **Phần F — Ngân hàng câu hỏi phỏng vấn (3 level)**
- **Phụ lục A** Danh mục nguồn · **B** Cheat-sheet default 4.4 · **C** Nhật ký kiểm chứng & giới hạn · **D** Gợi ý lab · **E** Báo cáo review

---

## 1. Baseline phiên bản: Kafka 4.4 và những gì khác so với 3.x

### 1.1 Bảng thay đổi quan trọng (đã đối chiếu nguồn)

Phỏng vấn thường hỏi cả hành vi **cũ** (vì nhiều công ty vẫn chạy 2.x/3.x, MSK, Confluent Platform bản cũ) lẫn hành vi **mới**. Bảng dưới là các thay đổi cần biết:

| # | Thay đổi | Từ version | Chi tiết đã xác minh | Nguồn |
|---|---|---|---|---|
| 1 | **ZooKeeper bị gỡ bỏ**, chỉ còn KRaft | 4.0 | "Apache Kafka 4.0 only supports KRaft mode — ZooKeeper mode has been removed". Cluster ZK phải migrate sang KRaft *trước* khi nâng lên 4.x; cluster KRaft cũ hơn 3.3.x nên nâng lên 3.9.x trước | [UP40] |
| 2 | Gỡ các API protocol version cũ | 4.0 | Broker và Java client (gồm Connect, Streams) phải ≥ 2.1 trước khi nâng lên 4.0; client ngoài Apache cần xem KIP-896 | [UP40] |
| 3 | Group coordinator được viết lại | 4.0 | Cùng API nhưng implementation mới; tinh chỉnh bằng config prefix `group.coordinator.` | [UP40] |
| 4 | **KIP-848** consumer rebalance protocol mới: **GA** server-side | 4.0 | Phía broker, protocol được bật tự động khi *finalize* nâng cấp lên 4.0 [UP40]; client phải **opt-in** `group.protocol=consumer` (mặc định `classic`). Timeline chính thức: 3.7 Early Access → 4.0 GA → **5.0** KafkaConsumer mặc định dùng protocol `consumer` → **6.0** KafkaConsumer chỉ hỗ trợ `consumer` (broker vẫn hỗ trợ Classic) | [RB], [CFG-C], [UP40] |
| 5 | **KIP-890** Transactions Server-Side Defense | 4.0 | Feature flag `transaction.version`; `=2` bật protocol mới; producer epoch được bump **mỗi transaction**; hạ cấp an toàn | [TXN], [UP40] |
| 6 | **KIP-966** Eligible Leader Replicas (ELR) | 4.0 (opt-in) → 4.1 | Ở 4.0 phải bật `eligible.leader.replicas.version=1`; **mặc định bật cho cluster mới từ 4.1** | [ELR] |
| 7 | `linger.ms` mặc định **0 → 5** | 4.0 | Lý do nêu trong doc: batch lớn hơn thường cho latency tương đương hoặc thấp hơn | [CFG-P], [UP40] |
| 8 | Gỡ `DefaultPartitioner` & `UniformStickyPartitioner` | 4.0 | Producer dùng logic partition mặc định built-in: có key → hash(key); không key → "sticky partition" đổi sau khi đủ `batch.size` byte | [UP40], [CFG-P] |
| 9 | MirrorMaker 1 bị gỡ | 4.0 | Dùng MirrorMaker 2 (dựa trên Connect) | [UP40], [GEO] |
| 10 | `segment.bytes` tối thiểu 14 byte → **1 MB** | 4.0 | KIP-1030 | [UP40], [CFG-T] |
| 11 | KRaft **dynamic quorum** | 4.1 | `kraft.version=1`; dùng `controller.quorum.bootstrap.servers` thay `controller.quorum.voters` (deprecated); thêm/bớt controller khi chạy | [KRAFT] |
| 12 | **Share groups** (KIP-932, "Queues for Kafka") production-ready | 4.2 | Ghi nhận trong release announcement 4.2; thêm RENEW ack type, adaptive batching, metrics lag | [BLOG42] |
| 13 | **Dead-letter queue cho share groups** (KIP-1191) | 4.4 | Kích hoạt khi feature `share.version` nâng lên 2 | [BLOG44] |
| 14 | **Tiered Storage** (KIP-405) production-ready | 3.9 | Trang KIP: "merged and marked production-ready since Kafka 3.9". 4.4 thêm `remote.copy.lag.bytes/ms` (KIP-1241) | [KIP-405], [UP44] |
| 15 | 4.4: transactional state stores (KIP-892), `broker.id` → `node.id` (deprecated, KIP-1232), thống nhất bootstrap metadata (KIP-1170) | 4.4 | Theo release announcement 4.4. KIP-1170: thư mục format bởi `kafka-storage` không còn forward-compatible | [BLOG44], [UP44] |
| 16 | **KIP-1071** Streams Rebalance Protocol | ≥ 4.x | Cấu hình Streams 4.4: `group.protocol` mặc định `classic`; đặt `streams` (cần bật phía broker) để dùng protocol mới, khi đó `group.instance.id` dùng được cho static membership. Trang KIP ghi "Accepted". **Mức độ GA/ roadmap đổi default: ⚠️ CHƯA KIỂM CHỨNG** | [STREAMS-CFG], [BLOG44], [KIP-1071] |
| 17 | **KIP-1150** Diskless Topics | đề xuất | Wiki ghi "Accepted"; **không** thấy trong ghi chú nâng cấp 4.4 đã đọc → coi là *chưa* là tính năng GA. Trạng thái triển khai: ⚠️ CHƯA KIỂM CHỨNG | [KIP-1150], [UP44] |

### 1.2 Thread "legacy vs current" (xuyên suốt tài liệu)

| Chủ đề | Cũ (vẫn bị hỏi, vẫn đang chạy ở nhiều nơi) | Hiện tại (4.4) |
|---|---|---|
| Metadata / controller | ZooKeeper; controller đọc/ghi ZK | KRaft: quorum controller, metadata là một log được replicate bằng Raft [KRAFT], [KIP-500] |
| Rebalance | Eager (stop-the-world, global sync barrier) → Cooperative sticky (KIP-429) | KIP-848: incremental, không còn global synchronization barrier [RB] |
| Truncate sau đổi leader | Dựa High Watermark → có thể mất/phân kỳ dữ liệu | Dựa **leader epoch** (KIP-101, KIP-320) [KIP-101] |
| Exactly-once ở Streams | `exactly_once` (v1) | `exactly_once_v2` (cần broker ≥ 2.5) [STREAMS-CFG] |
| Rủi ro chọn leader | Chỉ ISR (+ unclean election) | ELR theo dõi replica "an toàn để làm leader" [ELR] |
| Cross-DC | MirrorMaker 1 | MirrorMaker 2 (Connect-based) [GEO] |
| Mô hình queue | "Kafka không làm queue; dùng RabbitMQ/SQS" | Share groups: ack từng record, số consumer có thể > số partition [DESIGN] |
| Idempotent producer | Phải bật tay | `enable.idempotence` mặc định **true** [CFG-P]; KIP-679 đổi default của producer ở release **3.0** [KIP-679] |

### 1.3 Lưu ý khi nói về version trong phỏng vấn

- Luôn nêu "**tuỳ version**" khi nói về rebalance, ELR, transactions. Ví dụ: "Với classic protocol thì…, từ 4.0 nếu client bật `group.protocol=consumer` thì…" — cho thấy bạn cập nhật.
- Đừng nói "Kafka cần ZooKeeper" ở thì hiện tại; hãy nói "đến 3.x thì … từ 4.0 chỉ còn KRaft" [UP40].
- Khi được hỏi default: nhớ rằng default đã đổi (ví dụ `linger.ms` 0→5 ở 4.0) [UP40]; nếu không chắc, nói "default của 4.4 là…, ở bản cũ có thể khác".


---

# PHẦN A — NỀN TẢNG

## A1. Mô hình tư duy: Kafka là một *distributed commit log*

**① Định nghĩa & mục đích.** Kafka là một *event streaming platform* [INTRO]. Điểm mấu chốt để không trả lời sai phỏng vấn: **đơn vị cốt lõi là log phân vùng, chỉ-append, có thứ tự (partitioned, append-only, ordered log)** — không phải "hàng đợi tin nhắn" và cũng không phải database. Log được *giữ lại* theo chính sách retention chứ không bị xoá khi đã đọc; consumer chỉ giữ một con số: vị trí (offset) của mình [DESIGN – Consumer Position].

**② Cơ chế & luồng — vì sao thiết kế như vậy (các quyết định thiết kế có nguồn):**

| Quyết định | Lý do (theo tài liệu thiết kế) | Nguồn |
|---|---|---|
| Lưu bằng file append-only, dựa vào **page cache của OS** thay vì cache trong heap JVM | Throughput ghi/đọc tuần tự rất cao so với ngẫu nhiên (ví dụ tài liệu nêu ~600 MB/s tuần tự so với ~100 kB/s ngẫu nhiên trên một cấu hình RAID-5 6 ổ — chênh >6000×); cache trong heap bị nhân đôi với page cache và gây áp lực GC; cache của OS vẫn "ấm" sau khi restart process | [DESIGN – Persistence] |
| Append/đọc là O(1) thay vì cấu trúc B-Tree O(log N) | Với đĩa, mỗi seek ~10 ms nên O(log N) không còn "gần như hằng số"; log đơn giản tách hiệu năng khỏi kích thước dữ liệu và reader không chặn writer | [DESIGN – Constant Time Suffices] |
| **Batching** ("message set"/record batch) end-to-end | Giảm số I/O nhỏ: gom nhiều record trong một request mạng, một lần append đĩa, một lần fetch tuần tự | [DESIGN – Efficiency] |
| Định dạng nhị phân **dùng chung** producer–broker–consumer + `sendfile` (zero-copy) | Tránh sao chép byte: từ 4 lần copy + 2 syscall còn gần như chỉ copy cuối tới NIC; consumer "bắt kịp" có thể không cần đọc đĩa vì phục vụ từ cache | [DESIGN – Efficiency] |
| **Pull** (consumer kéo) thay vì push | Push dễ làm consumer chậm bị quá tải; pull cho phép consumer tự "tụt lại rồi bắt kịp", và batching tối ưu (kéo mọi thứ sau vị trí hiện tại, tới giới hạn size). Nhược điểm: busy-wait khi không có dữ liệu → có tham số long-poll | [DESIGN – Push vs. pull] |
| Vị trí consumer = **một số nguyên/partition**, lưu phía consumer-group | "Ack" rẻ (checkpoint định kỳ); đổi lại cho phép **rewind** để re-consume — phá vỡ hợp đồng "queue" nhưng rất hữu ích (sửa bug rồi chạy lại) | [DESIGN – Consumer Position] |
| Chỉ phát **committed messages** cho consumer | Consumer không bao giờ thấy dữ liệu có thể mất nếu leader chết | [DESIGN – Replication] |

**③ Kiến trúc & tương tác.** Producer → (leader của partition) → log trên đĩa/page cache → follower kéo (fetch) từ leader để replicate → consumer kéo từ leader (hoặc follower gần nhất, KIP-392) [DESIGN – Replication], [KIP-392]. Producer gửi **trực tiếp** tới broker là leader của partition, không qua tầng routing; mọi broker đều trả lời được metadata "ai là leader của partition nào" [DESIGN – The Producer].

```
 Producer ──produce──▶ Leader(P0) ──fetch──▶ Follower(P0)   (follower kéo, như một consumer)
                         │  log: [seg0][seg1][seg2*active]
                         ▼
 Consumer-group G ◀─fetch─ (offset của G trên P0 = 1 số nguyên, lưu trong __consumer_offsets)
```

**④ Ví dụ cụ thể.** Một topic `orders` 6 partition, key = `orderId`. Mọi event của cùng `orderId` rơi vào cùng partition → consumer thấy theo đúng thứ tự phát sinh của order đó, nhưng **không** có thứ tự toàn cục giữa các order khác nhau [DESIGN – The Producer: "partition by key … locality"].

**⑤ Use case.** Pipeline hoạt động web (use case gốc của LinkedIn: "each page view may generate dozens of writes" [DESIGN – Efficiency]), CDC database, event sourcing, journaling cho stream processing, log aggregation, đồng bộ dữ liệu giữa hệ thống [DESIGN – Log Compaction].

**⑥ Ưu/nhược & trade-off.**
- (+) Throughput cao nhờ tuần tự + batch + zero-copy; nhiều consumer-group đọc độc lập, replay dễ.
- (−) Không có routing linh hoạt kiểu exchange/binding; ordering chỉ trong partition; số partition là đơn vị song song tối đa của consumer group (xem C4); độ trễ tail thấp nhưng không phải "microsecond".
- 🧠 Suy luận: vì consumer *kéo* và log *giữ lại*, "backpressure" của Kafka thể hiện ở **consumer lag** chứ không phải broker từ chối gửi.

**⑦ Lỗi thường gặp.**
1. Coi Kafka là queue: mong "mỗi message chỉ một consumer xử lý rồi biến mất". Thực tế mỗi consumer group đọc toàn bộ; trong một group, mỗi partition chỉ một consumer tại một thời điểm [DESIGN – Consumer Position]. (Từ 4.2 có *share groups* cho semantics giống queue — xem C5.)
2. Coi Kafka là database: không có index theo key/giá trị; chỉ truy cập theo (topic, partition, offset) hoặc theo thời gian.
3. Nghĩ "đĩa chậm nên Kafka phải giữ dữ liệu trong RAM" — ngược lại, thiết kế dựa vào **page cache** [DESIGN – Persistence].

---

## A2. Data model: topic, partition, offset, record

**① Định nghĩa.**
- **Topic**: tên logic của một luồng record. **Partition**: log có thứ tự, đơn vị phân tán & song song hoá; mỗi partition là *một thư mục* trên đĩa broker, ví dụ topic `my-topic` có 2 partition → thư mục `my-topic-0`, `my-topic-1` [IMPL-LOG].
- **Offset**: số nguyên 64-bit định danh vị trí record **trong một partition**; không phải duy nhất toàn topic [IMPL-LOG]. Tài liệu giải thích lý do dùng offset làm "message id": thay vì GUID + bảng map tốn index, dùng bộ đếm tăng đơn điệu theo partition nên cấu trúc tra cứu đơn giản [IMPL-LOG].
- **Record**: (key, value, headers, timestamp) — đóng gói thành **record batch** khi lưu/truyền.

**② Cơ chế — định dạng record batch (magic = 2).** Đây là thứ giúp giải thích compression, idempotence, transactions, compaction:

| Trường (RecordBatch) | Ý nghĩa/liên hệ |
|---|---|
| `baseOffset`, `lastOffsetDelta` | offset đầu của batch + khoảng; offset mỗi record = baseOffset + delta |
| `partitionLeaderEpoch` | epoch của leader khi batch được ghi — nền tảng của truncate theo epoch (B2). **Không** nằm trong vùng CRC để khỏi phải tính lại CRC khi broker gán epoch |
| `magic` (=2), `crc` | CRC-32C bao phủ từ `attributes` tới hết batch |
| `attributes` | bit 0–2: nén (0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd); bit 3: `timestampType`; bit 4: `isTransactional`; bit 5: `isControlBatch`; bit 6: `hasDeleteHorizonMs` |
| `baseTimestamp`, `maxTimestamp` | timestamp (CreateTime hoặc LogAppendTime tuỳ cấu hình topic [CFG-T `message.timestamp.type`]) |
| `producerId`, `producerEpoch`, `baseSequence` | cơ sở của idempotent producer & transactions (C2, D2) |
| `recordsCount`, `records` | khi bật nén, phần records được nén **cả batch** (nén theo batch, không theo từng record) |

Nguồn: [MSGFMT]; nén theo toàn batch: [CFG-P `compression.type`], [DESIGN – End-to-end Batch Compression] (lý do: phần lớn độ dư thừa nằm *giữa* các message cùng loại).

- **Control batch**: chứa đúng một *control record*, không trả cho ứng dụng; loại 0 = `ABORT`, 1 = `COMMIT` (đánh dấu kết thúc transaction); loại 2–6 do KRaft dùng nội bộ [MSGFMT].
- Kích thước tối đa: `message.max.bytes` (broker) / `max.message.bytes` (topic) mặc định **1048588** byte — là kích thước **record batch** *sau nén* [CFG-B], [CFG-T]. Producer còn giới hạn `max.request.size` mặc định 1048576 [CFG-P].

**③ Tương tác thành phần.** Producer tạo batch → broker (leader) *gán offset* + `partitionLeaderEpoch` rồi ghi nguyên batch (không giải nén lại trong trường hợp thông thường — 🧠 Suy luận từ mô tả "chunk được truyền không sửa đổi" ở [DESIGN – Efficiency]) → follower/consumer đọc lại đúng định dạng đó.

**④ Ví dụ.** Tạo topic & gửi/đọc có key (CLI chuẩn đi kèm Kafka — tên script theo tài liệu 4.4 [OPS]):

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --topic orders --partitions 6 --replication-factor 3 \
  --config min.insync.replicas=2
bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --property parse.key=true --property key.separator=:
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders \
  --from-beginning --property print.key=true --property print.partition=true
```

(Ví dụ minh hoạ; các cờ `--property` của console tool: ⚠️ CHƯA KIỂM CHỨNG trong phiên này.)

**⑤ Use case.** Chọn **key** = khoá nghiệp vụ cần thứ tự (userId, accountId, orderId). Không key → phân phối "sticky" theo batch để tối ưu batching [CFG-P `partitioner.class`].

**⑥ Trade-off.** Nhiều partition → song song hoá cao hơn nhưng tăng chi phí (file handle, bộ nhớ, thời gian recovery/election; xem E7). **Số partition không thể giảm ("Kafka does not currently support reducing the number of partitions" [OPS]); tăng partition làm đổi ánh xạ `hash(key) mod N`** → thứ tự theo key bị "gãy" giữa trước/sau khi tăng (🧠 Suy luận từ cơ chế hash-by-key [DESIGN – The Producer]; tài liệu 4.4 cảnh báo khi tăng partition: metadata chưa lan truyền ngay, có khoảng producer/consumer chưa thấy partition mới [OPS]).

**⑦ Lỗi thường gặp.**
- Giả định thứ tự toàn topic. Chỉ có thứ tự **trong partition** [DESIGN].
- Tăng partition cho topic *compacted* hoặc topic dùng key-ordering mà không tính tới việc remap key.
- Tăng partition của topic nội bộ (`__consumer_offsets`, `__transaction_state`, `__share_group_state`, `__cluster_metadata`): tài liệu cảnh báo **không bao giờ** làm vậy vì phá mapping coordinator và có thể gây hỏng dữ liệu [OPS].

---

## A3. Storage engine của broker

**① Định nghĩa & mục đích.** Mỗi partition là một thư mục gồm nhiều **segment**; segment cuối là *active segment* (nơi mọi append đi vào). Mục đích: append O(1), retention/cleanup theo đơn vị file, đọc nhanh bằng index thưa.

**② Cơ chế & luồng.**
- **Đặt tên file**: mỗi file log đặt theo offset của message đầu tiên chứa trong nó (`00000000000000000000.log`, …) [IMPL-LOG].
- **Ghi**: append tuần tự vào file cuối; file được **roll** khi đạt kích thước cấu hình (`segment.bytes`, mặc định 1 GiB; từ 4.0 tối thiểu 1 MiB) hoặc quá `segment.ms` (mặc định 7 ngày) [CFG-T], [UP40], [IMPL-LOG].
- **Đọc theo offset**: (1) tìm segment chứa offset bằng "binary search trên dải offset giữ trong bộ nhớ", (2) tính offset-trong-file, (3) đọc từ đó [IMPL-LOG]. **Offset index** là index *thưa*: cứ khoảng `index.interval.bytes` (mặc định 4096 byte) mới thêm một mục, để đọc nhảy gần tới vị trí rồi quét tiếp; thêm **time index** cho tra cứu theo thời gian [CFG-T `index.interval.bytes`]. Danh sách file đi kèm: `.log`, offset index, `.timeindex` (thấy trong [TIER]), transaction index, producer snapshot, leader-epoch checkpoint [KIP-405] (đuôi `.index`/`.txnindex` cụ thể: ⚠️ CHƯA KIỂM CHỨNG).
- **Flush/fsync — điểm hay bị hỏi**: Kafka *luôn ghi ngay vào filesystem* (tức vào page cache); việc **ép fsync** là tuỳ chọn qua chính sách theo số message (`flush.messages`/`log.flush.interval.messages`) hoặc theo thời gian — **mặc định tắt fsync ở tầng ứng dụng**, dựa vào background flush của OS [HW], [CFG-T `flush.messages` = Long.MAX]. Tài liệu nói rõ: *"durability in Kafka does not require syncing data to disk, as a failed node will always recover from its replicas"* và khuyến nghị dùng default [HW]. Khi crash, với segment chưa biết đã fsync, broker kiểm tra **CRC** từng message và **dựng lại offset index** lúc khởi động [HW].
- **Page cache + sendfile**: consumer bắt kịp thường không tạo I/O đọc đĩa vì phục vụ từ cache [DESIGN – Efficiency]. **Khi bật SSL/TLS thì không dùng `sendfile`** (thư viện TLS chạy ở user-space; Kafka không hỗ trợ in-kernel SSL_sendfile) [DESIGN – Efficiency].

**③ Kiến trúc & tương tác.** Thread network nhận request → request handler ghi vào log (page cache) → replica fetcher của follower kéo → khi đủ điều kiện, High Watermark tiến lên (B1). Disk: khuyến nghị nhiều ổ, không dùng chung với log ứng dụng; nhiều thư mục dữ liệu → partition gán round-robin, mỗi partition nằm trọn trong một thư mục; RAID thường làm giảm write throughput và rebuild RAID rất nặng I/O [HW]. Cần để ý OS-level `vm.max_map_count` khi có rất nhiều partition [HW].

**④ Ví dụ.** Khảo sát segment thực tế & metadata log:

```bash
ls /var/lib/kafka/data/orders-0/        # (đường dẫn minh hoạ) *.log, *.index, *.timeindex ...
bin/kafka-dump-log.sh --files /var/lib/kafka/data/orders-0/00000000000000000000.log --print-data-log
```
(`kafka-dump-log.sh` được tài liệu KRaft nhắc để debug log segment & snapshot của metadata [KRAFT]; việc dùng cho segment của topic thường: ⚠️ CHƯA KIỂM CHỨNG.)

**⑤ Use case.** Vận hành: ước lượng dung lượng đĩa = throughput × retention × replication factor (xem E7); chẩn đoán "vì sao đọc chậm" = kiểm tra cache hit hay đọc đĩa lạnh.

**⑥ Trade-off.**
- Dựa vào replication thay vì fsync: nhanh, nhưng **mất điện đồng loạt cả ISR** (ví dụ cả 3 replica cùng mất nguồn trước khi OS flush) vẫn có thể mất dữ liệu chưa flush — 🧠 Suy luận từ việc `acks=all` chỉ đảm bảo dữ liệu có ở tất cả *in-sync replicas* [DESIGN – Availability and Durability Guarantees] chứ không đảm bảo đã fsync [HW].
- Bật fsync mỗi message: ít hiệu quả cho đĩa (OS ít chỗ sắp xếp lại ghi) và tăng latency vì fsync trên đa số filesystem Linux chặn ghi vào file [HW].

**⑦ Lỗi thường gặp.**
1. Nói "`acks=all` nghĩa là dữ liệu đã fsync trên mọi replica" — **sai**.
2. Dùng heap lớn cho broker "để cache" — tài liệu khuyến nghị tận dụng page cache của OS thay vì cache trong process [DESIGN – Persistence].
3. Chia sẻ ổ đĩa dữ liệu với log ứng dụng → latency xấu [HW].

---

## A4. Retention & Log Compaction

**① Định nghĩa.** Hai chính sách dọn log, đặt theo topic bằng `cleanup.policy` [CFG-T]:
- **`delete`** (mặc định): bỏ **segment** cũ khi vượt `retention.ms` (mặc định 7 ngày) hoặc `retention.bytes` (mặc định -1 = không giới hạn) [CFG-T].
- **`compact`**: giữ **ít nhất bản ghi mới nhất cho mỗi key** trong partition. Có thể đặt cả hai (`delete,compact`); danh sách rỗng = giữ vô hạn [CFG-T].

**② Cơ chế.**
- **Retention theo segment, không theo từng message.** Tài liệu: "retention and cleaning is always done a file at a time" nên segment lớn → ít file nhưng kiểm soát retention kém tinh [CFG-T `segment.bytes`]. Broker kiểm tra định kỳ (`log.retention.check.interval.ms` mặc định 5 phút) [CFG-B]. Hệ quả 🧠: data có thể tồn tại lâu hơn `retention.ms` nếu segment chưa roll/đóng.
- **Compaction**: do **log cleaner** — một pool thread nền (`log.cleaner.threads` mặc định 1 [CFG-B]) — *recopy* các segment, bỏ record có key xuất hiện lại ở "head". Mỗi vòng: chọn log có tỉ lệ dirty (head/tail) cao nhất → dựng bảng tóm tắt "offset cuối của mỗi key" (hash table gọn, **24 byte/entry**; với 8 GB buffer dọn được ~366 GB log head nếu message ~1 kB) → recopy từ đầu tới cuối, bỏ key có bản mới hơn; segment mới được swap ngay nên chỉ cần thêm ~một segment dung lượng [DESIGN – Log Compaction Details].
- **Điều kiện kích hoạt**: `min.cleanable.dirty.ratio` mặc định **0.5**; `min.compaction.lag.ms` (mặc định 0) là cận dưới thời gian một record còn chưa-compact; `max.compaction.lag.ms` (mặc định Long.MAX) là cận trên *mức trễ trước khi đủ điều kiện compact*; **active segment không bao giờ bị compact**, nên với topic compacted, `max.compaction.lag.ms` còn ảnh hưởng thời điểm roll active segment [CFG-T].
- **Tombstone**: record có key và value `null` = xoá key. Tombstone được giữ thêm `delete.retention.ms` (mặc định 1 ngày) rồi bị dọn; consumer đọc từ đầu chỉ chắc chắn thấy tombstone nếu bắt kịp đầu log trong khoảng này [DESIGN – What guarantees…], [CFG-T].
- **Bảo đảm** [DESIGN – What guarantees does log compaction provide?]: (a) consumer bắt kịp "head" thấy mọi message, offset liên tục; (b) **thứ tự không bao giờ bị đảo**; (c) **offset không đổi** — offset của record bị compact vẫn là vị trí hợp lệ (đọc từ offset đó trả về từ offset kế tiếp còn tồn tại); (d) consumer đọc từ đầu thấy *ít nhất trạng thái cuối cùng* của mọi key.
- Compaction vẫn giữ batch rỗng nếu cần giữ **sequence number cuối** của producer, nên có thể thấy batch rỗng trong log [MSGFMT].

**③ Tương tác.** Compaction là nền tảng của changelog topic (Kafka Streams state store), `__consumer_offsets`, và pattern "latest state per key" (CDC → cache/search). Với Streams: log compaction khai thác tính đối ngẫu stream–table (stream-table duality) [STREAMS-CORE]; vì vậy changelog topic của state store thường là topic compacted (🧠 Suy luận; chi tiết ở E3).

**④ Ví dụ cấu hình.**
```properties
# topic "user-profile": giữ trạng thái mới nhất mỗi userId
cleanup.policy=compact
min.cleanable.dirty.ratio=0.5      # default 0.5 [CFG-T]
delete.retention.ms=86400000       # default 1 ngày [CFG-T]
# topic "clicks": giữ 3 ngày
cleanup.policy=delete
retention.ms=259200000
```

**⑤ Use case.** DB changelog/CDC, event sourcing (lưu ý: compaction ≠ lịch sử đầy đủ), journaling cho stream processing, khôi phục cache [DESIGN – Log Compaction].

**⑥ Trade-off.** Compaction giảm dung lượng và cho phép "full reload" từ topic, đổi lại tốn I/O nền (có thể throttle), và **không** là dedupe tức thời. Retention theo thời gian đơn giản nhưng mất lịch sử.

**⑦ Lỗi thường gặp.**
- "Compaction đảm bảo mỗi key chỉ còn một record" — sai: chỉ đảm bảo *ít nhất* bản mới nhất; phần "head" chưa được compact vẫn chứa nhiều bản [DESIGN].
- Gửi record `key=null` vào topic compacted: compaction hoạt động *theo key* nên record không key không có ý nghĩa ở đây [DESIGN]; broker có từ chối hẳn hay không: ⚠️ CHƯA KIỂM CHỨNG.
- Consumer chậm hơn `delete.retention.ms` bỏ lỡ tombstone [DESIGN].

---

## A5. Tiered Storage (KIP-405)

**① Định nghĩa.** Hai tầng lưu trữ: **local** (đĩa broker) và **remote** (HDFS/S3…) cho các **segment đã đóng**; dữ liệu mới vẫn ở local. Production-ready từ 3.9 [KIP-405].

**② Cơ chế.**
- Mặc định **tắt**: `remote.log.storage.system.enable=false` ở broker; còn phải bật theo topic `remote.storage.enable=true` (mặc định false) [TIER], [CFG-T].
- Hai interface plugin: `RemoteStorageManager` (lưu/đọc segment + index; **Kafka không kèm implementation sẵn** — phải tự cấu hình `remote.log.storage.manager.class.name`/`.class.path`) và `RemoteLogMetadataManager` (metadata nhất quán mạnh; mặc định dùng một internal topic) [TIER].
- Remote log manager copy các segment đã *roll* và có offset cuối nhỏ hơn *last stable offset*, kèm các index và leader-epoch cache sang tầng remote; fetch dữ liệu cũ được phục vụ từ remote; log local **không bị dọn trước khi copy xong** [KIP-405].
- Retention hai tầng: `local.retention.ms/bytes` (mặc định -2 = dùng giá trị `retention.*`) quyết định thời gian giữ ở local; `retention.ms/bytes` quyết định thời gian giữ tổng (cả remote) [TIER], [CFG-T].
- 4.4: `remote.copy.lag.bytes`, `remote.copy.lag.ms` cho phép trì hoãn upload (giảm dư thừa) — KIP-1241 [UP44].

**③ Tương tác.** Đọc dữ liệu "nóng" vẫn từ page cache/local; đọc backfill lâu năm từ remote → latency cao hơn (🧠 Suy luận). Theo KIP-405, tiered storage không làm đổi các protocol API khác [KIP-405] (câu "client không cần sửa gì" nằm ở trang GA release notes — ⚠️ CHƯA KIỂM CHỨNG trực tiếp).

**④ Ví dụ.**
```bash
bin/kafka-topics.sh --bootstrap-server :9092 --create --topic tieredTopic \
  --config remote.storage.enable=true --config local.retention.ms=1000 \
  --config retention.ms=3600000      # ví dụ trong [TIER]: local 1 giây, tổng 1 giờ
```

**⑤ Use case.** Retention dài (tuân thủ, replay lịch sử) mà không phải mua đĩa broker tương ứng; rút ngắn thời gian rebalance/recovery vì ít dữ liệu local (🧠 Suy luận).

**⑥ Trade-off.** Tiết kiệm chi phí đĩa/broker, đổi lại thêm thành phần (plugin remote storage, metadata), latency đọc dữ liệu cũ, chi phí truy cập object storage. **Chỉ segment đã đóng** được tier; **active segment không** — KIP-1176 từng đề xuất tier cả active segment nhưng trang KIP ghi **"Current state: Withdrawn"** (đã rút) nên đây *không* phải hướng đang triển khai [KIP-405], [KIP-1176]; hướng giảm chi phí replication của active segment hiện được thảo luận trong KIP-1150 (chưa GA — G3).

**⑦ Lỗi thường gặp.** Bật broker-level mà quên bật topic-level (không có tác dụng); kỳ vọng tier ngay dữ liệu vừa ghi; không có implementation RSM sẵn trong Kafka (chỉ `LocalTieredStorage` dùng để thử nghiệm) [TIER].


---

# PHẦN B — PHÂN TÁN CỐT LÕI: REPLICATION, DURABILITY, CONTROL PLANE

> Đây là phần được hỏi sâu nhất ở vòng Senior: "acks=all có mất dữ liệu được không?". Mục tiêu độ sâu: **L3** — tự suy ra hành vi trong lúc failover.

## B1. Replication, ISR, High Watermark (HW), Log End Offset (LEO)

**① Định nghĩa & mục đích.** Partition là **đơn vị replication**: mỗi partition có **một leader** và **không hoặc nhiều follower**; tổng số replica (kể cả leader) là *replication factor (RF)*. **Mọi ghi đi vào leader**; đọc có thể từ leader hoặc follower. Log của follower giống hệt leader (cùng offset, cùng thứ tự), trừ vài message cuối chưa kịp replicate [DESIGN – Replication]. Kafka coi topic không replicate chỉ là topic có RF=1 [DESIGN].

**② Cơ chế & luồng.**
1. **Follower kéo (pull)** từ leader như một consumer thông thường rồi áp vào log của mình — pull cho phép follower tự gom batch [DESIGN].
2. **ISR (In-Sync Replicas)**: tập replica được leader coi là "đủ mới". Một broker là *in-sync* nếu thoả **cả hai** điều kiện [DESIGN – Replication]: (a) còn **phiên (session) hoạt động với controller** — ở KRaft là gửi heartbeat định kỳ; quá hạn `broker.session.timeout.ms` (mặc định 9 giây) thì coi như offline [DESIGN], [CFG-B]; (b) với vai follower, phải **replicate kịp**, không bị tụt quá xa — leader loại follower khỏi ISR nếu nó không bắt kịp cuối log trong `replica.lag.time.max.ms` (mặc định 30 giây) [DESIGN], [CFG-B]. ISR được ghi vào cluster metadata mỗi khi thay đổi [DESIGN].
3. **Committed**: một message là *committed* khi **mọi replica trong ISR** đã áp nó vào log. Đã committed thì **không mất chừng nào còn ít nhất một replica in-sync còn sống** [DESIGN – Message Delivery Semantics/Replication].
4. **High Watermark (HW)**: offset tới đó dữ liệu đã committed; **consumer chỉ thấy dữ liệu ≤ HW** — bất kể `acks` của producer, message chỉ hiển thị khi (i) đã replicate tới mọi ISR và (ii) kích thước ISR ≥ `min.insync.replicas` [DESIGN – Replication].
5. **Cơ chế lan truyền HW (hai pha)** [KIP-101 – Scenario 1]: follower fetch m2 → ở vòng RPC *kế tiếp* nó xác nhận đã nhận m2 → nếu các replica khác cũng xác nhận, leader **tiến HW** → HW được trả về cho follower trong *response của fetch tiếp theo*. Nghĩa là **follower luôn biết HW chậm hơn leader một vòng RPC** — gốc rễ của lỗi mà KIP-101 sửa (B2).
6. **LEO** (Log End Offset): offset kế tiếp sẽ được ghi ở mỗi replica (thuật ngữ dùng trong KIP-101). 🧠 Cách nhớ: `HW ≤ LEO` trên mọi replica; HW của leader = min(LEO của các replica trong ISR).

```
 Leader   LEO=7  HW=5   [0 1 2 3 4 | 5 6]      <- 5,6 chưa committed (follower chưa xác nhận)
 FollowerA LEO=7        [0 1 2 3 4 5 6]        <- đã có 5,6; xác nhận ở fetch KẾ TIẾP
 FollowerB LEO=5        [0 1 2 3 4]            <- chậm; còn trong ISR cho tới khi quá replica.lag.time.max.ms
 ⇒ HW chỉ tiến lên 7 khi cả A và B (mọi ISR) xác nhận. Consumer đọc được tối đa tới HW.
```

**③ Kiến trúc & tương tác.** Leader giữ danh sách ISR; **controller** (KRaft) giữ metadata và, khi phát hiện broker chết, chọn leader mới *trong ISR* — gom nhiều thay đổi leadership vào một lần thông báo nên election nhanh với hàng nghìn partition [DESIGN – Replica Management]. Cluster cân bằng partition round-robin giữa các broker và cố cân bằng số leader [DESIGN].

**Tại sao không dùng majority-quorum (Raft/Paxos) cho dữ liệu?** [DESIGN – Replicated Logs] Với majority-vote cần 2f+1 bản để chịu f lỗi; với mô hình ISR của Kafka chỉ cần **f+1 bản** để chịu f lỗi mà không mất message đã commit. Đổi lại: commit phải chờ **mọi** replica trong ISR (chậm theo replica chậm nhất trong ISR) — Kafka giảm nhẹ bằng việc cho producer chọn có chờ commit hay không (`acks`) [DESIGN]. Thêm nữa, Kafka **không yêu cầu node crash phải giữ nguyên dữ liệu** (không cần "stable storage"): tài liệu nêu lý do là lỗi đĩa rất phổ biến và việc fsync mỗi lần ghi làm giảm hiệu năng 2–3 bậc độ lớn; thay vào đó một replica muốn quay lại ISR phải **đồng bộ lại đầy đủ** dù đã mất dữ liệu chưa flush [DESIGN]. Công trình học thuật gần nhất với implementation: PacificA (Microsoft) [DESIGN].

**④ Ví dụ quan sát.**
```bash
bin/kafka-topics.sh --bootstrap-server :9092 --describe --topic orders
# Topic: orders  Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 2,3
#   → replica 1 đang ra khỏi ISR (under-replicated).  (output minh hoạ)
```
Hai metric then chốt: `UnderReplicatedPartitions` (|ISR| < |tất cả replica|, kỳ vọng 0) và `UnderMinIsrPartitionCount` (|ISR| < `min.insync.replicas`) [MON].

**⑤ Use case.** Chịu mất 1 broker/1 AZ mà không mất message đã ack (RF=3, `min.insync.replicas=2`, `acks=all` — xem B3).

**⑥ Trade-off.** (+) ít bản sao hơn majority quorum, throughput tốt, rejoin an toàn dù mất dữ liệu chưa flush. (−) latency commit theo replica chậm nhất trong ISR; khi ISR co lại còn 1 và `min.insync.replicas=1`, `acks=all` **vẫn thành công** nhưng độ bền chỉ còn 1 bản [DESIGN – Availability and Durability Guarantees]. Kafka "vẫn khả dụng khi node lỗi sau một khoảng failover ngắn, nhưng có thể không khả dụng khi network partition" [DESIGN].

**⑦ Lỗi thường gặp.**
- Nghĩ "ISR = các replica đã nhận message này". Sai: ISR là tập replica *đủ mới theo điều kiện thời gian*, không phải theo từng message.
- Đặt `replica.lag.time.max.ms` quá thấp → ISR "nhấp nháy" (shrink/expand) khi GC pause/IO spike; quá cao → follower chậm giữ ISR lâu, làm chậm commit (🧠 Suy luận từ định nghĩa điều kiện (b)).
- Bỏ qua `fail/recover` model: Kafka **không** xử lý lỗi Byzantine [DESIGN].

---

## B2. Leader epoch & truncation (KIP-101, KIP-320)

**① Định nghĩa.** **Leader Epoch**: số nguyên 32-bit tăng đơn điệu, đại diện một *giai đoạn leader liên tục* của một partition; được gắn vào mọi message. **Leader Epoch Start Offset**: offset đầu tiên của epoch mới [KIP-101]. Mỗi replica giữ vector `[LeaderEpoch => StartOffset]` (lưu trong file) và dùng nó **thay cho HW** để quyết định truncate [KIP-101]. Trong định dạng batch, epoch nằm ở `partitionLeaderEpoch` [MSGFMT].

**② Cơ chế — vì sao truncate theo HW là sai.** KIP-101 mô tả hai kịch bản lỗi của giao thức cũ [KIP-101]:

*Scenario 1 — mất dữ liệu khi truncate theo HW rồi đổi leader ngay.* Hai broker A (follower) và B (leader). A fetch được m2 nhưng **chưa** được xác nhận committed (HW của A chưa vượt m2 vì HW lan truyền chậm một vòng RPC). A restart → **truncate về HW** (bỏ m2) rồi fetch lại từ B. Nếu *đúng lúc đó* B chết và A lên leader thì **m2 mất vĩnh viễn** (dù B có quay lại hay không) — dù m2 đã có thể là message "committed" ở phía producer.

*Scenario 2 — phân kỳ replica sau nhiều lỗi cứng* (mất điện cả hai): vì flush bất đồng bộ nên sau crash các máy có thể lệch nhau số lượng message tuỳ ý; replica nào lên leader cũng được → có thể mất dữ liệu (nằm trong hợp đồng độ bền n-1) *nhưng còn tệ hơn*: log hai replica **phân kỳ** (cùng offset khác nội dung), và với compressed message set có thể khiến replica không thể tiến triển (offset của một compressed set ở replica này trỏ giữa một set ở replica kia) [KIP-101].

*Cách sửa:* khi follower khởi tạo/đổi leader, nó gửi **LeaderEpochRequest** tới leader để hỏi "epoch của tôi kết thúc ở offset nào" → leader trả **Leader Epoch Start Offset của epoch kế tiếp** (hoặc LEO nếu không có epoch kế tiếp) → follower **truncate tới offset đó** chứ không truncate theo HW [KIP-101]. Khi một replica trở thành leader, nó *thêm epoch mới + LEO hiện tại vào cuối file epoch-sequence và flush*, rồi gắn epoch mới lên mọi message set mới [KIP-101].

**③ Tương tác.** Epoch còn được tiêu thụ ở phía consumer: **KIP-320** ("Allow fetchers to detect and handle log truncation") cho phép bên fetch (consumer) phát hiện log đã bị truncate sau failover thay vì âm thầm đọc sai [KIP-320]. Theo KIP: phần broker (cải thiện fencing) phát hành ở **2.1.0**, phần client phát hiện truncation & reset ở **2.3.0**; với unclean leader election, consumer đang đọc cuối log có thể gặp out-of-range và dùng `auto.offset.reset` → nên xử lý bằng cơ chế phát hiện truncation thay vì reset mù quáng [KIP-320] (⚠️ chi tiết RPC `OffsetsForLeaderEpoch` phía client chưa đọc kỹ). Và `partitionLeaderEpoch` **không** nằm trong CRC để broker khỏi tính lại CRC khi gán epoch [MSGFMT].

**④ Ví dụ suy luận (nên tự vẽ khi phỏng vấn).** Epoch 0: leader B ghi offset 0..9. Failover → A lên leader, **epoch 1 bắt đầu tại offset 8** (A chỉ có 0..7). B quay lại, hỏi epoch của nó (0) → A trả "epoch 0 kết thúc ở 8" → B truncate bỏ offset 8,9 (chưa từng committed) rồi fetch tiếp từ 8 theo epoch 1. (Ví dụ minh hoạ do biên soạn; cơ chế theo [KIP-101].)

**⑤ Use case.** Là nền tảng để failover không mất message committed và không phân kỳ log — chạy ngầm, không phải cấu hình.

**⑥ Trade-off.** Thêm file epoch & một RPC khi khởi tạo follower, đổi lấy tính đúng đắn; KIP nêu các giải pháp "đơn giản" khác (chờ follower tiến HW trước khi leader tiến HW; hoặc không truncate cho tới khi fetch trả về) đều tốn thêm một RTT hoặc không giải quyết scenario 2 [KIP-101].

**⑦ Lỗi thường gặp (khi trả lời).** Nói "follower truncate về HW" như thể là hành vi hiện tại → đó là hành vi **cũ** (legacy); phải nói được vì sao nó lỗi và epoch sửa thế nào.

---

## B3. Ma trận độ bền: `acks` × `min.insync.replicas` × `replication.factor`

**① Định nghĩa các núm vặn.**
- `acks` (producer, mặc định **`all`**) [CFG-P]: `0` — không chờ ack (retries không có tác dụng; offset trả về -1); `1` — leader ghi vào log local rồi ack (leader chết ngay sau ack mà chưa replicate → mất); `all` (= `-1`) — leader chờ **toàn bộ ISR** hiện tại ack; đảm bảo không mất chừng nào còn một in-sync replica sống [CFG-P].
- `min.insync.replicas` (topic/broker, mặc định **1**) [CFG-T]: số replica in-sync tối thiểu (tính cả leader) để một ghi `acks=all` được chấp nhận. Nếu ISR < giá trị này, producer nhận `NotEnoughReplicas` hoặc `NotEnoughReplicasAfterAppend` [CFG-T].
- `replication.factor` (RF): `default.replication.factor` mặc định **1** [CFG-B].
- `unclean.leader.election.enable` (mặc định **false**) [CFG-T].

**② Cơ chế — điểm tinh tế hay bị hỏi.** Tài liệu nhấn mạnh: *"acknowledgement by all replicas" không có nghĩa toàn bộ tập replica được gán đều đã nhận* — chỉ là **toàn bộ ISR hiện tại**. Ví dụ tài liệu: topic RF=2, một replica chết (ISR còn 1) thì ghi `acks=all` **vẫn thành công**, và có thể mất nếu replica còn lại chết nốt [DESIGN – Availability and Durability Guarantees]. Do đó cần `min.insync.replicas` để chặn tình huống này. Ngoài ra, nếu ISR chứa đủ 3 replica của RF=3 thì **cả ba** phải ack dù `min.insync.replicas` nhỏ hơn 3 [CFG-T].

**Bảng kịch bản** (🧠 suy ra trực tiếp từ các câu có nguồn ở trên; giả sử `acks=all`, `enable.idempotence=true`):

| RF | `min.insync.replicas` | ISR hiện tại | Ghi có thành công? | Mất 1 broker thêm — mất dữ liệu đã ack? |
|---|---|---|---|---|
| 3 | 2 | 3 | Có (chờ cả 3 ack) | Không (còn ≥ 2 bản) |
| 3 | 2 | 2 | Có (chờ 2 ack) | Dữ liệu đã ack **không mất** (còn 1 bản đầy đủ), nhưng ISR còn 1 < 2 nên các ghi mới bị từ chối cho tới khi có replica quay lại ISR |
| 3 | 2 | 1 | **Không** (`NotEnoughReplicas`) — partition **đọc được, không ghi được** | — |
| 3 | 1 | 1 | Có, nhưng độ bền chỉ 1 bản | **Có thể mất** nếu broker duy nhất chết |
| 2 | 1 | 1 | Có | **Có thể mất** (ví dụ trong [DESIGN]) |
| 1 | 1 | 1 | Có | Mất nếu broker mất đĩa |

**Cấu hình khuyến nghị cho dữ liệu quan trọng (payment/ledger):** RF=3, `min.insync.replicas=2`, producer `acks=all` + `enable.idempotence=true`, `unclean.leader.election.enable=false`, rải replica qua ≥3 rack/AZ (B6). Đánh đổi: khi 2 trong 3 replica không sẵn sàng thì **từ chối ghi** — ưu tiên consistency/durability hơn availability của luồng ghi [DESIGN – Availability and Durability Guarantees: "reduces availability since the partition will be unavailable for writes if ISR < minimum"].

**③ Tương tác với producer retries.** `retries` mặc định 2147483647; thực tế giới hạn bởi `delivery.timeout.ms` (mặc định 120000 ms) — tổng thời gian tối đa từ lúc `send()` trả về tới khi báo thành công/thất bại, gồm chờ batch, chờ ack, và retry [CFG-P]. `request.timeout.ms` mặc định 30000 [CFG-P]. 🧠 Nên đặt `delivery.timeout.ms` ≥ `linger.ms + request.timeout.ms` (doc nói giá trị nên ≥ tổng các thành phần đó [CFG-P]).

**④ Ví dụ cấu hình.**
```properties
# broker/topic
default.replication.factor=3          # default là 1 [CFG-B] — KHÔNG đủ bền
min.insync.replicas=2
unclean.leader.election.enable=false  # default false [CFG-T]
# producer
acks=all
enable.idempotence=true
delivery.timeout.ms=120000
```

**⑤ Use case.** Payment/order → RF=3, min ISR=2. Log/metrics có thể chấp nhận mất → `acks=1` hoặc RF thấp hơn để giảm latency/chi phí. Cache rebuilt được → có thể bật unclean election để ưu tiên khả dụng [DESIGN].

**⑥ Trade-off.** Durability ↔ availability ↔ latency. `acks=all` chờ replica chậm nhất trong ISR; tài liệu thiết kế nêu commit "on the order of 10 ms" cho chế độ chờ commit [DESIGN – Message Delivery Semantics]. Min ISR cao hơn → bền hơn nhưng giảm khả năng ghi.

**⑦ Lỗi thường gặp.**
1. Để mặc định (RF=1, min ISR=1) cho topic quan trọng — `auto.create.topics.enable` mặc định `true` [CFG-B] và `default.replication.factor`=1 [CFG-B] dễ tạo topic không bền mà không ai để ý (🧠).
2. Đặt `min.insync.replicas = RF` → chỉ cần mất **một** broker là không ghi được.
3. Tin rằng `acks=all` cứu được khi `min.insync.replicas=1` và ISR co về 1.
4. Quên rằng `min.insync.replicas` chỉ có tác dụng với `acks=all` [DESIGN], [CFG-T].

---

## B4. Unclean leader election & Eligible Leader Replicas (KIP-966)

**① Định nghĩa.** Khi *mọi* replica trong ISR đều chết, Kafka phải chọn: (1) **chờ** một replica trong ISR sống lại (nhất quán, nhưng có thể không khả dụng lâu/vĩnh viễn nếu dữ liệu ISR đã mất) hoặc (2) bầu **replica đầu tiên sống lại dù không in-sync** (khả dụng, nhưng có thể mất message đã committed, log của nó thành "nguồn sự thật"). Mặc định từ 0.11.0.0 là cách (1); đổi bằng `unclean.leader.election.enable` [DESIGN – Unclean leader election]. Đây là bài toán availability vs consistency, không riêng Kafka [DESIGN].

**② Cơ chế ELR (≥ 4.0 opt-in, mặc định bật ở cluster mới từ 4.1) [ELR].**
- Điều kiện nền: quy tắc **"strict min ISR"** — HW của partition **không tiến được** nếu |ISR| < `min.insync.replicas`. Hệ quả: một số replica *không còn trong ISR* vẫn **an toàn để làm leader** (không thiếu dữ liệu đã committed).
- Controller KRaft lưu các replica đó trong field `Eligible Leader Replicas` của `PartitionRecord`. Thứ tự chọn leader: **(1)** nếu ISR không rỗng → chọn một replica trong ISR; **(2)** nếu ELR không rỗng → chọn một replica trong ELR không bị fenced; **(3)** chọn *last known leader* nếu nó unfenced (hành vi tương tự trước 4.0 khi mọi replica offline) [ELR].
- Bật ở 4.0: `eligible.leader.replicas.version=1`; hạ cấp an toàn bằng `=0`. Xem thông tin ELR qua API `DescribeTopicPartitions` / admin client [ELR].
- Khi ELR bật có các ràng buộc cấu hình: `min.insync.replicas` mức *cluster* được thêm nếu chưa có (bằng giá trị static của active controller) và không được xoá; cập nhật cấu hình này (kể cả giữ nguyên giá trị) sẽ **xoá toàn bộ ELR state**; `min.insync.replicas` mức *broker* bị gỡ & không được sửa — hãy đặt ở mức cluster; đổi `min.insync.replicas` của một topic cũng xoá ELR state của topic đó [ELR].

**③ Tương tác.** ELR + `min.insync.replicas` + `acks=all` cùng nhau thu hẹp tình huống phải chọn giữa "không khả dụng" và "unclean election". 🧠 Suy luận: ELR không thay thế hoàn toàn unclean election — nếu cả ISR và ELR đều không dùng được, vẫn rơi về bước (3) hoặc cấu hình unclean.

**④ Ví dụ.** Kiểm tra bằng admin client: describe topic → xem trường ELR (theo [ELR]).

**⑤ Use case.** Cluster production RF=3/min ISR=2 muốn giảm thời gian "partition offline" sau sự cố nhiều broker mà không phải bật unclean election.

**⑥ Trade-off.** Thêm trạng thái cần quản lý (ELR state) và ràng buộc cấu hình min ISR (không sửa ở mức broker). Lợi: tăng khả dụng mà không hy sinh tính đúng đắn.

**⑦ Lỗi thường gặp.** Cập nhật `min.insync.replicas` cluster-level "cho chắc" làm xoá ELR state ngoài ý muốn [ELR]; nhầm ELR với ISR.

---

## B5. KRaft & control plane

**① Định nghĩa & mục đích.** KRaft thay ZooKeeper bằng **quorum controller tự quản** lưu metadata trong một **event log** do chính Kafka replicate bằng Raft. Động cơ (KIP-500): quản lý metadata *mở rộng và vững hơn*, hỗ trợ nhiều partition hơn, đơn giản hoá triển khai; tránh sai lệch giữa trạng thái controller và ZooKeeper; thay vì controller *đẩy* thông báo cho broker, broker *tiêu thụ* metadata event từ log [KIP-500]. Từ 4.0 đây là **chế độ duy nhất** [UP40].

**② Cơ chế.**
- **Vai trò**: `process.roles` ∈ {`broker`, `controller`, `broker,controller` (combined)}. Combined đơn giản cho dev nhưng *không khuyến nghị cho môi trường quan trọng* vì không thể roll/scale controller tách biệt với broker [KRAFT].
- **Quorum controller**: chọn **3 hoặc 5** node; cần **đa số** còn sống; 3 controller chịu 1 lỗi, 5 chịu 2 lỗi. Mỗi controller là *active* hoặc *hot standby*; leader của quorum là active controller; metadata được giữ trong bộ nhớ ở mọi controller [KRAFT], [KIP-631].
- **Metadata log**: topic nội bộ `__cluster_metadata` có **một partition** do Raft quản lý (KIP-595) [KIP-631]; có **snapshot** (file `…checkpoint`) và công cụ `kafka-dump-log.sh` để giải mã segment/snapshot [KRAFT].
- **Khởi tạo**: phải `kafka-storage.sh random-uuid` → `format` với cluster id; Kafka **không còn tự format** thư mục trống như trước, vì tự format có thể che lỗi; lý do: nếu đa số controller khởi động với log rỗng, có thể bầu ra leader thiếu dữ liệu committed [KRAFT].
- **Dynamic quorum (≥ 4.1)**: `kraft.version=1`; dùng `controller.quorum.bootstrap.servers` (thay `controller.quorum.voters` đã deprecated) để thêm/bớt controller khi đang chạy; nâng version bằng `kafka-features.sh` [KRAFT]. Mọi broker/controller phải đặt `controller.quorum.bootstrap.servers` [KRAFT].
- **Vai trò controller với dữ liệu**: quản lý đăng ký broker; khi broker chết, bầu leader mới từ ISR (gom nhiều thay đổi) [DESIGN]. Trước KRaft: *bất kỳ broker nào* cũng có thể được bầu làm controller; KIP-631 chuyển sang pool nhỏ chuyên trách [KIP-631].

**③ Kiến trúc.**
```
 Controllers (3 hoặc 5) ── Raft ── __cluster_metadata (1 partition, snapshot)
        ▲ heartbeat (broker.session.timeout.ms=9s)        │ metadata records
        │                                                  ▼
   Brokers  ◀── tiêu thụ metadata event ───────────────────┘
        ▲
   Clients ── Metadata request (biết leader của từng partition)
```

**④ Ví dụ cấu hình tối thiểu (controller riêng)** — theo ví dụ trong [KRAFT]:
```properties
process.roles=controller
node.id=1
listeners=CONTROLLER://controller1.example.com:9093
controller.quorum.bootstrap.servers=controller1:9093,controller2:9093,controller3:9093
controller.listener.names=CONTROLLER
```
Lưu ý (4.4): `broker.id` deprecated → dùng `node.id` [BLOG44].

**⑤ Use case.** Cluster lớn nhiều partition (giảm thời gian controller failover/khởi động — 🧠 suy luận từ động cơ KIP-500), vận hành một hệ thống thay vì hai.

**⑥ Trade-off.** (+) bỏ phụ thuộc ZK, metadata scale tốt hơn, failover controller nhanh hơn (🧠). (−) phải hiểu thêm quorum controller; combined mode đánh đổi cô lập; nâng cấp/migrate từ ZK phức tạp (ZK-mode phải migrate *trước* khi lên 4.x [UP40]).

**⑦ Lỗi thường gặp.** Triển khai 2 hoặc 4 controller (không cải thiện khả năng chịu lỗi so với 1/3 — 🧠 suy ra từ "cần đa số"); dùng combined mode cho production; quên `kafka-storage format` hoặc dùng sai cluster id; nâng cấp từ ZK mà không qua bước migrate.

---

## B6. Kịch bản lỗi của broker & các cơ chế giảm thiểu

> *Mục này là phần ⑦ (lỗi & failure scenario) của B1–B5 gom thành một bảng tra cứu; các mục ①–⑥ (định nghĩa, cơ chế, kiến trúc, ví dụ, use case, trade-off) nằm ở B1–B5.*

| Tình huống | Điều gì xảy ra (cơ chế) | Tác động tới client | Nguồn |
|---|---|---|---|
| **Broker (leader) chết** | Controller mất session (heartbeat quá `broker.session.timeout.ms`) → loại khỏi ISR → bầu leader mới từ ISR (hoặc ELR); follower truncate theo leader epoch | Produce/fetch tới broker cũ lỗi (ví dụ `NotLeaderOrFollowerException`) → client refresh metadata & retry sang leader mới; có khoảng gián đoạn ngắn | [DESIGN], [ELR], [KIP-101], [UP40] |
| **Follower chậm / GC pause dài** | Quá `replica.lag.time.max.ms` bị loại khỏi ISR; khi bắt kịp thì vào lại | Nếu số replica trong ISR < `min.insync.replicas` → `acks=all` bị từ chối (`NotEnoughReplicas`) | [DESIGN], [CFG-B], [CFG-T] |
| **Network partition** | Kafka "có thể không khả dụng khi có network partition" | Phần client bị cô lập không ghi được; 🧠 broker bị cô lập khỏi controller bị coi là offline | [DESIGN] |
| **Mọi replica ISR chết** | Chờ ISR/ELR sống lại (mặc định) hoặc unclean election nếu bật | Partition offline cho tới khi có replica hợp lệ; unclean → có thể mất committed message | [DESIGN], [ELR] |
| **Mất cả rack/AZ** | `broker.rack` làm replica trải qua `min(#racks, RF)` rack khác nhau | Giữ được dữ liệu nếu RF ≥ 3 và 3 rack khác nhau | [OPS] |
| **Broker khởi động lại sau sự cố** | Chỉ là follower cho mọi partition của nó; `auto.leader.rebalance.enable=true` (mặc định) cố trả leadership cho *preferred replica* (replica đầu danh sách) | Tạm thời broker đó không phục vụ đọc/ghi leader → mất cân bằng cho tới khi preferred election | [OPS] |
| **Crash không flush** | Broker khởi động lại kiểm tra CRC các segment chưa biết đã fsync, dựng lại offset index; tham gia lại ISR chỉ sau khi đồng bộ đầy đủ | Thời gian recovery tăng theo số segment/partition (🧠) | [HW], [DESIGN] |
| **Một thư mục log (ổ đĩa) hỏng** | Broker báo cho controller thư mục log đã hỏng; nếu không báo được quá `log.dir.failure.timeout.ms` (mặc định 30 s) thì broker tự dừng. Có metric `OfflineLogDirectoryCount` và `LogDirectoryOffline` để cảnh báo (cơ chế dời replica sang thư mục/broker khác: ⚠️ CHƯA KIỂM CHỨNG) | Partition có replica trên thư mục hỏng mất replica đó (🧠 các partition khác trên broker vẫn chạy nếu dùng nhiều thư mục) | [CFG-B], [MON] |
| **Controller (KRaft) chết** | Một controller standby lên active (cần đa số quorum) | Thay đổi metadata (tạo topic, election) tạm dừng trong lúc bầu; dữ liệu đã có tiếp tục chạy (🧠) | [DESIGN], [KRAFT] |

**Follower fetching (KIP-392):** cho phép consumer đọc từ replica *gần nhất* (ví dụ cùng AZ) để giảm chi phí/ băng thông cross-AZ; vẫn chỉ trả dữ liệu committed vì HW được truyền qua fetch response, nên **latency có thể cao hơn** do độ trễ lan truyền HW; chọn replica qua plugin `replica.selector.class`; client đặt `client.rack` [KIP-392], [CFG-C].

**Câu hỏi tổng kết khi tự kiểm tra:** (1) "Vì sao `acks=all` + `min.insync.replicas=1` có thể mất dữ liệu?" (2) "Vẽ lại scenario 1 của KIP-101." (3) "ELR giải quyết vấn đề gì mà ISR chưa giải quyết?" — đáp án ở Phần F.


---

# PHẦN C — CLIENT: PRODUCER, CONSUMER, CONSUMER GROUP

> Ghi chú nguồn mã: các tham chiếu `[SRC-*]` là file trong `apache/kafka` nhánh `trunk` được tải ngày 13/12/2026 (xem Phụ lục A). `trunk` **có thể khác tag 4.4.0** ở chi tiết; chỉ dùng để xác nhận *tên class và cơ chế*, không dùng để suy ra số dòng/giá trị mặc định.

## C1. Producer internals

**① Định nghĩa & mục đích.** `KafkaProducer` gửi record bất đồng bộ tới leader của partition. Nó **thread-safe** và dùng chung một instance giữa các thread thường nhanh hơn dùng nhiều instance [SRC-KP]. Mục tiêu thiết kế: gom batch để đạt throughput, vẫn cho phép chọn mức đảm bảo độ bền bằng `acks` [DESIGN – The Producer].

**② Cơ chế & luồng thực thi.**
```
 app thread                                   Sender thread (Runnable)
 ──────────                                   ─────────────────────────
 send(record)                                 loop: runOnce()
  ├─ serialize key/value                       ├─ (nếu transactional) xử lý request giao dịch trước
  ├─ chọn partition                            ├─ sendProducerData():
  └─ RecordAccumulator.append()                │    1) accumulator.ready()  -> node nào có batch sẵn sàng
        │  mỗi partition 1 deque ProducerBatch  │    2) (không biết leader -> request metadata)
        │  bộ nhớ lấy từ BufferPool (buffer.memory) │ 3) accumulator.drain() -> gom batch theo node, ≤ max.request.size
        ▼                                       │    4) nếu guaranteeMessageOrder: mute các partition đã drain
   Future/Callback  ◀───── response ────────────┘    5) hết hạn batch (delivery.timeout.ms) -> fail
                                                client.poll(...)  // network I/O
```
Nguồn: [SRC-SENDER] (`runOnce`, `sendProducerData`), [SRC-RA] (`ready`, `drain`, `BufferPool`, `ProducerBatch`), [SRC-KP]. `guaranteeMessageOrder` được truyền vào `Sender` là `maxInflightRequests == 1` [SRC-KP] — tức khi `max.in.flight.requests.per.connection=1`, partition bị **mute** cho tới khi request trả về; còn khi >1, thứ tự được bảo vệ bằng cơ chế idempotence (C2).

**Các núm vặn chính** (default theo 4.4 [CFG-P]):

| Config | Default | Vai trò |
|---|---|---|
| `batch.size` | 16384 | Kích thước tối đa batch/partition; đạt ngưỡng thì gửi ngay |
| `linger.ms` | **5** (từ 4.0; trước đó 0) | Chờ tối đa bao lâu để gom thêm record; "batch.size hoặc linger.ms, cái nào tới trước"; backpressure từ broker có thể làm linger thực tế dài hơn |
| `buffer.memory` | 33554432 (32 MiB) | Bộ nhớ đệm tổng; đầy thì `send()` **chặn** tối đa `max.block.ms` (60000) rồi ném lỗi |
| `compression.type` | `none` | `none/gzip/snappy/lz4/zstd`; nén **cả batch** |
| `acks` | `all` | xem B3 |
| `retries` | 2147483647 | Giới hạn thực tế bởi `delivery.timeout.ms` |
| `delivery.timeout.ms` | 120000 | Trần thời gian từ `send()` tới báo thành công/thất bại (gồm chờ batch + chờ ack + retry) |
| `request.timeout.ms` | 30000 | Chờ response của một request |
| `retry.backoff.ms` | 100 | Nghỉ giữa các lần retry |
| `max.request.size` | 1048576 | Trần kích thước request (đồng thời giới hạn record lớn nhất) |
| `max.in.flight.requests.per.connection` | 5 | Request chưa ack tối đa trên một connection |
| `partitioner.adaptive.partitioning.enable` | true | Thiên về partition trên broker nhanh hơn khi không có key |
| `partitioner.availability.timeout.ms` | 0 (tắt) | Coi partition "không khả dụng" nếu broker không xử lý produce quá thời gian này |

- **Chọn partition** [CFG-P `partitioner.class`], [SRC-BIP]: có `partition` chỉ định → dùng; có key → hash(key); không có cả hai → **sticky partition**, chỉ đổi sau khi đã đẩy ≥ `batch.size` byte tới partition hiện tại (kèm adaptive theo hiệu năng broker). Từ 4.0 `DefaultPartitioner` và `UniformStickyPartitioner` bị gỡ [UP40].
- **Nén**: thực hiện ở client theo batch → tiết kiệm băng thông (đặc biệt cross-DC) và đĩa; broker thường giữ nguyên định dạng nén (🧠). Lý do nén batch thay vì từng message: phần lớn độ dư thừa nằm giữa các message cùng loại [DESIGN – End-to-end Batch Compression].

**③ Tương tác thành phần.** Producer lấy metadata từ bất kỳ broker nào để biết leader, rồi nói chuyện *trực tiếp* với leader [DESIGN – The Producer]. Khi leader đổi → lỗi kiểu `NotLeaderOrFollowerException` [UP40] → refresh metadata → retry (nằm trong retries/`delivery.timeout.ms`).

**④ Ví dụ cụ thể (Java).**
```java
Properties p = new Properties();
p.put("bootstrap.servers", "b1:9092,b2:9092");
p.put("key.serializer",   "org.apache.kafka.common.serialization.StringSerializer");
p.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
p.put("acks", "all");                  // default 'all' [CFG-P]
p.put("enable.idempotence", "true");   // default true từ 3.0 [SRC-KP]
p.put("compression.type", "lz4");
try (var producer = new KafkaProducer<String,String>(p)) {
    producer.send(new ProducerRecord<>("orders", orderId, json), (meta, ex) -> {
        if (ex != null) { /* quyết định: log + DLQ/alert; KHÔNG tự re-send mù quáng */ }
    });
    producer.flush();
}
```
(Minh hoạ; API chuẩn của `KafkaProducer`/`ProducerRecord` — xác nhận class tồn tại ở [SRC-KP]; code snippet này chưa được biên dịch trong phiên biên soạn.)

**⑤ Use case.** Ghi event nghiệp vụ (đặt key = aggregate id để giữ thứ tự), ghi log thông lượng cao (batch lớn + nén), gửi có transaction (D2).

**⑥ Ưu/nhược & trade-off.**
- `linger.ms` ↑ + `batch.size` ↑ → throughput ↑, latency ↑ nhẹ (4.0 đổi default lên 5 ms vì lợi ích batch thường bù lại độ trễ [CFG-P], [UP40]).
- Nén ↑ → CPU client ↑, băng thông/đĩa ↓.
- `acks=all` + min ISR → bền hơn, latency cao hơn (B3).
- `max.in.flight` ↑ → pipelining tốt hơn nhưng **chỉ an toàn thứ tự khi bật idempotence** (C2).

**⑦ Lỗi thường gặp.**
1. **Gọi `send()` rồi bỏ qua kết quả** → mất lỗi; luôn xử lý callback/Future.
2. **Re-send ở tầng ứng dụng khi `send()` lỗi** → tạo duplicate không dedupe được (idempotence chỉ dedupe *retry nội bộ của client*) [SRC-KP]: "app-level re-sends cannot be de-duplicated".
3. `buffer.memory` đầy (broker chậm) → `send()` block tới `max.block.ms` → lỗi/timeout ở thread request (REST thread bị treo — lỗi hay gặp với backend đồng bộ).
4. Đặt `delivery.timeout.ms` nhỏ hơn `linger.ms + request.timeout.ms` [CFG-P] → cấu hình không hợp lệ/ không hợp lý.
5. Tạo `KafkaProducer` cho **mỗi request** (tốn connection, mất batching) — nên dùng singleton (🧠, dựa trên [SRC-KP] "sharing a single instance is faster").

---

## C2. Idempotent producer & thứ tự (ordering)

**① Định nghĩa & mục đích.** Cho phép retry nội bộ mà **không tạo duplicate** và **giữ thứ tự** trong từng partition. `enable.idempotence` mặc định `true` từ Kafka 3.0 (KIP-679); khi bật, `retries` mặc định MAX_INT và `acks` mặc định `all` [SRC-KP], [KIP-679], [CFG-P]. Yêu cầu: `max.in.flight.requests.per.connection ≤ 5`, `retries > 0`, `acks=all` [CFG-P].

**② Cơ chế.**
- Broker cấp cho producer một **PID (producer id)** + **epoch**; producer đánh **sequence number theo từng (PID, partition)**, bắt đầu từ 0, tăng đơn điệu; broker giữ trong bộ nhớ sequence cuối của từng cặp. Broker **từ chối** request nếu sequence **không bằng đúng "cuối cùng + 1"**: sequence thấp hơn → lỗi duplicate (producer bỏ qua được), cao hơn → lỗi out-of-sequence [KIP-98]. PID/epoch/baseSequence nằm ngay trong record batch header [MSGFMT].
- **Vì sao tối đa 5 in-flight?** Broker chỉ nhớ **tối đa 5 batch gần nhất** của mỗi producer để dedupe; vượt 5 thì batch cũ có thể bị loại khỏi bộ nhớ [CFG-P `max.in.flight…`]. (Trong code broker, `ProducerStateEntry` giữ hàng đợi `batchMetadata` của producer [SRC-PSE].)
- **Giữ thứ tự khi retry**: khi một batch đã có sequence bị retry, `RecordAccumulator` **không drain batch mới** của partition đó cho tới khi batch "đầu hàng" xong — "effectively reduces our in-flight request count to 1" [SRC-RA `shouldStopDrainBatchesForPartition`]. Nhờ đó pipelining tối đa 5 request nhưng vẫn đúng thứ tự.
- Không bật idempotence + `max.in.flight > 1` + có retry → **có nguy cơ đảo thứ tự** sau một lần gửi lỗi [CFG-P].
- **Giới hạn phạm vi:** chỉ bảo đảm **trong một session của producer** [SRC-KP]. Producer restart → PID mới → không dedupe được với phiên cũ. Muốn xuyên session phải dùng `transactional.id` (D2).

**③ Tương tác.** `transactional.id` được set → idempotence tự bật cùng các config phụ thuộc [SRC-KP]. Trong code client, `TransactionManager` quản lý PID/epoch/sequence và trạng thái transaction (D2) [SRC-TM].

**④ Ví dụ suy luận — retry không tạo duplicate.** Producer gửi batch seq=10..14 → broker ghi thành công nhưng response bị mất (network) → producer timeout & retry cùng batch (vẫn seq=10..14) → broker thấy sequence ≤ last → trả "duplicate", producer coi như thành công; log chỉ có một bản. (Diễn giải của biên soạn từ [KIP-98].)

**⑤ Use case.** Mọi producer nghiêm túc: mặc định bật. Đặc biệt khi cần thứ tự theo key với throughput cao (in-flight 5).

**⑥ Trade-off.** Gần như miễn phí về hiệu năng (🧠), đổi lại ràng buộc `acks=all` & in-flight ≤ 5; KIP-679 nêu lý do trì hoãn đổi default tới 3.0: để cộng đồng kịp nâng broker trước (ACL `IDEMPOTENT_WRITE` đã được nới thành `WRITE` từ 2.8) [KIP-679].

**⑦ Lỗi thường gặp.**
- Tưởng idempotence = exactly-once end-to-end. Sai: nó chỉ chống duplicate do retry *trong session*, không bao phủ consumer, không bao phủ restart, không bao phủ side-effect ngoài Kafka.
- Đặt `retries=0` hoặc `acks=1` cùng `enable.idempotence=true` → xung đột cấu hình [CFG-P].
- Tin rằng tăng `max.in.flight` lên 10 cho nhanh hơn — vượt giới hạn 5 mà idempotence cần [CFG-P].
- Sau `send()` lỗi dù đã retry vô hạn (ví dụ batch hết hạn trong buffer), tài liệu khuyến nghị **đóng producer và kiểm tra message cuối đã ghi** để tránh duplicate, thay vì gửi lại bừa [SRC-KP].

---

## C3. Consumer, offset và vòng lặp `poll`

**① Định nghĩa & mục đích.** Consumer *kéo* record theo vị trí (offset) của nó trong từng partition; vị trí là "offset của message **kế tiếp** sẽ đọc" [DESIGN – Consumer Position]. Offset đã commit được lưu trong topic nội bộ **`__consumer_offsets`** [OPS]; **committed position** là offset cuối cùng được lưu an toàn — nếu consumer chết, người thay thế bắt đầu từ đó [SRC-KC]. `KafkaConsumer` **không thread-safe** [SRC-KC].

**② Cơ chế & luồng.** Với consumer *classic*, mỗi lần `poll()` thực hiện: `updateAssignmentMetadataIfNeeded` (→ `coordinator.poll`: tham gia/duy trì group, nhận assignment) rồi `pollForFetches` (gửi/nhận fetch, trả record); auto-commit chạy bất đồng bộ trong poll (`maybeAutoCommitOffsetsAsync`) [SRC-CKC]. Với consumer dùng protocol KIP-848, `AsyncKafkaConsumer` xử lý qua một **background thread** (`ConsumerNetworkThread`) và `ApplicationEventHandler` — "improved threading model" [SRC-AKC], [RB].

**Liveness & phát hiện lỗi** [SRC-KC – Detecting Consumer Failures], [CFG-C]:
- *Heartbeat* định kỳ tới coordinator; không có heartbeat trong `session.timeout.ms` (mặc định **45000** ms) → coi là chết, partition được gán lại. `heartbeat.interval.ms` mặc định 3000, thường ≤ 1/3 session timeout.
- *Livelock* (vẫn heartbeat nhưng không xử lý): `max.poll.interval.ms` (mặc định **300000** ms) — nếu không `poll()` trong khoảng này, client **chủ động rời group** để người khác nhận partition; lúc đó `commitSync()` có thể ném `CommitFailedException` — cơ chế đảm bảo "chỉ thành viên đang hoạt động mới commit được offset" [SRC-KC]. Trong code: "consumer poll timeout has expired" → `maybeLeaveGroup` [SRC-AC].
- `max.poll.records` (500) giới hạn số record mỗi `poll` để dự đoán thời gian xử lý mỗi vòng; tăng `max.poll.interval.ms` cho phép xử lý lâu hơn nhưng **làm chậm rebalance** vì consumer chỉ tham gia rebalance bên trong `poll()` [SRC-KC].

**Fetch tuning** [CFG-C]: `fetch.min.bytes`=1, `fetch.max.wait.ms`=500, `fetch.max.bytes`=52428800 (50 MiB), `max.partition.fetch.bytes`=1048576 (1 MiB). Broker giữ request fetch (long-poll) cho đến khi đủ `fetch.min.bytes` hoặc hết `fetch.max.wait.ms` — cách Kafka tránh busy-wait của mô hình pull [DESIGN – Push vs. pull].

**Commit offset**:
- `enable.auto.commit` mặc định **true**, mỗi 5000 ms [CFG-C] → ngữ nghĩa *at-least-once* **với điều kiện** xử lý xong batch trước lần `poll` kế tiếp [SRC-KC].
- Commit thủ công: `commitSync()` (chặn, an toàn) hoặc `commitAsync()`.
- `auto.offset.reset` (mặc định `latest`; `earliest`, `none`, `by_duration:…`) chỉ áp dụng khi **chưa có offset** hoặc offset không còn tồn tại [CFG-C].
- Offset đã commit **hết hạn**: `offsets.retention.minutes` mặc định 10080 (7 ngày) [CFG-B] (điều kiện chính xác tính từ lúc nào: xem mô tả config).
- `isolation.level` mặc định `read_uncommitted`; `read_committed` chỉ trả tới **LSO** (Last Stable Offset = trước offset của transaction đang mở đầu tiên), nên không đọc tới HW khi còn transaction mở [CFG-C].

**③ Tương tác.** Coordinator của một group là broker đang là leader của partition `abs(hash(group.id)) % số_partition_của___consumer_offsets` [SRC-GCS `partitionFor`] — vì vậy **không bao giờ tăng partition của `__consumer_offsets`** [OPS].

**④ Ví dụ — at-least-once chuẩn.**
```java
props.put("enable.auto.commit", "false");
try (var c = new KafkaConsumer<String,String>(props)) {
  c.subscribe(List.of("orders"));
  while (running) {
    var recs = c.poll(Duration.ofMillis(500));
    for (var r : recs) handleIdempotently(r);   // xử lý TRƯỚC
    c.commitSync();                             // commit SAU  => at-least-once
  }
}
```
Đảo thứ tự (commit rồi xử lý) → *at-most-once* [DESIGN – Message Delivery Semantics].

**⑤ Use case.** Xử lý event từng bước với retry; batch ETL (xử lý cả batch rồi commit); replay (seek về offset cũ để chạy lại sau khi sửa bug) [DESIGN – Consumer Position].

**⑥ Trade-off.** Commit thường xuyên → ít duplicate khi restart nhưng tốn request; commit thưa → hiệu quả hơn nhưng duplicate nhiều hơn. `commitSync` mỗi record rất chậm; thường commit theo batch/partition (🧠).

**⑦ Lỗi thường gặp.**
1. Xử lý một batch lâu hơn `max.poll.interval.ms` → bị đá khỏi group → rebalance → batch bị xử lý lại bởi consumer khác (duplicate) và commit của consumer cũ bị từ chối [SRC-KC].
2. Dùng auto-commit nhưng xử lý bất đồng bộ (đẩy sang thread pool): offset được commit trước khi xử lý xong → **mất message khi crash** (🧠 hệ quả của việc commit theo `poll`; điều kiện "xử lý xong trước poll kế tiếp" ở [SRC-KC]).
3. Dùng `KafkaConsumer` từ nhiều thread [SRC-KC].
4. Commit offset của record *vừa xử lý* thay vì *offset kế tiếp* (off-by-one) — vị trí = offset message kế tiếp [DESIGN] (🧠 lỗi suy ra).
5. `auto.offset.reset=latest` cho group mới → bỏ qua dữ liệu cũ mà không hay biết (default `latest` [CFG-C]).

---

## C4. Consumer group & rebalance (Classic → Cooperative → KIP-848)

**① Định nghĩa & mục đích.** Consumer group chia các partition của topic cho các consumer trong cùng `group.id`, mỗi partition tại một thời điểm chỉ thuộc **một** consumer trong group → vừa có thứ tự theo partition vừa scale ngang [DESIGN – Consumer Position], [DESIGN – The Share Consumer]. **Rebalance** là quá trình phân phối lại partition khi thành viên/đăng ký/số partition đổi.

**② Cơ chế — ba thế hệ.**

*(a) Classic – Eager (JoinGroup/SyncGroup).* Mọi consumer **thu hồi toàn bộ partition** → JoinGroup → leader của group (một consumer) tính assignment bằng assignor phía client → SyncGroup phân phát. Có một **global synchronization barrier**: cả group dừng xử lý trong lúc rebalance [RB: KIP-848 "no longer relies on a global synchronization barrier"]. Tham số rebalance trong request: `sessionTimeoutMs`, `rebalanceTimeoutMs` [SRC-AC]. Assignor mặc định `[RangeAssignor, CooperativeStickyAssignor]` — dùng Range, nhưng cho phép nâng lên CooperativeSticky bằng **một lần rolling bounce** (bỏ Range khỏi danh sách) [CFG-C].

*(b) Classic – Cooperative sticky (KIP-429, incremental).* Chỉ thu hồi những partition **thực sự phải chuyển**, các consumer khác tiếp tục xử lý partition cũ; KIP-429 đặt tên "Kafka Consumer Incremental Rebalance Protocol" [KIP-429]. Cơ chế: member nào vừa bị thu hồi partition sẽ **rejoin và kích hoạt vòng rebalance thứ hai** để partition vừa thu hồi được giao cho chủ mới — *barrier không biến mất mà được dời đi*, đổi lại tránh phải thu hồi toàn bộ partition của mọi consumer [CF-COOP], [KIP-429].

*(c) KIP-848 – giao thức `consumer` (GA từ 4.0; opt-in `group.protocol=consumer`)* [RB], [KIP-848]:
- **Fully incremental**, không còn global sync barrier; "an assignment không đổi thì consumer không bị ảnh hưởng gì" [KIP-848].
- Coordinator **tính assignment ở phía server** (assignor `uniform` mặc định, hoặc `range`; chọn bằng client config `group.remote.assignor`); bảng ánh xạ: `RangeAssignor→range`; `CooperativeSticky/Sticky/RoundRobin→uniform` [RB], [CFG-C].
- Heartbeat/session do **server** quy định: `group.consumer.heartbeat.interval.ms` (5000) và `group.consumer.session.timeout.ms` (45000) [CFG-B]. Các config client `heartbeat.interval.ms`, `session.timeout.ms`, `partition.assignment.strategy` và API `enforceRebalance()` **không dùng được** khi bật protocol mới [RB].
- API mới `ConsumerGroupHeartbeat`: assignment được *piggyback* lên heartbeat [KIP-848].
- Regex subscription (`subscribe(SubscriptionPattern)`, RE2J) được **đánh giá phía server** [RB].
- **Giới hạn hiện tại (4.4):** assignor phía client không được hỗ trợ; rack-aware assignment chưa hỗ trợ đầy đủ (KAFKA-19387) [RB].
- **Migrate:** *offline* (tắt hết consumer, bật lại với `group.protocol=consumer`; group tự chuyển Classic↔Consumer khi rỗng) hoặc *online* (rolling với `group.protocol=consumer`; chỉ khả thi nếu assignor classic không nhúng custom metadata) [RB]. Khi đã dùng protocol mới, cluster chỉ hạ cấp được tới ≥ 3.4.1 [UP40].
- **Roadmap** (KIP-1274): 3.7 EA → 4.0 GA → **5.0** KafkaConsumer mặc định `consumer` → **6.0** KafkaConsumer chỉ còn `consumer` (broker vẫn hỗ trợ Classic) [RB].

*Static membership (KIP-345, từ 2.3)* [DESIGN – Static Membership]: member cung cấp `group.instance.id` bền vững → restart/deploy không đổi membership nên **không kích hoạt rebalance** (trong thời hạn session timeout). Id trùng giữa hai instance → broker fence instance mới bằng `FencedInstanceIdException`. Với `group.instance.id` ≠ null mà vượt `max.poll.interval.ms`, partition **không** chuyển ngay mà chờ hết session timeout (giống static member đã tắt) [CFG-C].

**③ Kiến trúc.** Group coordinator (trên broker) + (classic) một consumer làm group leader tính assignment; (KIP-848) coordinator tính, có thể uỷ nhiệm client assignor trong thiết kế KIP nhưng 4.4 chưa hỗ trợ [KIP-848], [RB]. Trạng thái group classic: `PreparingRebalance`, `CompletingRebalance`, `Stable`, `Dead`, `Empty` (xuất hiện trong tên metric 4.4 [UP44]).

**④ Ví dụ cấu hình.**
```properties
# Bật protocol mới (client Java ≥ 4.0; broker ≥ 4.0 đã finalize nâng cấp — server tự bật protocol khi finalize [UP40])
group.protocol=consumer
group.remote.assignor=uniform
# Classic + giảm rebalance khi deploy:
# group.protocol=classic
# group.instance.id=orders-consumer-1      # static membership
# partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

**⑤ Use case.** Scale xử lý theo số partition; deploy rolling không gây "stop-the-world"; Kafka Streams/Connect dựa trên cùng cơ chế group (E2–E3).

**⑥ Trade-off.** Eager: đơn giản nhưng dừng toàn group; Cooperative: giảm gián đoạn, nhưng migrate/assignor phức tạp hơn; KIP-848: nhẹ client, ít gián đoạn, nhưng 4.4 còn giới hạn (client assignor, rack-aware) và phụ thuộc client library hỗ trợ (Java ≥ 4.0, librdkafka & franz-go có hỗ trợ theo README của họ — E9). Số consumer hữu ích **bị chặn bởi số partition** (consumer thừa ở trạng thái rảnh) — share groups giải quyết điểm này (C5).

**⑦ Lỗi thường gặp & chẩn đoán "rebalance storm".**
| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| Rebalance liên tục, lag tăng | Xử lý một batch > `max.poll.interval.ms`; GC pause > session timeout; deploy rolling làm member join/leave | Giảm `max.poll.records`, tăng `max.poll.interval.ms` hợp lý, tách xử lý nặng; dùng static membership/cooperative/KIP-848 [SRC-KC], [DESIGN] |
| `CommitFailedException` | Consumer đã bị loại khỏi group do quá hạn poll | Rút ngắn thời gian xử lý mỗi vòng [SRC-KC] |
| `FencedInstanceIdException` | Hai instance dùng cùng `group.instance.id` | Đảm bảo id duy nhất mỗi instance [DESIGN] |
| Consumer "rảnh" | Số consumer > số partition (consumer group) | Tăng partition (cân nhắc remap key) hoặc dùng share group (C5) |
Metric hữu ích phía consumer: `rebalance-latency-avg`, `commit-latency-avg`, `records-lag-max` (lưu ý: lag tính theo *current offset*, không phải committed offset) [MON].

---

## C5. Share groups — "Queues for Kafka" (KIP-932, production-ready từ 4.2)

**① Định nghĩa & mục đích.** Share group là *loại group thứ hai* bên cạnh consumer group, cho workload kiểu queue: nhiều consumer **cùng ăn** các record, một partition có thể giao cho **nhiều consumer**, số consumer **có thể vượt** số partition, **ack từng record**, đếm số lần giao để tự xử lý record không xử lý được [DESIGN – The Share Consumer], [KIP-932]. Production-ready ở 4.2 [BLOG42].

**② Cơ chế.**
- Record được giao với **acquisition lock** có thời hạn (mặc định **30 s**, cấu hình bằng group config `share.record.lock.duration.ms`, broker `group.share.record.lock.duration.ms`; khoảng hợp lệ 1000–3600000 ms) [DESIGN], [CFG-G], [CFG-B]. Trong lúc lock, các consumer khác trong cùng share group không thấy record đó.
- Consumer xử lý record theo 5 cách: **Acknowledge** (thành công), **Release** (trả lại để giao lần khác), **Reject** (không xử lý được → không giao lại), **Renew** (gia hạn lock vì vẫn đang xử lý), hoặc **không làm gì** (lock tự nhả khi hết hạn) [DESIGN].
- Chế độ ack của client: `share.acknowledgement.mode` = `implicit` (mặc định: `poll`/`commit` tiếp theo ngầm ack toàn bộ record đã giao) hoặc `explicit` (phải `acknowledge(record, AcknowledgeType)` từng record trước `poll` kế tiếp, nếu không `IllegalStateException`) [SRC-SC]. `close()` ở chế độ implicit *nhả* (release) các record chưa ack [SRC-SC].
- Giới hạn số record đang bị lock mỗi share-partition: `group.share.partition.max.record.locks` mặc định **2000** (100–10000); đầy thì fetch tạm không trả thêm [DESIGN], [CFG-B].
- **Delivery count**: mỗi lần record được acquire tăng một; vượt `share.delivery.count.limit` (mặc định **5**, tối thiểu 2) thì ngừng giao — tránh "poison message" lặp vô hạn [CFG-G], [KIP-932].
- Thành viên dùng API `ShareGroupHeartbeat`, heartbeat mỗi `group.share.heartbeat.interval.ms`; quá `group.share.session.timeout.ms` thì bị loại [KIP-932]. Trạng thái share-partition lưu ở topic nội bộ `__share_group_state` [OPS].
- **DLQ (4.4, KIP-1191):** share group có thể cấu hình tên **topic DLQ**; record bị consumer **reject** hoặc **đạt số lần giao tối đa** sẽ được ghi ra DLQ thay vì chuyển thẳng sang trạng thái *Archived*; kích hoạt khi feature `share.version` ≥ 2; cấu hình động qua `errors.deadletterqueue.topic.name`, `.auto.create.topics.enable`, `.group.enable`, `.topic.name.prefix`, `.copy.record.enable`. Nếu broker ghi DLQ thất bại: lỗi retriable (stale metadata, đổi leader) thì retry; lỗi khác → log lỗi và record vẫn sang *Archived* [BLOG44], [KIP-1191].
- 4.2 bổ sung ack type `RENEW`, adaptive batching cho share coordinator, enforcement mềm/cứng số record fetch, metrics lag đầy đủ [BLOG42]; 4.2.1 sửa một deadlock nghiêm trọng ở đường share group (KAFKA-20505) [UP44]. 4.4: công cụ `kafka-share-groups.sh` khởi tạo offset share group từ offset của consumer group (KIP-1323) [UP44].

**③ Kiến trúc.** Share coordinator + `__share_group_state`; consumer API riêng `KafkaShareConsumer` [SRC-SC]. Cluster < 3 broker: cần đặt RF/min-ISR của share coordinator = 1 trước khi dùng [UP44] (mục 4.2 của trang upgrade).

**④ Ví dụ.** Worker pool xử lý job độc lập: N worker (N > số partition) cùng subscribe một topic bằng share group; worker lỗi → lock hết hạn → record tự giao lại cho worker khác; job độc hại sau 5 lần giao thất bại → DLQ.

**⑤ Use case.** Hàng đợi tác vụ (email, resize ảnh, gọi API chậm), nơi **không cần thứ tự theo key** và muốn scale consumer độc lập với số partition [KIP-932: "over-partition"].

**⑥ Trade-off.** Đổi **ordering và đơn giản của offset** lấy **song song hoá linh hoạt + ack từng record + redelivery tự động**. 🧠 Vì nhiều consumer cùng lấy record từ một partition, không còn bảo đảm xử lý theo thứ tự partition; kiểm tra lại yêu cầu ordering trước khi chuyển.

**⑦ Lỗi thường gặp.** Lock quá ngắn so với thời gian xử lý (record bị giao trùng cho consumer thứ hai — cần `Renew` hoặc tăng lock); quên rằng semantics là **at-least-once** theo lock/ack (🧠 hệ quả của redelivery); dùng share group cho dữ liệu cần thứ tự theo key.


---

# PHẦN D — DELIVERY SEMANTICS & TRANSACTIONS

## D1. At-most-once / At-least-once / Exactly-once — và chúng "vỡ" ở đâu

**① Định nghĩa** [DESIGN – Message Delivery Semantics]:
- *At most once*: có thể mất, không bao giờ giao lại.
- *At least once*: không mất, có thể giao lại (duplicate).
- *Exactly once*: mỗi message được xử lý đúng một lần.

Tài liệu nhấn mạnh bài toán gồm **hai nửa**: (i) độ bền khi *publish* và (ii) đảm bảo khi *consume* — và cảnh báo nhiều hệ thống tuyên bố "exactly-once" nhưng thực tế không đúng khi consumer/producer lỗi, nhiều consumer, hoặc dữ liệu ghi xuống đĩa bị mất [DESIGN].

**② Cơ chế — từng nửa.**
- **Publish side.** Một message *committed* khi mọi ISR đã áp nó (B1). Nếu producer gặp lỗi mạng, nó **không biết** lỗi xảy ra trước hay sau khi commit — giống insert vào bảng có khoá tự sinh. Trước 0.11 phải gửi lại → at-least-once; từ 0.11 có **idempotent producer** (broker cấp PID + sequence number để dedupe) và **transactions** (ghi nguyên tử nhiều partition) [DESIGN].
- **Consume side — chỉ do *thứ tự commit offset* quyết định:**
  - Lưu vị trí **rồi** xử lý → crash giữa chừng thì mất → **at-most-once**.
  - Xử lý **rồi** lưu vị trí → crash giữa chừng thì xử lý lại → **at-least-once** (an toàn khi cập nhật idempotent, ví dụ message có primary key) [DESIGN].
  - **Exactly-once** (consume từ Kafka, produce ra Kafka — như Kafka Streams): dùng transactional producer, lưu vị trí consumer **như một message** trong cùng transaction với output [DESIGN – Message Delivery Semantics/Using Transactions].
- Mặc định Kafka ở phía producer hiện nay: `acks=all`, `enable.idempotence=true` [CFG-P], [SRC-KP] → at-least-once *không duplicate do retry* trong một session.

**③ Bảng tổng hợp (🧠 tổng hợp từ các nguồn trên):**

| Mục tiêu | Producer | Consumer | "Vỡ" khi |
|---|---|---|---|
| At-most-once | `acks=0/1`, không retry | commit trước khi xử lý | crash/leader đổi → mất |
| At-least-once (mặc định thực dụng) | `acks=all` + idempotence | xử lý trước, commit sau | rebalance/crash giữa xử lý và commit → xử lý lại |
| Exactly-once *trong Kafka* | transactional.id + idempotence | `read_committed`, offset commit trong transaction | side-effect ngoài Kafka (DB, HTTP) không nằm trong transaction |
| "Exactly-once hiệu dụng" (end-to-end) | at-least-once | **idempotent consumer** (dedupe/upsert/inbox) | bug dedupe key, retention của bảng dedupe |

**④ Ví dụ.** Consumer ghi vào Postgres: xử lý rồi `commitSync` → at-least-once; để chuyển thành "hiệu dụng một lần" cần `INSERT … ON CONFLICT DO NOTHING` theo `event_id` (🧠, pattern chung — xem D3).

**⑤ Use case.** Thanh toán/sổ cái: at-least-once + idempotent consumer (hoặc EOS nếu toàn bộ pipeline nằm trong Kafka). Metric/log: at-most-once hoặc at-least-once đều chấp nhận.

**⑥ Trade-off.** Càng mạnh càng tốn: latency (chờ ack/commit transaction), throughput, độ phức tạp vận hành.

**⑦ Lỗi thường gặp.** Gọi "exactly-once" cho pipeline có ghi DB; commit offset trong callback bất đồng bộ trước khi xử lý xong; nghĩ `enable.idempotence` giải quyết duplicate ở consumer.

---

## D2. Transactions (Exactly-once trong Kafka)

**① Định nghĩa & mục đích.** Cho phép producer ghi **nguyên tử** vào nhiều partition/topic *và* cập nhật offset của consumer trong cùng transaction → mô hình read-process-write không mất, không trùng. Lưu ý đặc thù: trong Kafka chỉ **producer** là transactional; consumer chỉ đọc với `isolation.level=read_committed`. Producer cập nhật được "committed offset" của consumer một cách transactional — chính điều đó tạo ra exactly-once tổng thể [DESIGN – Using Transactions].

**② Cơ chế — luồng đầy đủ** (RPC theo [KIP-98]; trạng thái client theo [SRC-TM]; cải tiến 4.0 theo [TXN]):

```
 Producer(transactional.id=T)         Transaction Coordinator              Partitions
 ─────────────────────────────        ─────────────────────────            ──────────
 initTransactions() ─InitProducerId─▶ cấp PID + bump epoch (fence zombie)
                                      abort txn dở dang của instance cũ
 beginTransaction()    (chỉ trạng thái cục bộ: IN_TRANSACTION)
 send(rec -> P1)       ─AddPartitionsToTxn─▶ ghi P1 vào txn log (__transaction_state)
          ─────────── produce (batch gắn PID/epoch/seq, attributes.isTransactional=1) ───────▶ P1
 sendOffsetsToTransaction(offsets, groupMetadata)
                       ─AddOffsetsToTxn / TxnOffsetCommit─▶ offset ghi vào __consumer_offsets, chưa "hiện"
 commitTransaction()   ─EndTxn(COMMIT)─▶ ghi PREPARE_COMMIT vào txn log
                                         ─WriteTxnMarkers─▶ ghi COMMIT marker (control batch) vào mọi partition liên quan
                                         rồi hoàn tất giao dịch
 Consumer(read_committed): chỉ trả record tới LSO; dùng marker để lọc txn bị ABORT
```
- **PID + epoch + `transactional.id`**: `transactional.id` cho phép khôi phục giao dịch **xuyên session**; instance mới cùng `transactional.id` có epoch cao hơn → instance cũ ("zombie") bị `ProducerFencedException` khi tiếp tục dùng [KIP-98], [DESIGN].
- **Marker/control batch**: `COMMIT` (type 1) / `ABORT` (type 0); record transactional có bit `isTransactional` trong `attributes`; control batch không trả cho ứng dụng [MSGFMT].
- **LSO**: consumer `read_committed` chỉ đọc tới offset ngay trước transaction đang mở đầu tiên; vì thế không đọc tới HW khi còn transaction treo — **một transaction mở lâu sẽ chặn consumer** của partition đó [CFG-C].
- **Timeout**: `transaction.timeout.ms` (producer, mặc định 60000 ms): quá hạn thì coordinator **chủ động abort**; `transactional.id.expiration.ms` (broker, mặc định 7 ngày) xoá `transactional.id` không hoạt động [CFG-P], [CFG-B].
- **Hạ tầng**: coordinator đọc/ghi topic nội bộ `__transaction_state` (broker defaults: RF 3, `transaction.state.log.min.isr`=2) [CFG-B], [OPS]. Topic tham gia giao dịch nên RF ≥ 3, `min.insync.replicas`=2; consumer phải đọc `read_committed` để có đảm bảo end-to-end [SRC-KP].
- **KIP-890 (≥ 4.0)** [TXN], [UP40]: protocol mạnh hơn — **epoch được bump ở mỗi transaction** để mỗi transaction chứa đúng message dự định và duplicate không lọt vào transaction kế tiếp; bật qua feature `transaction.version=2` (hạ cấp an toàn; producer client 4.0+ tự dùng nếu server bật). Hiệu năng: chỉ **một** lời gọi add-partitions phía server (thay vì client add + server verify); server tự retry khi gặp `CONCURRENT_TRANSACTIONS` (cấu hình `add.partitions.to.txn.retry.backoff.ms` / `.max.ms`) → latency *produce* có thể tăng nhưng latency end-to-end của transaction không đổi.
- **Trạng thái client** (`TransactionManager`): `UNINITIALIZED → INITIALIZING → READY → IN_TRANSACTION → COMMITTING_TRANSACTION | ABORTING_TRANSACTION → READY`, cộng `ABORTABLE_ERROR`, `FATAL_ERROR` (và trạng thái `PREPARED_TRANSACTION` — javadoc trong `trunk` mô tả `prepareTransaction()` là *"Prepare a transaction for a two-phase commit"*, tức hỗ trợ cho kịch bản 2PC với hệ thống ngoài; KIP và phạm vi hỗ trợ tương ứng: ⚠️ CHƯA ĐỌC) [SRC-TM].
- **Phân loại lỗi (client hiện đại)** [DESIGN – Using Transactions]: `RetriableException`, `RefreshRetriableException` (client tự xử lý); `AbortableException` (ứng dụng phải abort + reset vị trí consumer); `ApplicationRecoverableException` (phải khởi động lại producer); `InvalidConfigurationException`; `KafkaException`.

**③ Tương tác.** Quy tắc vàng khi kết hợp với rebalance: **một producer cho mỗi consumer instance** [DESIGN]; `sendOffsetsToTransaction(Map, ConsumerGroupMetadata)` (API dùng group metadata để fence đúng — KIP-447) [SRC-TM], [KIP-447]. Kafka Streams bật bằng `processing.guarantee=exactly_once_v2` (cần broker ≥ 2.5) [STREAMS-CFG].

**④ Ví dụ — vòng consume-transform-produce.**
```java
producerProps.put("transactional.id", "orders-enricher-" + shardId);   // duy nhất mỗi instance
consumerProps.put("isolation.level", "read_committed");
consumerProps.put("enable.auto.commit", "false");
producer.initTransactions();
while (true) {
  var records = consumer.poll(Duration.ofMillis(500));
  if (records.isEmpty()) continue;
  producer.beginTransaction();
  try {
    for (var r : records) producer.send(new ProducerRecord<>("orders-enriched", r.key(), enrich(r.value())));
    producer.sendOffsetsToTransaction(nextOffsets(records), consumer.groupMetadata());
    producer.commitTransaction();
  } catch (ProducerFencedException | InvalidProducerEpochException e) { producer.close(); throw e;  // zombie: thoát
  } catch (KafkaException e) { producer.abortTransaction(); /* seek lại về committed offset để xử lý lại */ }
}
```
(Minh hoạ theo mô hình của [DESIGN – Using Transactions]; tên exception cụ thể trong sơ đồ này chưa được biên dịch/kiểm chứng ⚠️ — hãy đối chiếu javadoc `KafkaProducer` khi dùng.)

**⑤ Use case.** Pipeline Kafka→Kafka (enrich, join, aggregate) — chính là Kafka Streams; ghi nhiều topic nhất quán (ví dụ `order-events` và `inventory-events` cùng thành công/thất bại).

**⑥ Trade-off.** (+) EOS trong phạm vi Kafka, fence zombie. (−) Độ trễ gia tăng theo chu kỳ commit; consumer `read_committed` bị chặn bởi transaction mở lâu; chi phí marker/coordinator; **không** bao phủ side-effect ngoài Kafka (D3); phức tạp xử lý lỗi.

**⑦ Lỗi thường gặp.**
1. Hai instance chạy song song cùng `transactional.id` → liên tục fence nhau.
2. Quên `abortTransaction()` + reset vị trí consumer sau lỗi → xử lý lệch/ mất vị trí [DESIGN].
3. Dùng một producer chung cho nhiều consumer thread khi có rebalance [DESIGN].
4. Consumer đọc `read_uncommitted` → thấy cả record của transaction bị abort/đang mở [DESIGN].
5. Giữ transaction mở quá lâu (xử lý chậm giữa begin và commit) → consumer `read_committed` bị kẹt ở LSO; hết `transaction.timeout.ms` thì bị abort [CFG-C], [CFG-P].
6. Đặt `transaction.timeout.ms` lớn hơn trần của broker `max.transaction.timeout.ms` → `InvalidTransactionTimeout` [KIP-98].

---

## D3. Giới hạn của EOS & pattern Outbox / Inbox / Idempotent consumer

**① Vấn đề (dual-write).** Một service vừa cập nhật DB vừa phải gửi message ra Kafka; hai thao tác này **không cùng giao dịch** — tài liệu pattern phát biểu: "the command must atomically update the database and send messages in order to avoid data inconsistencies and bugs" [MS-OUTBOX]. Transactions của Kafka **chỉ bao phủ đọc/ghi Kafka** (vị trí consumer lưu trong Kafka là cơ chế cho phép atomic) [DESIGN – Using Transactions]; ghi vào DB bên ngoài thì không.

**② Cơ chế các giải pháp.**
- **Transactional Outbox**: trong **một transaction DB cục bộ**, ghi (a) dữ liệu nghiệp vụ và (b) một dòng vào bảng `outbox`. Một *relay* đọc outbox rồi publish ra Kafka: bằng **CDC (Debezium)** đọc log của DB, hoặc polling. Debezium cung cấp **Outbox Event Router** (SMT) định tuyến event outbox tới topic theo aggregate; cấu trúc bảng mặc định có các cột như `aggregatetype`, `aggregateid` [DBZ-OUTBOX], [MS-OUTBOX]. Delivery là **at-least-once** (relay có thể publish lại sau lỗi) → consumer phải idempotent. 🧠
- **Idempotent consumer / Inbox**: lưu `event_id` đã xử lý trong **cùng transaction DB** với side-effect (unique constraint) → xử lý lại thì bị bỏ qua. Biến thể rẻ: *upsert theo khoá tự nhiên* — tài liệu thiết kế nêu "nhiều trường hợp message có primary key nên cập nhật idempotent" [DESIGN]. 🧠 (pattern chung; không từ một nguồn Kafka riêng).
- **Kafka Connect**: sink hỗ trợ EOS từ 0.11.0 và source từ 3.3.0 nhưng **phụ thuộc vào loại connector** [CONNECT-UG] → luôn đọc tài liệu của connector cụ thể.

**③ So sánh nhanh (🧠):**

| Giải pháp | Đảm bảo | Chi phí | Khi nào chọn |
|---|---|---|---|
| Ghi DB rồi `producer.send` (dual-write) | Có thể lệch (DB ok, Kafka lỗi hoặc ngược lại) | Thấp | Chỉ khi chấp nhận sai lệch |
| Outbox + CDC/polling | At-least-once, thứ tự theo outbox | Bảng outbox + connector | Chuẩn cho microservice phát event sau khi đổi state |
| Kafka transactions | EOS trong Kafka | Latency + phức tạp | Pipeline Kafka→Kafka |
| Idempotent consumer / inbox | "Hiệu dụng một lần" cho side-effect ngoài | Bảng dedupe | Mọi consumer có side-effect ngoài Kafka |

**④ Ví dụ (SQL minh hoạ — không phải chuẩn của Debezium):**
```sql
BEGIN;
  UPDATE orders SET status='PAID' WHERE id = :id;
  INSERT INTO outbox(event_id, aggregatetype, aggregateid, type, payload)
  VALUES (:uuid, 'Order', :id, 'OrderPaid', :json);
COMMIT;
-- consumer:
BEGIN;
  INSERT INTO processed_events(event_id) VALUES (:uuid) ON CONFLICT DO NOTHING;  -- rows=0 => đã xử lý, bỏ qua
  -- ... side-effect trong cùng transaction ...
COMMIT;  -- sau đó commit offset Kafka
```

**⑤ Use case.** Order/Payment/Inventory microservices; đồng bộ search index/cache từ DB; saga.

**⑥ Trade-off.** Outbox thêm một bảng + relay + độ trễ; CDC cần quyền đọc log DB; inbox cần quản lý vòng đời bảng dedupe (retention phải ≥ cửa sổ redelivery tối đa — 🧠).

**⑦ Lỗi thường gặp.** Dedupe trong bộ nhớ (mất khi restart); dedupe key không ổn định (dùng timestamp); xoá bảng dedupe quá sớm; phát hành event *trước khi* commit DB (consumer thấy event của dữ liệu chưa tồn tại); coi outbox giải quyết được thứ tự toàn cục (chỉ theo key/aggregate nếu thiết kế đúng — 🧠).

---

# PHẦN E — HỆ SINH THÁI & VẬN HÀNH

## E1. Schema & serialization

**① Định nghĩa & mục đích.** Kafka lưu **byte**; "hợp đồng dữ liệu" nằm ở tầng schema (Avro/Protobuf/JSON Schema) + **Schema Registry** (thành phần của Confluent Platform, không thuộc Apache Kafka core) để quản lý phiên bản và kiểm tra tương thích khi producer/consumer tiến hoá độc lập.

**② Cơ chế.**
- **Wire format** của serializer Confluent: dữ liệu = magic byte + **schema ID 4 byte** (+ message index với Protobuf) + payload [CF-SR-WIRE]. Consumer đọc schema ID → lấy schema từ registry → giải mã. Định dạng này "không đổi nếu không có cảnh báo lớn qua nhiều bản major" [CF-SR-WIRE].
- **Chế độ tương thích** [CF-SR-EVOL]: mặc định **BACKWARD** (consumer dùng schema *mới* đọc được dữ liệu ghi bằng schema *cũ* liền trước); `BACKWARD_TRANSITIVE` (đọc được dữ liệu của *mọi* schema cũ đã đăng ký — "consumer dùng schema X xử lý được dữ liệu từ X, X-1, X-2"); ngoài ra: **FORWARD** (consumer dùng schema *cũ* đọc được dữ liệu ghi bằng schema *mới*), **FULL** (cả BACKWARD lẫn FORWARD — chỉ thêm/xoá field *optional*), **NONE**; hậu tố **TRANSITIVE** = kiểm tra với *mọi* phiên bản trước chứ không chỉ phiên bản liền trước [CF-SR-EVOL]. Với Protobuf, khuyến nghị `BACKWARD_TRANSITIVE` vì thêm message type mới không forward-compatible [CF-SR-EVOL].
- **Thứ tự nâng cấp** (🧠 suy từ định nghĩa BACKWARD): nâng cấp **consumer trước, producer sau**.
- Cảnh báo quan trọng: đổi schema/serializer có thể đưa cùng key logic vào **partition khác** vì Kafka phân partition theo hash của *byte* key [CF-SR-WIRE] → cẩn trọng khi key được serialize bằng Avro/Protobuf.

**③ Tương tác.** Serializer/deserializer ở client; `max.message.bytes` giới hạn kích thước batch [CFG-T]; Connect có Converter (Avro/JSON/Protobuf) tương ứng.

**④ Ví dụ quy tắc tiến hoá an toàn (BACKWARD).** Thêm field *có default*; xoá field *có default*; **không** đổi kiểu hay đổi nghĩa field (🧠 quy tắc phổ biến của Avro; kiểm chứng bằng chính registry).

**⑤ Use case.** Event contract giữa các team; CDC với schema thay đổi theo migration DB.

**⑥ Trade-off.** Thêm một hệ thống phụ thuộc (registry phải sẵn sàng — client thường cache); đổi lại tránh "poison pill" do schema lệch và giảm kích thước message so với JSON thuần (🧠).

**⑦ Lỗi thường gặp.** Dùng `NONE`/tắt kiểm tra tương thích ở production; để consumer chết khi gặp schema lạ không có chiến lược DLQ; nhét payload lớn vào Kafka thay vì **claim-check** (lưu object ở S3, gửi tham chiếu) — vì giới hạn mặc định ~1 MiB/batch [CFG-B].

---

## E2. Kafka Connect

**① Định nghĩa & mục đích.** Framework chạy **connector** để di chuyển dữ liệu vào/ra Kafka (source: hệ thống ngoài → Kafka; sink: Kafka → hệ thống ngoài) mà không cần viết code client. Xây trên group management protocol của Kafka nên thêm worker để scale; có chế độ **standalone** và **distributed** [CONNECT].

**② Cơ chế.**
- Thành phần: **worker** (process), **connector** (cấu hình), **task** (đơn vị song song, tối đa `tasks.max`) [CONNECT-UG].
- Distributed mode lưu trạng thái trong **ba topic**: `config.storage.topic` (1 partition, replicated, compacted), `offset.storage.topic` (nhiều partition, replicated, compacted), `status.storage.topic` (nhiều partition, replicated, compacted); `group.id` của Connect cluster không được trùng group id của consumer [CONNECT-UG].
- **SMT** (Single Message Transform) biến đổi từng record trong pipeline [CONNECT-UG] (mục "Transformations").
- **Xử lý lỗi** [CONNECT-UG – Error Reporting]: mặc định **fail fast** (`errors.tolerance=none`, `errors.retry.timeout=0`, không log, không DLQ). Có thể bật: `errors.retry.timeout`, `errors.retry.delay.max.ms`, `errors.log.enable`, `errors.tolerance=all` (bỏ qua record lỗi), và **DLQ** qua `errors.deadletterqueue.topic.name` (+ `errors.deadletterqueue.context.headers.enable`) — áp dụng cho lỗi ở converter, transform hoặc trong sink connector.
- **Exactly-once**: sink từ 0.11.0, source từ 3.3.0; phụ thuộc connector [CONNECT-UG].

**③ Kiến trúc & CDC.** Debezium (source connector kiểu CDC) đọc log DB → topic; kết hợp Outbox Event Router (D3) [DBZ-OUTBOX].

**④ Ví dụ DLQ cho sink** (theo mẫu trong [CONNECT-UG]):
```properties
errors.tolerance=all
errors.retry.timeout=600000
errors.retry.delay.max.ms=30000
errors.log.enable=true
errors.deadletterqueue.topic.name=my-connector-errors
errors.deadletterqueue.context.headers.enable=true
```

**Exactly-once trong Connect.** Connect có thể cung cấp EOS cho **sink connector** (từ 0.11.0) và **source connector** (từ **3.3.0**), nhưng *phụ thuộc rất nhiều vào từng connector*: kể cả khi đặt đúng cấu hình worker, connector không được thiết kế để tận dụng framework thì vẫn không đạt EOS. Với sink: consumer của connector phải bỏ qua record của transaction bị abort (`consumer.isolation.level=read_committed`). Với source: bật `exactly.once.source.support=enabled` ở *mọi* worker (cluster mới); cluster đang chạy cần **hai đợt rolling restart** (`preparing` rồi `enabled`); chỉ có ở **distributed mode**, có thể cần thêm ACL [CONNECT-UG].

**⑤ Use case.** CDC Postgres→Kafka; Kafka→Elasticsearch/S3/BigQuery; đồng bộ cache.

**⑥ Trade-off.** Giảm code, vận hành thống nhất; đổi lại phụ thuộc chất lượng connector, `errors.tolerance=all` có thể **âm thầm bỏ dữ liệu** nếu không giám sát DLQ.

**⑦ Lỗi thường gặp.** Bật `errors.tolerance=all` mà không theo dõi DLQ; đặt `tasks.max` lớn hơn khả năng song song của nguồn; topic nội bộ của Connect không compacted/không replicated → mất cấu hình/offset [CONNECT-UG].


---

## E3. Kafka Streams

**① Định nghĩa & mục đích.** Thư viện Java (không phải cluster riêng) để xử lý stream: đọc topic, biến đổi/aggregate/join, ghi topic. Dựa trên **stream–table duality**: một stream là changelog của một table, và table là stream "đã gộp" — log compaction khai thác chính tính đối ngẫu này [STREAMS-CORE].

**② Cơ chế.**
- **Task & song song hoá**: Streams tạo *số task cố định* theo số partition của topic đầu vào; mỗi task được gán một danh sách partition. **Mức song song tối đa của ứng dụng bị chặn bởi số partition đầu vào** (ví dụ 5 partition → tối đa 5 task). Số **thread** mỗi instance cấu hình được; mỗi thread chạy một hoặc nhiều task độc lập [STREAMS-ARCH].
- **State store cục bộ**: mỗi task có thể nhúng một hay nhiều state store (truy vấn/cập nhật dữ liệu cần cho xử lý có trạng thái); DSL tự tạo và quản lý khi dùng aggregation… [STREAMS-ARCH].
- **Fault tolerance**: với mỗi state store, Streams giữ một **changelog topic** có replicate, có partition (nên mỗi store instance ứng với một partition changelog); khi task chuyển sang máy khác, state được **khôi phục bằng cách replay changelog** — thời gian khởi tạo lại phụ thuộc chủ yếu vào thời gian restore. Để rút ngắn, cấu hình **standby replicas** (bản sao đầy đủ của state), có thể rack-aware (`rack.aware.assignment.tags`) [STREAMS-ARCH].
- **Exactly-once**: `processing.guarantee` ∈ {`at_least_once`, `exactly_once_v2`} (EOS v2 cần broker ≥ 2.5; cơ chế dựa trên idempotent producer + transactions, từ 2.6 hiệu quả hơn bản v1 do giảm thread/connection) [STREAMS-CFG], [STREAMS-CORE]. 4.4: *transactional state stores* (KIP-892) có nhưng **tắt mặc định** [BLOG44].
- **Group protocol**: `group.protocol` mặc định `classic`; đặt `streams` (cần bật phía broker) để dùng Streams Rebalance Protocol, khi đó `group.instance.id` dùng cho static membership [STREAMS-CFG]. Mức GA/roadmap: ⚠️ CHƯA KIỂM CHỨNG.
- **Lỗi dữ liệu**: tài liệu gợi ý có thể viết exception handler tuỳ biến để chuyển record hỏng sang một topic cách ly ("dead letter queue") bằng Producer API [STREAMS-CFG].

**Mô hình bảng/luồng: KStream, KTable, GlobalKTable** [STREAMS-CORE], [STREAMS-DSL].
- **KStream** = luồng record (mỗi record là một sự kiện độc lập); **KTable** = changelog stream của một bảng: record cùng key là UPSERT, value `null` là DELETE [STREAMS-DSL].
- **KTable vs GlobalKTable — khác nhau ở *dữ liệu nào được nạp vào mỗi instance*:** với topic 5 partition chạy 5 instance, KTable cục bộ của mỗi instance chỉ chứa dữ liệu của **1 partition**; GlobalKTable cục bộ của *mỗi* instance chứa dữ liệu của **mọi partition**. GlobalKTable không có khái niệm thời gian (khác KTable) và chỉ có trong DSL [STREAMS-DSL].
- **Hệ quả cho join** [STREAMS-DSL]: join giữa stream và KTable cần **co-partitioning** (cùng số partition, cùng cách phân vùng theo key). **KStream–GlobalKTable join không cần co-partitioning** (vì mỗi instance có bản sao đầy đủ) và cho phép join theo khoá ngoại qua `KeyValueMapper` (tra cứu bằng dữ liệu trong *value*); phù hợp "star join" (stream *facts* làm giàu bằng bảng *dimension*), và dữ liệu lệch (hot partition). Cái giá (🧠 suy ra từ định nghĩa): **mỗi instance giữ toàn bộ bảng** nên tốn bộ nhớ/đĩa và thời gian khởi động/restore; chỉ hợp với bảng tham chiếu *nhỏ/vừa*. Join KTable–KTable theo foreign key cũng không đòi co-partitioning [STREAMS-DSL].

**③ Tương tác.** Streams = consumer group + producer (transactional nếu EOS) + changelog/repartition topic. Rebalance của Streams chịu ảnh hưởng nặng từ kích thước state (restore) → static membership/standby rất đáng giá [DESIGN – Static Membership].

> **Ngoài Apache Kafka — ksqlDB.** Là dự án riêng của Confluent (repo `confluentinc/ksql`, mô tả README: *"The database purpose-built for stream processing applications"*) [KSQLDB]. Repo có tệp giấy phép `LICENSE-ConfluentCommunity` (⚠️ điều khoản giấy phép chưa đọc — kiểm tra trước khi dùng thương mại). Mối quan hệ chi tiết với Kafka Streams và cách vận hành: ⚠️ CHƯA KIỂM CHỨNG; chỉ cần biết ksqlDB tồn tại như lớp SQL trên Kafka.

**④ Ví dụ cấu hình.**
```properties
application.id=orders-aggregator
processing.guarantee=exactly_once_v2
num.standby.replicas=1
# group.instance.id=orders-aggregator-0   # static membership giảm rebalance khi deploy [DESIGN]
```
(`num.standby.replicas` — tên config có trong trang cấu hình Streams [STREAMS-CFG].)

**⑤ Use case.** Aggregation/ join theo thời gian thực, enrich event, CDC materialized view.

**⑥ Trade-off.** Không cần cluster xử lý riêng, scale bằng cách chạy thêm instance, EOS có sẵn. Đổi lại: gắn chặt với Kafka, JVM, state lớn → restore chậm.

**⑦ Lỗi thường gặp.** Không đủ partition đầu vào cho mức song song mong muốn; không có standby khi state lớn; dùng EOS mà quên `min.insync.replicas` đúng; đổi topology không tương thích làm hỏng changelog (🧠).

---

## E4. MirrorMaker 2 & multi-region

**① Định nghĩa & mục đích.** MirrorMaker 2 (MM2) sao chép topic/consumer group giữa các cluster Kafka; xây trên Kafka Connect, nên dùng được mọi cấu hình Connect [GEO]. MirrorMaker 1 đã bị **gỡ ở 4.0** [UP40].

**② Cơ chế.**
- Một *replication flow* mặc định sao chép **mọi topic và consumer group trừ một số topic/group đặc biệt**, tự phát hiện topic/group mới; tên topic ở cluster đích được **thêm tiền tố là tên cluster nguồn** (`foo` ở `us-west` → `us-west.foo` ở `us-east`) theo `DefaultReplicationPolicy`; tách bằng `replication.policy.separator` (mặc định `.`); thay đổi được bằng `replication.policy.class` [GEO].
- Mục đích tiền tố: **tránh ghi sự kiện của hai cluster vào cùng topic-partition** [GEO].
- **Tránh vòng lặp** (A→B rồi B→A…): nếu định nghĩa các flow trong cùng một file cấu hình MM2 thì không cần `topics.exclude` thủ công [GEO].
- MM2 cũng replicate **offset của consumer group**: `MirrorCheckpointConnector` định kỳ đọc offset đã commit của mọi consumer group ở cluster nguồn (chỉ với topic đang được sao chép) và ghi **checkpoint** (gồm `upstream offset` và `downstream offset` đã *dịch* sang cluster đích) vào topic nội bộ dạng `<nguồn>.checkpoints.internal` ở cluster đích; topic này compacted [KIP-382]. Metric `checkpoint-latency-ms` đo độ trễ replicate offset [GEO]. **Giới hạn:** không thể dịch *bất kỳ* offset nào vì không phải offset nào cũng nằm trong luồng checkpoint — nhưng với một consumer group có thể tìm được vị trí để `seek()`, dùng cho failover/di chuyển consumer giữa cluster; `RemoteClusterUtils.translateOffsets` hỗ trợ việc này [KIP-382]. Tuỳ chọn tự động đồng bộ offset (`sync.group.offsets…`, KIP-545): ⚠️ CHƯA KIỂM CHỨNG (KIP-382 chỉ nhắc KIP-545 như hạng mục liên quan). **Exactly-once** cho MM2: hỗ trợ với *dedicated MirrorMaker cluster* từ **3.5.0** (`exactly.once.source.support`, cần bật intra-cluster REST — KIP-710) [GEO].
- Mô hình **active/active** được tài liệu minh hoạ bằng flow hai chiều `A->B, B->A` [GEO].

**③ Kiến trúc multi-region (🧠 trade-off tổng quát).**

| Mô hình | Cách làm | Ưu | Nhược |
|---|---|---|---|
| Một cluster trải nhiều AZ (rack awareness) | `broker.rack` + RF=3 [OPS] | Đồng bộ, RPO=0 trong region | Chỉ chịu mất AZ, không chịu mất region |
| Active/passive (MM2) | Replicate bất đồng bộ sang cluster dự phòng | Chịu mất region | RPO > 0 (sao chép bất đồng bộ), phải xử lý chuyển offset/consumer khi failover |
| Active/active (MM2 hai chiều) | Mỗi region ghi cục bộ + replicate chéo | Latency cục bộ | Xung đột dữ liệu, topic có tiền tố, thiết kế key/idempotency khó |
| Stretch cluster nhiều region | Một cluster Kafka nối các region xa | RPO=0 | Latency cross-region ảnh hưởng `acks=all`, phân vùng mạng nguy hiểm |

**④ Ví dụ cấu hình tối thiểu** (theo mẫu trong [GEO]):
```properties
clusters = us-west, us-east            # alias cluster
us-west.bootstrap.servers = broker3-west:9092
us-east.bootstrap.servers = broker5-east:9092
topics = .*                            # mặc định: sao chép mọi topic
us-west->us-east.enabled = true        # một replication flow có hướng
```
Chạy bằng `bin/connect-mirror-maker.sh connect-mirror-maker.properties --clusters <alias>` [GEO]. Tài liệu liệt kê các mẫu topology: active/active (`A->B, B->A`), active/passive (`A->B`), tập trung (`A->K, B->K, C->K`), phát tán (`K->A, K->B, K->C`), chuyển tiếp (`A->B, B->C`) [GEO]. MirrorMaker sao chép **topic, cấu hình topic, consumer group cùng offset, và ACL** [GEO].

**⑤ Use case.** Disaster recovery sang region/cluster khác; tổng hợp dữ liệu từ nhiều cluster vùng về cluster phân tích trung tâm; phát tán dữ liệu tham chiếu ra nhiều vùng; di chuyển dữ liệu giữa cluster khi migration [GEO] (liệt kê topology) · 🧠 ánh xạ sang nhu cầu thực tế.

**⑥ Trade-off.** Bất đồng bộ → RPO > 0; thêm một hệ thống (Connect cluster) phải vận hành & giám sát (`replication-latency-ms`, `checkpoint-latency-ms` [GEO]); topic có tiền tố làm ứng dụng phải biết topology; active/active đẩy bài toán xung đột sang tầng ứng dụng (🧠).

**⑦ Lỗi thường gặp.** Giả định replicate là đồng bộ (RPO=0); quên rằng consumer ở region đích đọc topic có **tiền tố**; chưa diễn tập failover offset.

---

## E5. Security

**① Mục đích.** Mã hoá đường truyền (TLS), xác thực (authentication) và phân quyền (authorization) theo principal.

**② Cơ chế.**
- **TLS/SSL**: mã hoá + (tuỳ chọn) xác thực client bằng certificate. Lưu ý hiệu năng: bật SSL làm **mất tối ưu zero-copy `sendfile`** (§A3) [DESIGN – Efficiency].
- **SASL** (tài liệu 4.4 có các mục) [SEC-SASL]: `SASL/PLAIN` (**chỉ nên dùng với SSL** để mật khẩu không đi rõ trên đường truyền), `SASL/SCRAM`, `SASL/OAUTHBEARER` (từ 4.0 có system property `org.apache.kafka.sasl.oauthbearer.allowed.urls` để giới hạn URL token/JWKS, mặc định rỗng [UP40]; **4.4:** broker fail-fast khi có JWKS endpoint mà thiếu `sasl.oauthbearer.expected.audience`/`expected.issuer` — có thể nới bằng `sasl.oauthbearer.allow.unverified.audience/issuer` [UP44]). **Kerberos/GSSAPI**: mục *Authentication using SASL/Kerberos* — cần một Kerberos server (có thể dùng Active Directory sẵn có), mỗi broker và mỗi người dùng/tiến trình client có một **principal** (`kafka/{hostname}@{REALM}`, kèm keytab); broker đặt `sasl.enabled.mechanisms=GSSAPI`, `sasl.mechanism.inter.broker.protocol=GSSAPI`, `sasl.kerberos.service.name=kafka` (phải khớp tên principal của broker); client cấu hình JAAS với `Krb5LoginModule`; mọi host phải phân giải được bằng FQDN [SEC-SASL]. (Chi tiết vận hành ticket/renew/keytab: ⚠️ chưa đọc.)
- **Authorization (ACL)**: cơ chế pluggable qua `authorizer.class.name`; implementation mặc định lưu ACL trong cluster metadata: `org.apache.kafka.metadata.authorizer.StandardAuthorizer`; tài nguyên **không có ACL nào khớp thì bị từ chối** (chỉ super user truy cập được), muốn ngược lại phải đặt `allow.everyone.if.no.acl.found=true` [SEC-ACL].
- **Principal** là định danh dùng cho ACL và quota (user principal + client-id) [DESIGN – Quotas].

**③ Kiến trúc & tương tác.** Mỗi *listener* của broker gắn một giao thức bảo mật (`PLAINTEXT`/`SSL`/`SASL_PLAINTEXT`/`SASL_SSL`); lớp xác thực (TLS/SASL) sinh ra **principal**, lớp **authorizer** dùng principal đó + tài nguyên + thao tác để cho phép/từ chối; quota cũng gắn vào cùng principal [SEC-SSL], [SEC-SASL], [SEC-ACL], [DESIGN – Quotas] (SASL có thể chạy trên `PLAINTEXT` hoặc `SSL` làm tầng truyền tải, tương ứng giao thức `SASL_PLAINTEXT` hoặc `SASL_SSL`; với `SASL_SSL` phải cấu hình thêm SSL [SEC-SASL]).

**④ Ví dụ.**
```properties
# broker (KRaft)
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
listeners=SASL_SSL://:9093
```
(minh hoạ theo [SEC-ACL]; các cờ listener/SASL chi tiết xem [SEC-SASL], [SEC-SSL].)

**⑤ Use case.** Cluster dùng chung nhiều team (mỗi team một principal + ACL theo prefix topic — [MT]); môi trường có dữ liệu nhạy cảm cần mã hoá đường truyền; tích hợp IdP doanh nghiệp qua OAUTHBEARER [SEC-SASL].

**⑥ Trade-off.** TLS tốn CPU và mất zero-copy; SASL/OAUTHBEARER tiện cho tích hợp IdP nhưng phụ thuộc cấu hình token endpoint an toàn.

**⑦ Lỗi thường gặp.** Dùng `SASL/PLAIN` không có TLS; để `allow.everyone.if.no.acl.found=true` ở production; quên cấp ACL cho consumer group (dẫn tới consumer không join được — 🧠).

---

## E6. Quotas & multi-tenancy

**① Định nghĩa & mục đích.** Quota giới hạn tài nguyên broker mà client dùng, để một client "xấu" không DoS các client khác trong cluster dùng chung [DESIGN – Quotas].

**② Cơ chế** [DESIGN – Quotas]:
- Hai loại: **network bandwidth quota** (byte-rate, từ 0.9) và **request rate quota** (% thời gian trên I/O + network thread, từ 0.11). Request rate: quota *n%* = n% của **một** thread; tổng dung lượng = `(num.io.threads + num.network.threads) × 100%`.
- Nhóm client: `(user, client-id)`, `user`, hoặc `client-id`; áp dụng quota **cụ thể nhất** khớp connection; mọi connection trong nhóm **chia sẻ** quota. Thứ tự ưu tiên: (user, client-id) → (user, default client-id) → user → (default user, client-id) → (default user, default client-id) → default user → client-id → default client-id.
- Quota định nghĩa **trên từng broker** (không phải toàn cluster) để khỏi phải chia sẻ trạng thái giữa broker. Override của user/(user, client-id) được ghi vào **metadata log** và có hiệu lực ngay, **không cần rolling restart**.
- **Khi vượt quota**: broker tính độ trễ cần thiết, **trả response kèm delay ngay lập tức** (với fetch thì không có dữ liệu), rồi **mute channel** của client tới hết delay; client mới cũng tự ngừng gửi trong thời gian delay → bị chặn từ cả hai phía; client cũ không tuân delay vẫn bị back-pressure nhờ mute socket. Đo trong nhiều cửa sổ nhỏ (ví dụ 30 cửa sổ × 1 giây) để phát hiện nhanh.
- Multi-tenancy: tài liệu có phần *Creating User Spaces (Namespaces) For Tenants With Topic Naming* và *Isolating Tenants: Quotas, Rate Limiting, Throttling* [MT] (chi tiết đặt tên: xem [MT]).

**③ Kiến trúc.** Quota được **thực thi tại broker** (mỗi broker tự đo và tự throttle theo quota định nghĩa trên chính nó); định danh nhóm client lấy từ **principal + client-id** của connection [DESIGN – Quotas].

**④ Ví dụ** (lệnh mẫu trong [OPS]):
```bash
bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter \
  --add-config 'producer_byte_rate=1024,consumer_byte_rate=2048,request_percentage=200' \
  --entity-type users --entity-name user1 --entity-type clients --entity-name clientA
```
(giá trị nhỏ trong ví dụ chỉ để minh hoạ cú pháp; đặt giá trị thực dựa trên số đo.) Metric theo dõi: `throttle-time`, `byte-rate`, `request-time` theo (user, client-id) [MON].

**⑤ Use case.** Chặn một producer "chạy lố" làm tràn băng thông broker; chia sẻ cluster giữa nhiều team với ngân sách tài nguyên riêng; bảo vệ cluster khỏi job backfill/replay [MT], [DESIGN – Quotas] · 🧠 ánh xạ thực tế.

**⑥ Trade-off.** Throttle bằng delay thay vì từ chối request → client thấy latency tăng chứ không phải lỗi (🧠).

**⑦ Lỗi thường gặp.** Quên rằng quota theo broker → client phân tán nhiều broker có thể dùng nhiều hơn mức mong đợi tổng.

---

## E7. Performance & capacity planning

**① Vì sao Kafka nhanh (trả lời chuẩn cho câu "Why is Kafka fast?")** — tổng hợp các cơ chế đã nguồn:
1. I/O **tuần tự** + cấu trúc log O(1) [DESIGN – Persistence].
2. Dựa vào **page cache** của OS (read-ahead, write-behind), không cache trong heap [DESIGN].
3. **Batching** end-to-end (producer, broker, consumer) [DESIGN – Efficiency].
4. **Nén theo batch** [DESIGN].
5. **Zero-copy `sendfile`** (4 copy + 2 syscall → gần 1 copy); consumer bắt kịp thường không đọc đĩa [DESIGN].
6. Định dạng nhị phân chung, không chuyển đổi.
7. Điểm yếu cần thừa nhận: **TLS mất zero-copy** [DESIGN]; chi phí nén CPU; nhiều partition tăng overhead.

**② Chọn số partition** — công thức thô theo [CF-PARTITIONS]: đo thông lượng một partition cho produce `p` và consume `c`, mục tiêu `t` → cần **ít nhất `max(t/p, t/c)` partition**. Chi phí của nhiều partition (theo bài này, viết cho bối cảnh ZooKeeper nên một số chi tiết về controller/ZK ⚠️ có thể đã lỗi thời sau KRaft): nhiều **file handle** hơn (mỗi segment mở file log + index); khả năng **không khả dụng** lâu hơn khi broker chết (phải chuyển leader từng partition; tắt broker "sạch" thì controller dời leader từng cái, mỗi cái vài ms); thêm latency replication và bộ nhớ phía client. Bổ sung: OS-level `vm.max_map_count` cần chú ý khi broker có rất nhiều partition [HW]; động cơ KIP-500 là hỗ trợ nhiều partition hơn [KIP-500].
Quy tắc 🧠: *chọn số partition theo mức song song consumer tối đa mong muốn và mục tiêu thông lượng, chừa dư địa tăng trưởng, nhưng không "cho chắc" quá lớn; nhớ rằng đổi số partition làm remap key (§A2).*

**③ Ước lượng dung lượng (ví dụ số liệu **giả định**, chỉ để minh hoạ phép tính):**
- Ingress 50 MB/s, RF=3, retention 3 ngày → lưu trữ ≈ `50 MB/s × 86400 × 3 × 3 ≈ 38,9 TB` (+ headroom 20–30% 🧠).
- Mạng broker: mỗi byte ingress được gửi thêm `RF−1 = 2` lần cho follower → traffic replication nội bộ ≈ `2 × 50 = 100 MB/s`; cộng egress cho consumer = `ingress × số consumer group` (nếu mọi group đọc hết).
- Cross-AZ: chi phí truyền dữ liệu giữa AZ → cân nhắc **follower fetching** (KIP-392) cho consumer, đánh đổi latency do HW lan truyền [KIP-392]; và rack-aware để không mất AZ [OPS].

**④ Ma trận tinh chỉnh (🧠 tổng hợp từ giá trị default đã nguồn):**

| Mục tiêu | Producer | Consumer | Broker/Topic |
|---|---|---|---|
| **Throughput tối đa** | `linger.ms` ↑ (≥5), `batch.size` ↑, `compression.type=lz4/zstd`, `acks=1` nếu chấp nhận | `fetch.min.bytes` ↑, `max.poll.records` phù hợp, nhiều partition | RF/min ISR vừa đủ, đĩa tốt, page cache lớn |
| **Latency thấp** | `linger.ms` thấp, không nén nặng | `fetch.max.wait.ms` thấp | ISR ổn định, tránh GC dài |
| **Độ bền tối đa** | `acks=all`, idempotence | `read_committed`/commit sau xử lý | RF=3, `min.insync.replicas=2`, `unclean=false` |

**⑤ Use case.** Bài toán "dựng cluster cho X MB/s, giữ Y ngày": dùng công thức ③; bài toán "vì sao pipeline chậm": dùng ma trận ④ để chọn *điều gì* tối ưu theo mục tiêu (throughput/latency/độ bền).

**⑥ Trade-off.** Mọi núm vặn đều đổi cái này lấy cái kia: `linger.ms`/`batch.size` ↑ → throughput ↑ nhưng latency ↑; nén ↑ → băng thông/đĩa ↓ nhưng CPU ↑; nhiều partition → song song ↑ nhưng overhead & thời gian failover ↑; `acks=all` + `min.insync.replicas=2` → bền hơn nhưng latency ghi & rủi ro từ chối ghi ↑ (B3) [DESIGN, CFG-P, CF-PARTITIONS].

**⑦ Lỗi thường gặp.** Tối ưu vi mô trước khi đo; "thêm partition cho nhanh" mà bottleneck là consumer xử lý chậm; bật TLS rồi ngạc nhiên vì tăng CPU/ mất zero-copy [DESIGN]; dùng RAID5 cho dữ liệu Kafka (tài liệu khuyến nghị nhiều ổ/JBOD vì RAID tốn write throughput và rebuild nặng) [HW]; ưu tiên **XFS** — tài liệu so sánh XFS cho "Request Local Time" tốt hơn (160 ms vs 250 ms+ cho EXT4 tốt nhất trong thử nghiệm đó) [HW].

---

## E8. Monitoring & troubleshooting

**① Mục đích.** Phát hiện sớm: mất cân bằng replica, consumer chậm, thread broker bão hoà, controller bất thường.

**② Bảng metric then chốt (đã đối chiếu tên MBean/ngưỡng trong [MON]):**

| Metric (MBean) | Ý nghĩa | Kỳ vọng / ngưỡng |
|---|---|---|
| `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` | Số partition có số replica trong ISR **nhỏ hơn** tổng số replica được gán | **0** |
| `kafka.server:type=ReplicaManager,name=UnderMinIsrPartitionCount` | Số replica trong ISR **nhỏ hơn** `min.insync.replicas` → *không ghi được* với `acks=all` | **0** |
| `kafka.controller:type=KafkaController,name=OfflinePartitionsCount` | Partition không có leader | **0** (🧠) |
| `kafka.controller:type=KafkaController,name=ActiveControllerCount` | Broker này có phải controller active? | "chỉ một broker trong cluster nên có giá trị 1" |
| `kafka.server:type=ReplicaManager,name=IsrShrinksPerSec` / `IsrExpandsPerSec` | Tần suất ISR co/giãn | Thấp ổn định; shrink/expand liên tục là dấu hiệu follower chập chờn (🧠) |
| `kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent` | % thời gian rảnh của network processor | 0–1, **lý tưởng > 0.3** |
| `kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent` | % rảnh của request handler | khoảng 0–1, tài liệu ghi *"ideally > 0.3"* [MON] |
| `kafka.network:type=RequestMetrics,name=TotalTimeMs,request={Produce\|FetchConsumer\|FetchFollower}` | Tổng thời gian xử lý request | Theo dõi p99 |
| `kafka.server:type=ReplicaManager,name=LeaderCount` | Số leader/broker | Cân bằng giữa broker |
| `kafka.server:type=ReplicaManager,name=ReassigningPartitions` | Partition đang reassign | Theo dõi khi di chuyển dữ liệu |
| `kafka.server:type=BrokerTopicMetrics,name=FailedProduceRequestsPerSec` | Produce lỗi | ~0 |
| `kafka.consumer:type=consumer-fetch-manager-metrics,client-id=…` → `records-lag-max` | Lag tối đa (do *consumer* publish, tính theo current offset) | Tăng liên tục = consumer chậm |
| Consumer: `rebalance-latency-avg`, `commit-latency-avg` | Sức khoẻ rebalance/commit | |

Công cụ CLI (đã có trong tài liệu): `kafka-consumer-groups.sh --describe --group G` in `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG` theo partition [OPS]; `kafka-leader-election.sh --election-type preferred --all-topic-partitions` để trả leadership về preferred replica [OPS]; `kafka-reassign-partitions.sh` với `--generate`/`--execute`/`--verify` để di chuyển replica [OPS]; `kafka-topics.sh --describe` xem Leader/Replicas/Isr.

**③ Cây chẩn đoán nhanh (🧠, dựa trên cơ chế đã nguồn):**
- *Producer timeout/`NotEnoughReplicas`* → kiểm tra `UnderMinIsrPartitionCount` → tìm follower rơi khỏi ISR (disk/GC/network) → `IsrShrinksPerSec`.
- *Consumer lag tăng* → (1) lag đều trên mọi partition hay lệch (hot key)? (2) rebalance liên tục (`rebalance-latency`)? (3) handler chậm (so với `max.poll.interval.ms`)? (4) broker: `FetchConsumer TotalTimeMs`, thread idle%.
- *Latency produce cao* → `TotalTimeMs` thành phần, idle% của handler/network, đĩa/page cache, `acks=all` chờ follower chậm.
- *Mất cân bằng tải* → `LeaderCount` lệch → chạy preferred election; reassign.

**④ Ví dụ đọc một output.** `kafka-consumer-groups.sh --bootstrap-server … --describe --group G` in từng partition với `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG`: lag lớn *chỉ ở một partition* gợi ý hot key hoặc poison pill; lag đều *mọi partition* gợi ý handler chậm hoặc thiếu consumer [OPS] (🧠 diễn giải).

**⑤ Use case.** Dashboard SLO (lag, URP, request latency), cảnh báo sớm trước khi khách hàng phát hiện, hậu kiểm sự cố (P8, S4–S7).

**⑥ Trade-off.** Nhiều metric → nhiễu cảnh báo; chỉ vài metric → mù điểm. 🧠 Nguyên tắc: cảnh báo theo *triệu chứng người dùng thấy* (lag/độ trễ end-to-end, partition không đủ ISR), còn metric nội bộ dùng để *chẩn đoán*.

> **Ngoài Apache Kafka — Cruise Control.** Dự án mã nguồn mở riêng (repo `linkedin/cruise-control`); README mô tả "tự động hoá việc cân bằng tải workload động và self-healing của cluster Kafka" [CRUISE-CONTROL]. Tính năng liệt kê trong README: theo dõi sử dụng tài nguyên broker/topic/partition, truy vấn trạng thái cluster (partition online/offline, ISR, replica dưới `min.insync.replicas`, log dir offline) và **sinh đề xuất rebalance đa mục tiêu** (rack-awareness, giới hạn dung lượng CPU/disk/network, cân bằng số replica/leader, phân bổ traffic leader) [CRUISE-CONTROL]. Công cụ có sẵn trong Kafka cho cùng bài toán ở mức thủ công: `kafka-reassign-partitions.sh` và `kafka-leader-election.sh` [OPS]. Cách triển khai/vận hành Cruise Control: ⚠️ CHƯA KIỂM CHỨNG.

**⑦ Lỗi thường gặp.** Chỉ giám sát lag *bằng broker-side tool* mà quên đo thời gian xử lý; cảnh báo dựa trên *một* metric; không cảnh báo `UnderMinIsr`.

---

## E9. Client ecosystem cho Java & Go

**① Java.** Client chính thức; mọi tính năng mới (KIP-848, share groups…) có ở đây trước. Producer: `Sender` thread + `RecordAccumulator` (C1); Consumer classic: `ConsumerCoordinator`/`AbstractCoordinator` (heartbeat thread, join/sync), consumer mới (`AsyncKafkaConsumer`): background `ConsumerNetworkThread` [SRC-AKC]; `KafkaShareConsumer` cho share groups [SRC-SC]. Producer **thread-safe**, Consumer **không** [SRC-KP], [SRC-KC].

**② Go — bốn lựa chọn phổ biến** (đã đọc README của từng repo ngày 13/12/2026):

| Thư viện | Bản chất | Điểm đã xác nhận | Lưu ý |
|---|---|---|---|
| **confluent-kafka-go** | Wrapper (cgo) quanh **librdkafka** (client C) | README: "librdkafka, a finely tuned C client… làm đúng ở một nơi"; yêu cầu Go & librdkafka phiên bản tối thiểu ghi trong README [CFG-GO]. INTRODUCTION.md của librdkafka có mục *Transactional Producer* và mục *Next Generation Consumer Group Protocol (KIP-848)* [RDKAFKA] | Cần toolchain cgo/libs; thư viện C hỗ trợ ≠ binding Go đã phơi ra API tương ứng — phải kiểm tra từng API trong `confluent-kafka-go` (⚠️ CHƯA KIỂM CHỨNG phần binding) |
| **franz-go** (`twmb/franz-go`) | **Pure Go**, "feature complete", Kafka 0.8.0 → 4.4+ | README: hỗ trợ transactions, **EOS**, idempotent & transactional producer, balancer cooperative-sticky, rack-aware (KIP-881) và **server-side balancing (KIP-848)** [FRANZ] | Không cần cgo; cộng đồng nhỏ hơn Sarama/Confluent về mặt thương hiệu (🧠) |
| **segmentio/kafka-go** | Pure Go, API `Reader`/`Writer` đơn giản | Hỗ trợ consumer group (khai báo `GroupID` trong `ReaderConfig`); `ReadMessage` tự commit offset khi dùng consumer group [KAFKAGO]. README tự mô tả đối chiếu với wrapper cgo của Confluent | Transactions/EOS: **không thấy** trong README đã đọc (⚠️ CHƯA KIỂM CHỨNG — đừng khẳng định "không hỗ trợ") |
| **IBM/sarama** | Pure Go, trước đây thuộc Shopify, nay trong tổ chức IBM | README xác nhận repo thuộc IBM [SARAMA] | Tính năng EOS/KIP-848 và tình trạng bảo trì: ⚠️ CHƯA KIỂM CHỨNG |

**③ Kiến trúc & tương tác.** Mọi client nói chung một *giao thức Kafka* với broker nhưng khác nhau ở: ngôn ngữ/runtime (cgo vs pure Go), mức hỗ trợ KIP (idempotence, transactions, KIP-848, rack-aware), mô hình API (poll-loop vs `Reader` trừu tượng). Quyết định chọn thư viện thực chất là quyết định về **tập tính năng được hỗ trợ** và **chi phí vận hành** (build với cgo, cập nhật theo broker) (🧠, từ bảng ②).

**④ Ví dụ API (trích đúng mẫu README):**
```go
// franz-go
cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.ConsumeTopics("foo"))
// confluent-kafka-go
p, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": "localhost"})
// kafka-go
r := kafka.NewReader(kafka.ReaderConfig{ /* Brokers, GroupID, Topic ... */ })
m, err := r.ReadMessage(context.Background())   // tự commit offset khi có GroupID
```

**⑤ Use case & cách chọn (🧠).** Cần EOS/transactions + tính năng mới sớm + không muốn cgo → xem `franz-go` (README xác nhận transactions, EOS, KIP-848) [FRANZ]; cần hành vi trưởng thành của librdkafka và chấp nhận cgo → `confluent-kafka-go` [CFG-GO], [RDKAFKA]; nhu cầu consumer-group đơn giản → `kafka-go` [KAFKAGO]; hệ thống sẵn có dùng Sarama → đánh giá nhu cầu nâng cấp theo tình trạng bảo trì (⚠️ CHƯA KIỂM CHỨNG) [SARAMA].

**⑥ Trade-off.** cgo: build/cross-compile/độ trễ gọi C phức tạp hơn nhưng tận dụng thư viện C chín muồi; pure Go: dễ build, kiểm soát luồng/goroutine hơn nhưng phải kiểm tra từng tính năng (EOS, KIP-848) của *từng* thư viện (🧠).

**⑦ Lỗi thường gặp khi dùng Go (🧠 kinh nghiệm; mỗi điểm là hệ quả của cơ chế đã nêu):**
1. **Thứ tự theo partition**: nếu "goroutine per message" thì mất thứ tự — chỉ song song hoá *giữa các partition/key*, giữ tuần tự trong từng partition (§A2, C3).
2. **Commit sau khi xử lý xong** (at-least-once); thư viện auto-commit kiểu `ReadMessage` (kafka-go) có thể commit *trước khi* handler hoàn tất — cần nắm rõ hành vi để không mất message (D1).
3. **Graceful shutdown**: dừng nhận, xử lý nốt, commit, rời group (tránh chờ `session.timeout.ms`) [SRC-KC: leave group khi close].
4. **Rebalance callback**: cleanup trước khi mất partition; với cooperative/KIP-848, callback assign/revoke là *incremental* (C4).
5. **Kiểm tra hỗ trợ KIP-848** của chính thư viện/phiên bản đang dùng trước khi bật `group.protocol=consumer` (README franz-go và librdkafka có đề cập; các thư viện khác: kiểm tra) [FRANZ], [RDKAFKA].
6. **Idempotence/EOS** phụ thuộc thư viện: xác nhận từng tính năng thay vì giả định cùng hành vi với client Java.


---

# PHẦN P — KỊCH BẢN PRODUCTION (8 CHỦ ĐỀ BẮT BUỘC)

> Mỗi kịch bản theo khuôn: **Bối cảnh & triệu chứng → Nguyên nhân gốc (cơ chế) → Chẩn đoán → Khắc phục → Thiết kế phòng ngừa → Trade-off.** Các phát biểu về cơ chế có nhãn nguồn; khuyến nghị thiết kế do biên soạn tổng hợp mang nhãn 🧠.

## P1. Message delivery guarantees — "Message bị mất / không biết có mất không"

**Bối cảnh.** Đơn hàng đã `200 OK` ở REST nhưng event không tới consumer.

**Nguyên nhân gốc có thể (từ cơ chế đã nguồn):**
1. `acks=0/1` hoặc ISR co về 1 với `min.insync.replicas=1` → leader chết là mất [CFG-P], [DESIGN – Availability and Durability].
2. Producer **không kiểm tra callback/Future** → lỗi `send()` bị nuốt (C1).
3. `unclean.leader.election.enable=true` hoặc (cũ) truncate theo HW trên cluster rất cũ [CFG-T], [KIP-101].
4. Consumer **commit trước khi xử lý** (hoặc auto-commit + xử lý async) → crash là mất [DESIGN – Message Delivery Semantics], [SRC-KC].
5. Retention ngắn hơn lag của consumer: offset trỏ tới dữ liệu đã bị xoá → `auto.offset.reset` quyết định nhảy tới `latest` (mất) hay `earliest` [CFG-C].
6. Consumer group mới với `auto.offset.reset=latest` bỏ qua dữ liệu có sẵn [CFG-C].

**Chẩn đoán.** (a) `kafka-topics.sh --describe` xem `Replicas`/`Isr`/RF [OPS]; (b) kiểm tra cấu hình hiệu lực của topic: `min.insync.replicas`, `unclean.leader.election.enable`; (c) log producer: callback có exception? (d) `kafka-consumer-groups.sh --describe` xem `CURRENT-OFFSET`/`LOG-END-OFFSET` [OPS]; (e) so retention (`retention.ms`) với thời gian lag.

**Khắc phục & thiết kế (🧠 + [CFG-*]):**
```properties
# Topic quan trọng
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
# Producer
acks=all
enable.idempotence=true
# Consumer
enable.auto.commit=false      # commit SAU khi xử lý xong
auto.offset.reset=earliest    # cho group mới nếu cần đọc từ đầu
```
Kèm: callback luôn log/đếm lỗi; alert `UnderMinIsrPartitionCount>0` [MON]; theo dõi lag so với retention.

**Trade-off.** Ưu tiên không-mất thì `acks=all` + min ISR=2 làm **từ chối ghi** khi chỉ còn 1 replica (đánh đổi availability) [DESIGN]. **Câu trả lời chuẩn khi phỏng vấn:** "Kafka đảm bảo message *đã committed* không mất chừng nào còn ≥1 in-sync replica sống; để một lần `send` được coi là committed phải `acks=all` và `min.insync.replicas` đủ; phần còn lại phụ thuộc consumer commit đúng thời điểm."

---

## P2. Ordering & partitioning — "Thứ tự bị đảo", "partition nóng"

**Bối cảnh.** Trạng thái đơn hàng bị ghi đè sai thứ tự (PAID sau CANCELLED); một vài partition lag cao, phần còn lại rảnh.

**Nguyên nhân gốc:**
1. Chỉ có thứ tự **trong partition** [DESIGN]; event cùng aggregate nhưng **khác key** → khác partition.
2. Producer retry với `max.in.flight>1` mà không bật idempotence → đảo batch [CFG-P]; bật idempotence thì giữ thứ tự (accumulator chặn drain batch mới khi đang retry) [SRC-RA].
3. **Tăng số partition** → ánh xạ `hash(key) mod N` đổi → event mới của cùng key sang partition khác, có thể được xử lý song song/đảo thứ tự với event cũ chưa tiêu thụ hết (🧠, từ cơ chế hash key [DESIGN – The Producer]; cảnh báo vận hành khi tăng partition [OPS]).
4. Consumer xử lý **song song trong một partition** (thread pool/goroutine per message) làm mất thứ tự ở tầng ứng dụng (🧠).
5. **Hot partition**: key phân bố lệch (một tenant/customer chiếm phần lớn), hoặc key null + sticky partition với throughput thấp.

**Chẩn đoán.** Lag theo từng partition (`kafka-consumer-groups.sh --describe`) [OPS]; phân phối key (đếm theo key-prefix); so offset của event liên quan.

**Khắc phục & thiết kế:**
- Chọn key = **thực thể cần thứ tự** (orderId, accountId), không phải userId nếu thứ tự theo order mới là cần.
- Bật idempotence, giữ `max.in.flight ≤ 5` [CFG-P].
- **Không tăng partition của topic phụ thuộc thứ tự** trừ khi chấp nhận một "ranh giới" thứ tự; kế hoạch đúng: tạo topic mới với số partition mong muốn + migrate (🧠).
- Hot key: *salting* (thêm hậu tố vào key để rải) đánh đổi bằng **mất thứ tự** giữa các salt (🧠); hoặc tách tenant lớn thành topic riêng.
- Consumer: song song theo *key/partition*, tuần tự trong cùng key.

**Trade-off.** Thứ tự chặt ↔ song song. Muốn song song cao mà không cần thứ tự theo key → cân nhắc share group (C5) [KIP-932].

---

## P3. Consumer group rebalancing — "Rebalance storm"

(Chi tiết cơ chế ở C4; đây là runbook.)

**Triệu chứng.** Consumer liên tục "Revoking/Assigning", lag tăng theo từng đợt, xuất hiện `CommitFailedException`, throughput dao động.

**Nguyên nhân gốc (xếp theo xác suất, 🧠 + nguồn):**
1. **Xử lý một batch > `max.poll.interval.ms` (5 phút mặc định)** → client rời group → rebalance [SRC-KC], [CFG-C].
2. GC/stall > `session.timeout.ms` (45 s mặc định classic) → bị coi chết [CFG-C].
3. **Deploy rolling** (mỗi pod restart → join/leave) trong khi dùng eager protocol → mỗi lần restart làm *cả group* dừng [RB].
4. Autoscaling co/giãn consumer liên tục.
5. Mạng chập chờn tới coordinator.

**Chẩn đoán.** Log consumer ("consumer poll timeout has expired…" — thông điệp có trong code classic) [SRC-AC]; metric `rebalance-latency-avg`, `commit-latency-avg` [MON]; so thời gian xử lý batch với `max.poll.interval.ms`.

**Khắc phục tức thời.** Giảm `max.poll.records` (500 mặc định) để mỗi vòng xử lý ngắn hơn; tăng `max.poll.interval.ms` đủ rộng; tạm dừng autoscaling.

**Thiết kế phòng ngừa:**
- **Static membership**: `group.instance.id` duy nhất/instance → restart nhanh không rebalance (trong session timeout) [DESIGN].
- **Cooperative sticky** (`partition.assignment.strategy` bỏ Range, thêm CooperativeSticky qua một rolling bounce) [CFG-C].
- **KIP-848**: `group.protocol=consumer` — incremental, không global barrier; nhớ giới hạn client-side assignor/rack-aware ở 4.4 [RB].
- Tách xử lý nặng khỏi thread poll (pause/resume partition khi chờ xử lý; gọi `poll` đều) (🧠; API `KafkaConsumer.pause(Collection<TopicPartition>)` tồn tại trong mã nguồn [SRC-KC]).

**Trade-off.** Static membership: phát hiện lỗi chậm hơn (phải chờ session timeout mới chuyển partition). KIP-848: phụ thuộc client library hỗ trợ [RB], [FRANZ].

---

## P4. Retry & Dead-Letter Queue

**Bối cảnh.** Một message "độc" (poison pill) làm consumer lỗi lặp lại; hoặc dependency downstream tạm thời hỏng.

**Cơ chế & các lựa chọn:**

| Cách | Mô tả | Giữ thứ tự? | Rủi ro |
|---|---|---|---|
| **Blocking retry tại chỗ** (retry N lần/backoff rồi mới commit) | Không commit offset cho tới khi xử lý được | **Có** | Một message hỏng chặn cả partition; dễ vượt `max.poll.interval.ms` → rebalance (C3) |
| **Retry topic** (`orders.retry.1m`, `.10m`) + DLQ cuối | Lỗi → publish sang retry topic rồi commit offset gốc; consumer retry topic đọc sau độ trễ | **Mất thứ tự** giữa message | Cần thiết kế delay, giới hạn số lần, chống vòng lặp |
| **DLQ topic** sau N lần | Message không xử lý được → topic `*.dlq` kèm header (lỗi, topic/partition/offset gốc, số lần thử) để điều tra/replay | Không | DLQ không ai nhìn = "mất dữ liệu có hệ thống" |
| **Connect sink DLQ** | `errors.tolerance=all` + `errors.deadletterqueue.topic.name` [CONNECT-UG] | — | `tolerance=all` âm thầm bỏ qua nếu không giám sát DLQ |
| **Share group DLQ (4.4)** | Record bị reject hoặc đạt `share.delivery.count.limit` (mặc định 5) → DLQ topic (KIP-1191) [BLOG44], [KIP-1191], [CFG-G] | Không áp dụng (không có thứ tự partition) | Cần `share.version=2` |
| **Streams** | Handler tuỳ biến chuyển record hỏng sang quarantine topic [STREAMS-CFG] | — | Tự cài |

(Nguồn kiến trúc retry-topic: bài của Uber về reprocessing đáng tin cậy được thử tải nhưng trả về HTTP 406 → **không dùng làm nguồn**; các "retry topic" ở trên là pattern 🧠.)

**Phân loại lỗi (🧠 — điểm quyết định):**
- *Lỗi tạm thời* (timeout, 503) → retry có backoff.
- *Lỗi vĩnh viễn* (JSON sai schema, validation) → **thẳng DLQ**, đừng retry.
- *Lỗi không phân loại được* → retry hữu hạn rồi DLQ.

**Thiết kế DLQ tốt:**
1. Header chứa: exception, topic/partition/offset gốc, timestamp, số lần thử (Connect cung cấp `context.headers` [CONNECT-UG]; share group DLQ ghi cả delivery count gốc nếu biết [KIP-1191]).
2. **Giám sát**: alert khi DLQ có message; dashboard tuổi message DLQ.
3. **Replay có kiểm soát** (tool đọc DLQ → publish lại topic gốc/retry).
4. DLQ cùng RF/min ISR như topic gốc.

**Trade-off.** Blocking retry giữ thứ tự nhưng rủi ro tắc nghẽn; non-blocking tăng thông lượng nhưng đảo thứ tự → chỉ dùng cho workload không cần thứ tự giữa message lỗi và message sau.

---

## P5. Duplicate messages & idempotency

**Bối cảnh.** Khách bị trừ tiền hai lần / email gửi hai lần.

**Duplicate đến từ đâu (cơ chế):**
1. **Producer**: retry sau mất response → trùng; idempotence chặn trường hợp này *trong một session* [KIP-98], [SRC-KP]; app-level re-send thì không chặn được [SRC-KP]. Producer restart → PID mới → không dedupe xuyên session (cần `transactional.id`).
2. **Consumer**: xử lý xong chưa kịp commit → rebalance/crash → xử lý lại (at-least-once) [DESIGN].
3. **Rebalance**: batch đang xử lý bị giao cho consumer khác khi quá `max.poll.interval.ms` [SRC-KC].
4. **Relay outbox** publish lặp (D3).
5. **MM2/replication** nhiều chiều (E4) 🧠.
6. **Share group**: lock hết hạn trước khi ack → giao cho consumer khác (C5) [DESIGN].

**Giải pháp theo tầng:**

| Tầng | Kỹ thuật | Nguồn |
|---|---|---|
| Producer | `enable.idempotence=true` (mặc định); không re-send ở app-level | [CFG-P], [SRC-KP] |
| Kafka→Kafka | Transactions + `read_committed` + `sendOffsetsToTransaction` | [DESIGN], [TXN] |
| Consumer→DB | **Idempotent consumer**: bảng `processed_events(event_id UNIQUE)` trong *cùng transaction* với side-effect; hoặc upsert theo khoá tự nhiên | [DESIGN] (primary key → idempotent), 🧠 |
| Consumer→API ngoài | Gửi `Idempotency-Key` (= event id) nếu API hỗ trợ; nếu không, ghi nhận trạng thái "đã gọi" trước khi gọi (outbox phía consumer) | 🧠 |
| Thiết kế event | Mỗi event có `event_id` bất biến (UUID/ULID) và `aggregate_version` | 🧠 |

**Chẩn đoán.** Đếm `event_id` trùng ở sink; đối chiếu thời điểm duplicate với sự kiện rebalance/deploy; kiểm tra có `retries` ở tầng ứng dụng bao quanh `send()`.

**Trade-off.** Dedupe store tốn lưu trữ & phải có TTL ≥ cửa sổ redelivery; exactly-once của Kafka không thay thế được idempotency ở biên hệ thống.

---

## P6. Replication & fault tolerance — "Broker/AZ chết"

**Kịch bản & hành vi mong đợi** (bảng B6 là cơ sở): leader chết → controller bầu leader mới từ ISR/ELR, follower truncate theo epoch [DESIGN], [ELR], [KIP-101]; producer/consumer refresh metadata & retry.

**Runbook broker down:**
1. Xác nhận: `UnderReplicatedPartitions` > 0, `ActiveControllerCount` đúng, `OfflinePartitionsCount` = 0 [MON].
2. Nếu `OfflinePartitionsCount > 0`: partition không có leader — tìm replica ISR/ELR; **tránh vội bật unclean election** (đánh đổi mất dữ liệu committed) [DESIGN], [ELR].
3. Khi broker quay lại: nó là follower → đồng bộ lại → vào ISR; `auto.leader.rebalance.enable` trả leader về preferred replica [OPS].
4. Sau sự cố: kiểm tra ISR shrink/expand, lag replication, dung lượng đĩa.

**Disk đầy / disk hỏng (🧠):** broker có thể ngừng nhận ghi; với RF ≥ 3 & rack-aware, mất một broker/ổ không mất dữ liệu committed; khôi phục bằng replica từ broker khác (đồng bộ lại đầy đủ trước khi vào ISR [DESIGN]). Tài liệu khuyến nghị nhiều ổ + không dùng RAID thay replication [HW].

**Mất cả AZ:** cần replica ở ≥3 rack/AZ (`broker.rack`; một partition trải `min(#racks, RF)` rack) [OPS]; `min.insync.replicas=2` để vẫn ghi được khi mất 1 AZ trong RF=3.

**Mất cả KRaft quorum:** cần đa số controller; 3 controller chịu 1 lỗi, 5 chịu 2 [KRAFT]. Thay đĩa controller: có mục *Replace KRaft Controller Disk* trong tài liệu [HW].

**Kiểm thử (🧠):** "game day" định kỳ: kill broker leader, ngắt mạng một AZ, quan sát ISR/lag/producer error và thời gian phục hồi.

**Trade-off.** RF=3 tốn 3× đĩa và băng thông replication; stretch nhiều region làm tăng latency `acks=all` (E4).

---

## P7. Performance & scalability — "Throughput không lên / lag không giảm"

**Quy trình điều tra (🧠, bám các cơ chế đã nguồn):**
1. **Xác định nút cổ chai theo tầng**: producer (batching/compression/`buffer.memory`/`max.block.ms`) → broker (handler/network idle, đĩa, page cache) → consumer (handler xử lý, `max.poll.records`, số partition).
2. **Producer**: tăng `linger.ms`/`batch.size`, bật nén; xem `buffer.memory` có hết không (send bị block) [CFG-P].
3. **Broker**: `RequestHandlerAvgIdlePercent`/`NetworkProcessorAvgIdlePercent` (lý tưởng > 0.3) [MON]; đĩa/page cache; TLS làm mất zero-copy [DESIGN]; replication fan-out (RF).
4. **Consumer**: lag tăng đều → xử lý chậm hơn tốc độ vào → tăng song song (partition + consumer) hoặc tối ưu handler. **Consumer > partition thì thừa** (chỉ share group mới vượt được) [DESIGN – The Share Consumer].
5. **Mở rộng broker**: thêm broker không tự dời partition cũ → cần reassign (`kafka-reassign-partitions.sh`) [OPS]; theo dõi `ReassigningPartitions` [MON]; tài liệu vận hành có ví dụ `kafka-reassign-partitions.sh … --execute … --throttle <bytes/s>` để giới hạn băng thông reassign [OPS].
6. **Mở rộng topic**: tăng partition → remap key (§A2/P2).

**Back-of-envelope (số giả định):** 20k msg/s × 1 KiB ≈ 20 MB/s ingress; RF=3 → ~40 MB/s replication traffic ngoài ingress; nếu 3 consumer group đọc hết → ~60 MB/s egress. (Chỉ minh hoạ cách tính.)

**Trade-off.** Throughput ↔ latency (batching), throughput ↔ durability (`acks`), số partition ↔ chi phí vận hành (E7).

---

## P8. Monitoring & troubleshooting — "Runbook sự cố"

**Bộ cảnh báo tối thiểu (🧠, metric đã nguồn ở E8):**
| Mức | Điều kiện | Ý nghĩa |
|---|---|---|
| **Page** | `UnderMinIsrPartitionCount > 0` | Producer `acks=all` đang bị từ chối ghi |
| **Page** | `OfflinePartitionsCount > 0` | Mất khả dụng partition |
| **Page** | Tổng `ActiveControllerCount` ≠ 1 | Controller bất thường |
| **Ticket** | `UnderReplicatedPartitions > 0` kéo dài | Mất dự phòng |
| **Ticket** | Consumer lag tăng liên tục / vượt SLA | Chậm xử lý |
| **Ticket** | Idle% của network/request handler thấp (< 0.3) | Broker bão hoà |
| **Ticket** | DLQ có message mới | Dữ liệu lỗi cần xử lý |

**Quy trình 5 bước (🧠):** (1) *Phạm vi*: một topic/group hay toàn cluster? (2) *Control plane*: controller, KRaft quorum, `OfflinePartitions`. (3) *Replication*: ISR/URP/min-ISR. (4) *Tải*: idle%, TotalTimeMs, đĩa/network. (5) *Client*: lỗi producer, rebalance, lag, thời gian xử lý.

**Lệnh hữu ích** [OPS]: `kafka-topics.sh --describe`, `kafka-consumer-groups.sh --describe --group`, `kafka-leader-election.sh --election-type preferred`, `kafka-reassign-partitions.sh`; `kafka-dump-log.sh` để soi segment/snapshot [KRAFT].

**Postmortem checklist.** Mốc thời gian; thay đổi gần nhất (deploy, config, scale); RF/min-ISR/acks lúc sự cố; có mất dữ liệu committed không (đối chiếu `UnderMinIsr`/unclean); biện pháp ngăn tái diễn.

---

# PHẦN G — PATTERN KIẾN TRÚC & SO SÁNH CÔNG NGHỆ

## G1. Pattern kiến trúc với Kafka

| Pattern | Ý tưởng | Điểm cần chú ý (cơ chế đã nguồn) |
|---|---|---|
| **Event-driven microservices** | Service phát *event* (đã xảy ra), service khác phản ứng, tách rời thời gian | Consumer group độc lập đọc cùng topic; replay vì log giữ lại [DESIGN] |
| **Transactional Outbox + CDC** | Ghi state + outbox trong một DB transaction; Debezium chuyển ra Kafka | At-least-once → idempotent consumer (D3) [MS-OUTBOX], [DBZ-OUTBOX] |
| **Event sourcing / CQRS** | Log event là nguồn sự thật; read model dựng từ replay | Compaction chỉ giữ *trạng thái mới nhất mỗi key*, **không** phải lịch sử đầy đủ [DESIGN – Log Compaction]; cần retention dài/tiered storage cho replay (§A5) |
| **Saga (orchestration/choreography)** | Chuỗi giao dịch cục bộ + bù trừ | Mỗi bước idempotent; theo dõi trạng thái bằng event (🧠) |
| **Stream processing / materialized view** | Aggregation, join trên stream | Kafka Streams, changelog + state store (E3) |
| **Data integration (CDC/ETL)** | Kafka Connect nối DB↔Kafka↔sink | E2 |
| **Log aggregation / metrics pipeline** | Gom log từ nhiều nguồn | Use case gốc của Kafka [DESIGN – Efficiency] |
| **Retry/DLQ topics** | Xử lý lỗi không chặn luồng | P4 |
| **Claim-check** | Payload lớn lưu ngoài (S3), event mang tham chiếu | Giới hạn ~1 MiB/batch mặc định [CFG-B] |

**Thiết kế topic (🧠):** *đặt tên* theo `<domain>.<entity>.<event-type>.<version>`; *một topic = một loại event có cùng schema/vòng đời*; chọn key theo thực thể cần thứ tự; tránh "một topic cho mỗi entity" (bùng nổ topic/partition, E7); cân nhắc retention & compaction theo mục đích (§A4); đặt `min.insync.replicas` & RF tường minh (đừng dựa vào auto-create với `default.replication.factor`=1 [CFG-B]).

**Anti-pattern (🧠):** dùng Kafka như database truy vấn; request/reply đồng bộ qua Kafka cho đường nóng; payload khổng lồ; quá nhiều partition "cho chắc"; consumer không idempotent; không giám sát DLQ; chia sẻ một consumer group giữa các ứng dụng không liên quan.

## G2. Khung so sánh Kafka với các lựa chọn khác

> Cảnh báo độ tin cậy: so sánh chi tiết tính năng của sản phẩm khác (RabbitMQ, Pulsar, SQS/SNS, Kinesis, Redpanda) **không được kiểm chứng bằng nguồn chính thức** của các sản phẩm đó trong phiên biên soạn; bảng dưới chỉ so sánh ở mức *mô hình* và phần Kafka có nguồn. Khi phỏng vấn, hãy nói "theo mô hình thiết kế…" và tránh khẳng định số liệu hiệu năng.

| Trục | Kafka | Message queue truyền thống (ví dụ RabbitMQ/SQS) 🧠 |
|---|---|---|
| Mô hình | **Log** phân vùng, giữ lại theo retention; consumer *kéo* và giữ offset [DESIGN] | Queue: message bị xoá sau ack; broker theo dõi trạng thái từng message |
| Replay | Có (rewind offset) [DESIGN – Consumer Position] | Thường không (message đã ack) |
| Thứ tự | Trong partition [DESIGN] | Tuỳ sản phẩm/cấu hình |
| Scale consumer | Giới hạn bởi số partition (consumer group); share group gỡ giới hạn [DESIGN] | Thường scale theo số worker tuỳ ý |
| Routing linh hoạt | Hạn chế (theo topic/key) | Phong phú hơn (exchange/binding…) 🧠 |
| Xử lý lỗi từng message | Share groups: ack/reject/delivery count/DLQ (4.2–4.4) [DESIGN], [BLOG44]; consumer group: tự xây retry/DLQ (P4) | Thường có sẵn (visibility timeout, DLQ…) 🧠 |
| Throughput | Rất cao nhờ batch/zero-copy [DESIGN – Efficiency] | Tuỳ sản phẩm |
| Vận hành | Tự quản (hoặc managed); KRaft đã bỏ ZooKeeper [UP40] | Tuỳ sản phẩm |

**Khung ra quyết định (🧠):**
- Cần **replay, nhiều consumer độc lập, throughput lớn, event sourcing/stream processing** → Kafka.
- Cần **task queue đơn giản, ack từng message, routing phức tạp, throughput vừa** → queue truyền thống; hoặc Kafka share groups (4.2+) nếu đã có Kafka và chấp nhận trade-off [DESIGN].
- Cần **managed, ít ops** → dịch vụ managed (SQS/Kinesis/MSK/Confluent Cloud…) — đánh đổi chi phí & lock-in (⚠️ không kiểm chứng chi tiết sản phẩm).
- Pulsar/Redpanda: kiến trúc/triển khai khác Kafka (⚠️ CHƯA KIỂM CHỨNG trong phiên này) — chỉ nên so sánh khi đã đọc tài liệu chính thức của chúng.

## G3. Hướng đi của Kafka (để trả lời "Kafka đang đi đâu?")
- KIP-848 → mặc định ở 5.0, chỉ còn protocol mới trong KafkaConsumer ở 6.0 [RB].
- Share groups trưởng thành (4.2 production-ready, DLQ ở 4.4) [BLOG42], [BLOG44].
- Tiered storage ngày càng sâu: KIP-1241 (4.4) [UP44]; KIP-1176 (tier cả active segment) đã bị **rút (Withdrawn)** nên không phải lộ trình hiện hành [KIP-1176].
- **KIP-1150 Diskless Topics**: loại topic mới, chạy song song với topic cổ điển, mục tiêu giảm chi phí hạ tầng (đặc biệt cross-AZ replication) bằng cách dùng object storage thay vì replicate segment đang ghi — động cơ nêu trong KIP: Tiered Storage chỉ tier segment không còn active nên *vẫn cần replication + durable storage cho active segment* [KIP-1150]. Trang KIP ghi **"Current state: Accepted"** và nói rõ việc chấp nhận KIP chỉ là đồng thuận về *nhu cầu*, chưa chốt chi tiết triển khai; chi tiết nằm ở các KIP con (KIP-1163 *Diskless Core*, KIP-1164 *Diskless Coordinator* — chỉ được **nêu tên** trong KIP-1150, trang của chúng chưa được đọc) [KIP-1150]. Không thấy trong ghi chú nâng cấp 4.4 đã đọc → coi là **chưa GA** (⚠️ trạng thái triển khai hiện tại CHƯA KIỂM CHỨNG).
- Streams Rebalance Protocol (KIP-1071): có trong 4.4 như tuỳ chọn `group.protocol=streams` (⚠️ mức GA chưa kiểm chứng) [STREAMS-CFG].


---

# PHẦN F — NGÂN HÀNG CÂU HỎI PHỎNG VẤN

**Cách dùng.** Mỗi câu có đủ 5 phần: **Đáp án kỳ vọng** (nói được trong 1–2 phút) · **Cơ chế bên dưới** (để tự suy ra, có nguồn) · **Follow-up** (người phỏng vấn thường hỏi tiếp) · **Đáp án sai thường gặp** · **Nhà tuyển dụng đánh giá gì**. Nhãn `[KEY]`/🧠/⚠️ theo quy ước §0.1. Hãy **tự trả lời thành tiếng trước khi đọc đáp án**.

Mục lục câu hỏi: **Level 1 — Fundamental (F1–F15)** · **Level 2 — Advanced technical (A1–A16)** · **Level 3 — System design & troubleshooting (S1–S11)**.

---

## LEVEL 1 — FUNDAMENTAL

### F1. Kafka là gì và khác message queue truyền thống ở điểm nào?
- **Đáp án kỳ vọng:** Kafka là nền tảng event streaming xây trên **log phân vùng, append-only, bền vững**. Message *không bị xoá khi đã đọc*; được giữ theo retention. Consumer *kéo* dữ liệu và tự giữ vị trí (offset) nên có thể đọc lại (replay); nhiều consumer group đọc độc lập cùng dữ liệu. Queue truyền thống: broker theo dõi trạng thái từng message và xoá sau ack.
- **Cơ chế:** vị trí consumer chỉ là **một số nguyên mỗi partition** nên "ack" rất rẻ và rewind dễ [DESIGN – Consumer Position]; log lưu bằng file, dựa page cache [DESIGN – Persistence]. Từ 4.2 có *share groups* cho semantics giống queue [DESIGN – The Share Consumer], [BLOG42].
- **Follow-up:** (1) Vì sao Kafka chọn pull? (F14) (2) Khi nào *không* nên dùng Kafka? (3) Share groups thay đổi bức tranh thế nào?
- **Sai thường gặp:** "Kafka là queue nhanh hơn RabbitMQ"; "message bị xoá khi consumer đọc xong"; "Kafka là database".
- **Đánh giá:** mô hình tư duy *log* (không chỉ định nghĩa), biết trade-off so với queue.

### F2. Topic, partition, offset và record là gì? Offset có duy nhất trên toàn topic không?
- **Đáp án kỳ vọng:** Topic = luồng logic; partition = log có thứ tự, đơn vị song song/phân tán; offset = số nguyên 64-bit **chỉ duy nhất trong một partition**; record = (key, value, headers, timestamp). Định danh một message = (topic, partition, offset).
- **Cơ chế:** mỗi partition là một thư mục (`my-topic-0`…) gồm các segment đặt tên theo offset đầu [IMPL-LOG]; offset là bộ đếm theo partition [IMPL-LOG]; record gói trong *record batch* [MSGFMT].
- **Follow-up:** (1) Chuyện gì xảy ra với offset sau compaction? (offset không đổi, có thể có "lỗ hổng" [DESIGN – Log Compaction Basics]) (2) Record batch header chứa gì? (§A2)
- **Sai:** "offset duy nhất toàn topic"; "offset là số thứ tự message của producer".
- **Đánh giá:** nền tảng chính xác; phân biệt phạm vi offset.

### F3. Kafka đảm bảo thứ tự như thế nào? Làm sao đảm bảo mọi event của một user được xử lý theo thứ tự?
- **Đáp án kỳ vọng:** Thứ tự **chỉ trong từng partition**, không toàn topic. Dùng **key = userId** → hash tới cùng partition → consumer thấy theo đúng thứ tự gửi. Để giữ thứ tự khi retry: bật idempotence (mặc định).
- **Cơ chế:** producer phân partition bằng hash(key) [DESIGN – The Producer], [CFG-P `partitioner.class`]; một partition do đúng một consumer trong group xử lý [DESIGN – Consumer Position]; retry không đảo thứ tự nhờ idempotence [SRC-RA].
- **Follow-up:** (1) Tăng partition thì sao? (remap key → gãy thứ tự ranh giới) (2) Retry + `max.in.flight=5` có đảo không? (không, nếu idempotence) (3) Xử lý song song trong một partition thì sao? (mất thứ tự ở app)
- **Sai:** "Kafka đảm bảo thứ tự toàn cục"; "key giúp song song hoá" (key đảm bảo *locality*, không phải throughput).
- **Đánh giá:** biết giới hạn ordering, liên hệ key↔partition↔consumer.

### F4. Producer gửi message như thế nào? `acks` là gì?
- **Đáp án kỳ vọng:** `send()` bất đồng bộ: serialize → chọn partition → thêm vào buffer theo batch → thread nền gửi tới **leader**. `acks`: `0` không chờ; `1` leader ghi xong là ack; `all` chờ **toàn bộ ISR**. Mặc định hiện nay `acks=all`, idempotence bật.
- **Cơ chế:** RecordAccumulator + Sender (C1) [SRC-RA], [SRC-SENDER]; định nghĩa `acks` [CFG-P]; mặc định `acks=all`, `enable.idempotence=true` [CFG-P], [SRC-KP].
- **Follow-up:** (1) `linger.ms`, `batch.size`? (5 ms/16 KiB; 4.0 đổi từ 0) (2) `send()` lỗi thì làm gì? (callback; không re-send mù) (3) `acks=all` có đủ để không mất dữ liệu? (câu A1)
- **Sai:** "`acks=all` = ghi ra đĩa trên mọi replica"; "`send()` là đồng bộ".
- **Đánh giá:** hiểu đường đi của message & tham số quan trọng.

### F5. Consumer group là gì? Số consumer nhiều hơn số partition thì sao?
- **Đáp án kỳ vọng:** Nhóm consumer cùng `group.id` chia nhau partition: mỗi partition **chỉ một** consumer trong group tại một thời điểm. Consumer thừa (> số partition) ở trạng thái rảnh. Nhiều group độc lập đọc cùng topic. (Share group: số consumer có thể vượt số partition.)
- **Cơ chế:** [DESIGN – Consumer Position]; share group [DESIGN – The Share Consumer].
- **Follow-up:** (1) Làm sao scale khi consumer là nút cổ chai mà đã bằng số partition? (tăng partition + remap key, hoặc share group, hoặc tối ưu handler) (2) Rebalance là gì? (F11)
- **Sai:** "thêm consumer luôn tăng throughput".
- **Đánh giá:** hiểu ràng buộc song song = partition.

### F6. Offset của consumer lưu ở đâu? Commit là gì? Auto-commit có rủi ro gì?
- **Đáp án kỳ vọng:** Lưu trong topic nội bộ `__consumer_offsets`; committed offset = vị trí consumer sẽ bắt đầu nếu restart. Auto-commit (mặc định bật, 5 s) chỉ an toàn nếu xử lý xong batch trước lần `poll` kế tiếp; xử lý bất đồng bộ + auto-commit → có thể **mất message**. Khuyến nghị tắt auto-commit và commit sau khi xử lý.
- **Cơ chế:** [OPS], [CFG-C `enable.auto.commit`, `auto.commit.interval.ms`], [SRC-KC] ("at-least-once … requirement").
- **Follow-up:** (1) `commitSync` vs `commitAsync`? (2) `auto.offset.reset`? (chỉ khi chưa có offset/offset hết hạn) (3) Offset hết hạn khi nào? (`offsets.retention.minutes` 7 ngày [CFG-B])
- **Sai:** "offset lưu ở ZooKeeper" (cũ); "commit nghĩa là đã xử lý xong" (chỉ khi bạn commit sau xử lý).
- **Đánh giá:** hiểu delivery semantics ở consumer.

### F7. Replication factor, leader, follower, ISR là gì?
- **Đáp án kỳ vọng:** Mỗi partition có RF bản; một **leader** nhận ghi/đọc, các **follower** kéo dữ liệu từ leader. **ISR** = tập replica đủ mới (còn session với controller *và* bắt kịp trong `replica.lag.time.max.ms`). Message "committed" khi mọi ISR đã nhận; consumer chỉ thấy dữ liệu committed.
- **Cơ chế:** [DESIGN – Replication]; defaults `replica.lag.time.max.ms`=30 s, `broker.session.timeout.ms`=9 s [CFG-B].
- **Follow-up:** (1) Khi leader chết? (controller bầu leader mới từ ISR) (2) ISR co về 1 thì sao? (B3)
- **Sai:** "follower đẩy dữ liệu"; "ISR = replica đã nhận message cụ thể".
- **Đánh giá:** nắm khái niệm cốt lõi của độ bền.

### F8. Vì sao Kafka nhanh?
- **Đáp án kỳ vọng:** I/O tuần tự + log O(1); page cache của OS; batching; nén theo batch; zero-copy `sendfile`; định dạng nhị phân chung. Thừa nhận: TLS mất zero-copy.
- **Cơ chế:** [DESIGN – Persistence/Efficiency]; ví dụ tuần tự ~600 MB/s vs ngẫu nhiên ~100 kB/s [DESIGN – Don't fear the filesystem].
- **Follow-up:** (1) Zero-copy giảm gì? (4 copy + 2 syscall → gần 1 copy) (2) Điều gì làm Kafka chậm? (nhiều partition, TLS, nén CPU, đĩa chậm, GC)
- **Sai:** "vì lưu trong RAM" (ngược lại: dựa page cache + đĩa).
- **Đánh giá:** hiểu nguyên lý thay vì liệt kê từ khoá.

### F9. Retention và log compaction khác nhau thế nào?
- **Đáp án kỳ vọng:** Retention (`delete`): bỏ segment cũ theo thời gian/kích thước. Compaction (`compact`): giữ **ít nhất bản mới nhất mỗi key**, dùng cho changelog/state; xoá bằng tombstone (value `null`).
- **Cơ chế:** [CFG-T `cleanup.policy`, `retention.ms`], [DESIGN – Log Compaction]; retention theo **segment** [CFG-T `segment.bytes`].
- **Follow-up:** (1) Compaction có đảm bảo mỗi key chỉ một record? (không — head chưa compact) (2) Tombstone tồn tại bao lâu? (`delete.retention.ms`, 1 ngày) (3) Active segment có bị compact không? (không) [CFG-T]
- **Sai:** "compaction xoá message cũ ngay lập tức".
- **Đánh giá:** biết use case và giới hạn.

### F10. At-most-once, at-least-once, exactly-once là gì? Kafka mặc định là gì?
- **Đáp án kỳ vọng:** như D1. Mặc định thực dụng: **at-least-once** (producer `acks=all`+idempotence; consumer xử lý rồi commit). Exactly-once trong Kafka dùng transactions; end-to-end cần idempotent consumer.
- **Cơ chế:** [DESIGN – Message Delivery Semantics], [DESIGN – Using Transactions].
- **Follow-up:** (1) Exactly-once có thật không? (câu A5) (2) Idempotent producer chống gì? (câu A3)
- **Sai:** "Kafka exactly-once mặc định"; "idempotence = EOS".
- **Đánh giá:** phân biệt phạm vi, không dùng thuật ngữ bừa bãi.

### F11. Rebalance là gì? Khi nào xảy ra?
- **Đáp án kỳ vọng:** Phân phối lại partition giữa consumer trong group. Xảy ra khi consumer join/leave/chết (quá `session.timeout.ms` hoặc `max.poll.interval.ms`), đổi subscription, đổi số partition. Eager rebalance dừng cả group; cooperative/KIP-848 giảm gián đoạn; static membership tránh rebalance khi restart.
- **Cơ chế:** C4 [SRC-KC], [DESIGN – Static Membership], [RB].
- **Follow-up:** (1) Làm sao giảm rebalance? (2) `max.poll.interval.ms` vs `session.timeout.ms`? (A7)
- **Sai:** "rebalance chỉ xảy ra khi thêm consumer".
- **Đánh giá:** kinh nghiệm vận hành thật.

### F12. ZooKeeper vs KRaft?
- **Đáp án kỳ vọng:** Trước đây metadata & bầu controller dùng ZooKeeper. **KRaft**: metadata là log do quorum controller (Raft) replicate, brokers tiêu thụ metadata; từ **4.0 chỉ còn KRaft**; cluster ZK phải migrate trước khi lên 4.x.
- **Cơ chế:** [KIP-500], [KIP-631], [KRAFT], [UP40].
- **Follow-up:** (1) 3 hay 5 controller? (cần đa số) (2) combined mode có nên dùng production không? (không khuyến nghị)
- **Sai:** "Kafka 4 vẫn cần ZooKeeper".
- **Đánh giá:** cập nhật kiến thức.

### F13. `min.insync.replicas` làm gì? Cấu hình thế nào cho dữ liệu quan trọng?
- **Đáp án kỳ vọng:** Số replica in-sync tối thiểu (kể cả leader) để ghi `acks=all` thành công; không đủ thì producer nhận `NotEnoughReplicas`. Với dữ liệu quan trọng: RF=3, `min.insync.replicas=2`, `acks=all`, `unclean.leader.election.enable=false`.
- **Cơ chế:** [CFG-T `min.insync.replicas`], [DESIGN – Availability and Durability Guarantees].
- **Follow-up:** (1) Nếu `min.insync.replicas=RF` thì sao? (mất một broker là không ghi được) (2) Chỉ có tác dụng với acks nào? (`all`)
- **Sai:** "`min.insync.replicas` đảm bảo dữ liệu ghi đĩa".
- **Đánh giá:** biết đánh đổi durability↔availability.

### F14. Vì sao Kafka dùng pull thay vì push?
- **Đáp án kỳ vọng:** Push khó với consumer đa dạng: broker kiểm soát tốc độ nên consumer chậm dễ bị quá tải. Pull cho phép consumer tự tụt rồi bắt kịp, và **batching tối ưu** (kéo mọi thứ sau vị trí hiện tại). Nhược: busy-wait khi rỗng → giải bằng long-poll (`fetch.min.bytes`/`fetch.max.wait.ms`).
- **Cơ chế:** [DESIGN – Push vs. pull]; defaults [CFG-C].
- **Follow-up:** (1) Backpressure trong Kafka thể hiện ở đâu? (consumer lag) (2) Tối ưu fetch thế nào?
- **Sai:** "pull để chậm hơn nhưng an toàn hơn".
- **Đánh giá:** hiểu lập luận thiết kế.

### F15. Chọn số partition thế nào? Tăng partition sau này có vấn đề gì?
- **Đáp án kỳ vọng:** Dựa mục tiêu throughput `t` và throughput đo được mỗi partition cho produce `p`/consume `c`: ≥ `max(t/p, t/c)`, và theo mức song song consumer mong muốn, chừa dư địa. Tăng sau này đổi `hash(key) mod N` → gãy thứ tự theo key giữa trước/sau; không giảm được partition; cẩn thận với topic nội bộ.
- **Cơ chế:** [CF-PARTITIONS], [DESIGN – The Producer], [OPS].
- **Follow-up:** (1) Chi phí của quá nhiều partition? (file handle, thời gian recovery/election, bộ nhớ client, `vm.max_map_count`) [CF-PARTITIONS], [HW] (2) KRaft thay đổi gì? (hỗ trợ nhiều partition hơn — động cơ KIP-500)
- **Sai:** "càng nhiều partition càng nhanh".
- **Đánh giá:** tư duy capacity có số liệu.


---

## LEVEL 2 — ADVANCED TECHNICAL

### A1. `acks=all` thì message có thể bị mất không? Khi nào?
- **Đáp án kỳ vọng:** **Có thể**, vì `acks=all` = *toàn bộ ISR hiện tại* đã nhận, không phải toàn bộ replica được gán và không phải "đã fsync". Các trường hợp: (1) ISR co về 1 và `min.insync.replicas=1` → leader duy nhất chết là mất; (2) bật `unclean.leader.election.enable`; (3) mất điện/lỗi đồng thời *tất cả* replica trong ISR trước khi OS flush (dữ liệu mới chỉ ở page cache); (4) (legacy) lỗi truncate theo HW khi đổi leader nhanh. Giảm rủi ro: RF=3, `min.insync.replicas=2`, `unclean=false`, rải rack/AZ.
- **Cơ chế:** "acknowledgement by all replicas does not guarantee that the full set of assigned replicas have received the message" — ví dụ RF=2, một replica chết, `acks=all` vẫn thành công [DESIGN – Availability and Durability Guarantees]. Mặc định không ép fsync; độ bền dựa vào replication [HW]. Lỗi truncate HW: [KIP-101 – Scenario 1].
- **Follow-up:** (1) Nếu `min.insync.replicas=2`, RF=3, còn đúng 1 replica sống? (ghi bị từ chối `NotEnoughReplicas`, đọc vẫn được — B3) (2) Có nên bật fsync mỗi message? (đắt, thường không cần vì replication; [HW]) (3) ELR thay đổi gì? (B4)
- **Sai:** "`acks=all` đảm bảo không bao giờ mất"; "`acks=all` là fsync trên mọi replica".
- **Đánh giá:** tư duy phản biện về "đảm bảo"; suy luận từ cơ chế ISR/min ISR/fsync.

### A2. High Watermark và Log End Offset khác nhau thế nào? Vì sao Kafka cần *leader epoch* (KIP-101)?
- **Đáp án kỳ vọng:** LEO là offset kế tiếp được ghi trên một replica; HW là offset tới đó dữ liệu đã committed (consumer chỉ thấy ≤ HW). Follower biết HW chậm một vòng RPC so với leader. Giao thức cũ: follower khởi động lại **truncate về HW** rồi fetch → nếu leader chết ngay lúc đó và follower lên leader, message đã có thể committed bị mất (Scenario 1); sau mất điện hàng loạt, log replica có thể **phân kỳ** (Scenario 2). **Leader epoch** (số tăng đơn điệu cho mỗi giai đoạn leader, gắn lên message) + vector `[epoch→startOffset]`: follower hỏi leader "epoch của tôi kết thúc ở offset nào" rồi truncate tới đó thay vì HW.
- **Cơ chế:** [KIP-101] (định nghĩa, hai kịch bản, giải pháp); `partitionLeaderEpoch` trong batch header, không nằm trong CRC [MSGFMT]; HW lan truyền qua fetch response [KIP-101].
- **Follow-up:** (1) Tự vẽ Scenario 1 với hai broker A, B. (2) KIP-320 làm gì cho consumer? (cho phép phát hiện/xử lý log truncation khi fetch — [KIP-320]; phát hành client ở 2.3.0) (3) Vì sao không đơn giản "chờ follower tiến HW trước"? (tốn thêm một RTT — [KIP-101])
- **Sai:** "follower truncate về HW" như hành vi hiện tại; nhầm HW với LEO.
- **Đánh giá:** chiều sâu distributed systems; khả năng kể lại một bug lịch sử và cách sửa.

### A3. Idempotent producer hoạt động thế nào? Vì sao tối đa 5 in-flight request?
- **Đáp án kỳ vọng:** Broker cấp **PID + epoch**; producer đánh sequence number **theo (PID, partition)** từ 0 tăng dần; broker nhớ sequence cuối, chỉ nhận nếu bằng đúng *cuối+1*; thấp hơn → báo duplicate (bỏ qua được); cao hơn → out-of-sequence. Broker chỉ giữ **tối đa 5 batch gần nhất** của mỗi producer nên `max.in.flight ≤ 5`. Khi retry, accumulator không drain batch mới cho partition đó cho tới khi batch retried xong → giữ thứ tự. Phạm vi: **một session**.
- **Cơ chế:** [KIP-98] (quy tắc sequence), [CFG-P `max.in.flight…`, `enable.idempotence`], [SRC-RA `shouldStopDrainBatchesForPartition`], [SRC-PSE], [SRC-KP]; header batch có `producerId/producerEpoch/baseSequence` [MSGFMT].
- **Follow-up:** (1) Producer restart thì sao? (PID mới → dùng `transactional.id`) (2) Idempotence có bắt buộc `acks=all`, `retries>0`? (có) (3) `OutOfOrderSequenceException` nghĩa là gì? (broker nhận sequence *lớn hơn* mong đợi — dấu hiệu mất dữ liệu; KIP-98 gốc coi là lỗi fatal [KIP-98]; trong `trunk`, với producer idempotent *không transactional* client ghi log lỗi rồi **bump epoch cho partition đó để reset sequence về 0 và tiếp tục** [SRC-TM] — 🧠 hành vi theo phiên bản, kiểm tra phiên bản đang dùng)
- **Sai:** "idempotence dedupe theo nội dung message"; "chống duplicate xuyên restart".
- **Đánh giá:** hiểu cơ chế ở mức giao thức, không chỉ cờ cấu hình.

### A4. Transactions của Kafka hoạt động thế nào (coordinator, marker, LSO, zombie fencing)? KIP-890 đổi gì?
- **Đáp án kỳ vọng:** `initTransactions()` → `InitProducerId` tới transaction coordinator (chọn theo `transactional.id`) nhận PID + epoch (bump epoch → fence zombie, abort txn dở dang). Mỗi partition mới được đăng ký (AddPartitionsToTxn); offset consumer đưa vào txn (`sendOffsetsToTransaction`); `commitTransaction()` → coordinator ghi `PREPARE_COMMIT` vào `__transaction_state` rồi ghi **COMMIT marker** (control batch) vào mọi partition liên quan. Consumer `read_committed` chỉ đọc tới **LSO** và lọc txn ABORT. **KIP-890 (4.0+)**: epoch bump mỗi transaction, một lần add-partitions phía server; bật bằng `transaction.version=2`.
- **Cơ chế:** [KIP-98] (các RPC, PREPARE_COMMIT), [MSGFMT] (control batch COMMIT=1/ABORT=0), [CFG-C] (LSO), [TXN], [UP40], [SRC-TM].
- **Follow-up:** (1) Transaction mở lâu gây gì? (LSO kẹt → consumer `read_committed` bị chặn; hết `transaction.timeout.ms`=60 s bị abort) (2) Một producer mỗi consumer instance — vì sao? (rebalance/fencing — [DESIGN]) (3) Chi phí? (latency commit, marker)
- **Sai:** "transaction của Kafka là 2PC với DB" (EOS thông thường chỉ bao trùm các topic/offset trong Kafka; lưu ý `trunk` có `prepareTransaction()` phục vụ 2PC với hệ thống ngoài — tính năng riêng, ⚠️ chưa đọc KIP tương ứng nên không khẳng định phạm vi); "consumer cũng transactional".
- **Đánh giá:** hiểu EOS thực chất; biết tác động vận hành.

### A5. "Kafka có exactly-once thật không?" — Trả lời sao cho chính xác?
- **Đáp án kỳ vọng:** Có, **trong phạm vi read-process-write giữa các topic Kafka** (Streams hoặc producer+consumer): idempotent producer + transactions + vị trí consumer lưu như một phần của transaction + `read_committed`. **Không** tự động cho side-effect ngoài Kafka (DB, HTTP, email). Muốn "hiệu dụng một lần" end-to-end: at-least-once + idempotent consumer/outbox-inbox.
- **Cơ chế:** [DESIGN – Message Delivery Semantics/Using Transactions] ("simplest way … is Kafka Streams"; "it is only the producer which is transactional"); [STREAMS-CORE] (EOS); Connect EOS phụ thuộc connector [CONNECT-UG]; D3.
- **Follow-up:** (1) Làm sao gửi Kafka→Postgres đúng một lần? (inbox/upsert + commit offset sau; hoặc lưu offset trong DB) (2) Outbox giải quyết gì? (dual-write phía producer)
- **Sai:** "bật `enable.idempotence` là xong"; "EOS bao phủ cả database".
- **Đánh giá:** độ chính xác phát biểu; tránh buzzword.

### A6. So sánh rebalance Eager, Cooperative và KIP-848.
- **Đáp án kỳ vọng:** *Eager*: thu hồi hết, JoinGroup/SyncGroup, có global sync barrier → dừng cả group. *Cooperative sticky* (KIP-429): chỉ chuyển partition cần thiết, các consumer khác tiếp tục. *KIP-848* (`group.protocol=consumer`): coordinator tính assignment phía **server**, assignment piggyback trên `ConsumerGroupHeartbeat`, hoàn toàn incremental, không barrier; heartbeat/session do broker quy định; 4.4: chưa hỗ trợ client-side assignor, rack-aware chưa đầy đủ. Lộ trình: 5.0 mặc định, 6.0 chỉ còn protocol mới ở KafkaConsumer.
- **Cơ chế:** [RB], [KIP-848], [KIP-429], [CFG-C], [CFG-B `group.consumer.*`].
- **Follow-up:** (1) Migrate online thế nào? (rolling với `group.protocol=consumer`, cần assignor classic không nhúng metadata tuỳ biến) (2) Downgrade? (sau khi dùng, cluster chỉ hạ được tới ≥ 3.4.1 [UP40]) (3) Client Go có hỗ trợ không? (franz-go và librdkafka có đề cập KIP-848; kiểm tra phiên bản — [FRANZ], [RDKAFKA])
- **Sai:** "cooperative = KIP-848"; "KIP-848 mặc định bật ở client 4.x".
- **Đánh giá:** cập nhật kiến thức + hiểu bản chất barrier.

### A7. `session.timeout.ms`, `heartbeat.interval.ms` và `max.poll.interval.ms` khác nhau thế nào?
- **Đáp án kỳ vọng:** `session.timeout.ms` (45 s): không có heartbeat trong khoảng này → coi chết. `heartbeat.interval.ms` (3 s, ≤ 1/3 session). `max.poll.interval.ms` (5 phút): thời gian tối đa giữa hai lần `poll()`; vượt → client chủ động rời group (chống "livelock": vẫn heartbeat nhưng không xử lý). Heartbeat được gửi nền, còn `max.poll.interval` đo *tiến độ xử lý*. Với KIP-848, session/heartbeat do broker quy định (`group.consumer.*`) và các config client tương ứng không dùng nữa.
- **Cơ chế:** [SRC-KC – Detecting Consumer Failures], [CFG-C], [SRC-AC], [RB].
- **Follow-up:** (1) Static member vượt `max.poll.interval`? (partition chỉ chuyển sau khi hết session timeout [CFG-C]) (2) Chọn giá trị thế nào? (🧠 dựa p99 thời gian xử lý batch + `max.poll.records`)
- **Sai:** nhầm hai timeout; "tăng `session.timeout.ms` để xử lý lâu hơn" (đúng ra là `max.poll.interval.ms`).
- **Đánh giá:** chẩn đoán rebalance storm.

### A8. Log compaction hoạt động ra sao? Điều gì được đảm bảo?
- **Đáp án kỳ vọng:** Log cleaner (pool thread nền) chọn log "dirty" nhất (tỉ lệ head/tail), dựng bảng key→offset cuối của phần head (24 byte/entry), recopy segment bỏ key có bản mới hơn; swap segment mới. Đảm bảo: consumer bắt kịp head thấy mọi message; **thứ tự không đổi**; **offset không đổi**; consumer đọc từ đầu thấy *ít nhất* trạng thái cuối mỗi key; tombstone tồn tại `delete.retention.ms`. Active segment không bao giờ bị compact.
- **Cơ chế:** [DESIGN – Log Compaction Details/What guarantees…], [CFG-T], [SRC-LC] (clean/dirty/cleanable/uncleanable); batch rỗng giữ sequence producer [MSGFMT].
- **Follow-up:** (1) `min.cleanable.dirty.ratio` (0.5)? (2) Compaction + consumer chậm hơn `delete.retention.ms`? (bỏ lỡ tombstone) (3) GDPR xoá dữ liệu? (tombstone + chờ cleaner; 🧠 crypto-shredding)
- **Sai:** "compaction đảm bảo duy nhất mỗi key", "chạy tức thời".
- **Đánh giá:** hiểu use case changelog và giới hạn.

### A9. KRaft hoạt động thế nào? Khác ZooKeeper chỗ nào?
- **Đáp án kỳ vọng:** Một nhóm controller (3/5) chạy **Raft** trên `__cluster_metadata` (một partition); leader quorum = active controller, còn lại hot standby, giữ metadata trong RAM; broker *tiêu thụ* metadata event thay vì bị controller đẩy; snapshot định kỳ. Từ 4.1 có dynamic quorum (`kraft.version=1`). Thiết kế Raft "Kafkaesque": bầu cử gần như Raft thuần, nhưng replication kéo bằng fetch và dùng log reconciliation của Kafka để truncate.
- **Cơ chế:** [KIP-500], [KIP-631], [KIP-595], [KRAFT], [SRC-KRAFT] (javadoc `KafkaRaftClient`: voters/observers, VoteRequest…).
- **Follow-up:** (1) Vì sao phải `kafka-storage format`? (tránh bầu leader với log rỗng → mất committed data — [KRAFT]) (2) Combined vs isolated? (3) Bao nhiêu controller? (đa số; 2/4 không có lợi — 🧠)
- **Sai:** "KRaft là Raft thuần cho cả dữ liệu" (chỉ metadata); "controller đẩy metadata".
- **Đánh giá:** hiểu kiến trúc mới.

### A10. ISR, ELR (KIP-966) và unclean leader election khác nhau thế nào?
- **Đáp án kỳ vọng:** ISR: replica đủ mới; chỉ ISR được bầu leader (mặc định). Unclean election: cho phép replica *ngoài* ISR làm leader khi ISR chết hết — đổi consistency lấy availability. **ELR**: với quy tắc strict min ISR (HW không tiến nếu |ISR| < min ISR), một số replica ngoài ISR vẫn *an toàn* để làm leader; controller lưu chúng (ELR) và bầu theo thứ tự: ISR → ELR (unfenced) → last known leader. Mặc định bật ở cluster mới từ 4.1.
- **Cơ chế:** [ELR], [DESIGN – Unclean leader election], [CFG-T].
- **Follow-up:** (1) Ràng buộc cấu hình khi bật ELR? (min ISR ở mức cluster; đổi → xoá ELR state) (2) Có thay thế unclean election? (không hoàn toàn — 🧠)
- **Sai:** "ELR = ISR mới"; "ELR cho phép mất dữ liệu".
- **Đánh giá:** cập nhật 4.x, hiểu quan hệ min ISR ↔ election.

### A11. Page cache, zero-copy và fsync: Kafka đảm bảo độ bền kiểu gì mà không fsync mỗi lần ghi?
- **Đáp án kỳ vọng:** Mọi ghi vào filesystem ngay (page cache); mặc định không ép fsync (dựa flush nền của OS). Độ bền dựa vào **replication** + cơ chế recovery: crash → kiểm tra CRC các segment chưa biết đã fsync và dựng lại index; replica quay lại ISR phải đồng bộ đầy đủ. fsync mỗi ghi giảm hiệu năng 2–3 bậc độ lớn. Zero-copy `sendfile` đưa dữ liệu từ page cache thẳng ra NIC (giảm 4 copy → ~1); không dùng khi bật TLS.
- **Cơ chế:** [DESIGN – Persistence/Efficiency/Replicated Logs], [HW – Application vs. OS Flush Management].
- **Follow-up:** (1) Khi nào cân nhắc `flush.messages`? (hiếm; 🧠) (2) Consumer chậm/đọc dữ liệu cũ ảnh hưởng page cache? (🧠 đẩy dữ liệu nóng ra) (3) Vì sao tránh cache trong heap? (nhân đôi với page cache, GC — [DESIGN])
- **Sai:** "Kafka fsync mỗi batch"; "page cache là bộ đệm trong JVM".
- **Đánh giá:** hiểu OS-level & trade-off.

### A12. Đường đi trong producer client: Accumulator, Sender, batching và các timeout liên quan?
- **Đáp án kỳ vọng:** App thread: serialize → partition → `RecordAccumulator.append` (deque `ProducerBatch` theo partition, bộ nhớ từ `BufferPool` = `buffer.memory`). Sender thread: `ready` → `drain` theo node (≤ `max.request.size`) → gửi; mute partition nếu `max.in.flight=1`; batch hết hạn theo `delivery.timeout.ms`. Đầy buffer → `send()` block tối đa `max.block.ms` rồi lỗi. `delivery.timeout.ms ≥ linger.ms + request.timeout.ms`.
- **Cơ chế:** [SRC-SENDER], [SRC-RA], [SRC-KP], [CFG-P].
- **Follow-up:** (1) `linger.ms` default đổi thế nào ở 4.0? (0→5) (2) Partitioner mặc định sau khi gỡ DefaultPartitioner? (BuiltInPartitioner: hash key / sticky theo bytes, adaptive) [SRC-BIP], [UP40]
- **Sai:** "producer gửi từng message ngay"; "retries là số lần cố định" (bị trần bởi `delivery.timeout.ms`).
- **Đánh giá:** biết client internals, debug được "send() bị treo".

### A13. Segment, index và retention hoạt động ra sao? Retention có chính xác từng message không?
- **Đáp án kỳ vọng:** Mỗi partition = thư mục segment, đặt tên theo offset đầu; append vào active segment, roll khi đạt `segment.bytes` (1 GiB) hoặc `segment.ms` (7 ngày). Đọc theo offset: tìm segment (binary search trên dải offset in-memory), dùng **offset index thưa** (~4096 byte/entry) nhảy gần vị trí rồi quét; time index cho tra theo thời gian. **Retention theo segment**: segment bị xoá khi đủ điều kiện (kiểm tra mỗi 5 phút) → dữ liệu có thể tồn tại lâu hơn `retention.ms`; active segment không bị xoá.
- **Cơ chế:** [IMPL-LOG], [CFG-T `segment.bytes/segment.ms/index.interval.bytes`], [CFG-B `log.retention.check.interval.ms`], [SRC-LOG] (`LogSegment`: log + index + txnIndex).
- **Follow-up:** (1) Vì sao `segment.bytes` quá nhỏ gây hại? (nhiều file/handle; 4.0 nâng tối thiểu lên 1 MiB — [UP40]) (2) Làm sao tìm offset theo timestamp? (dùng time index; client gọi `KafkaConsumer.offsetsForTimes` [SRC-KC])
- **Sai:** "retention xoá từng message khi hết hạn".
- **Đánh giá:** hiểu storage engine ở mức triển khai.

### A14. Quota được thực thi như thế nào? Client vượt quota thấy gì?
- **Đáp án kỳ vọng:** Hai loại: network bandwidth (byte rate) và request rate (% thread). Áp theo (user, client-id)/user/client-id, quota cụ thể nhất thắng, chia sẻ trong nhóm, **tính theo từng broker**. Vượt quota: broker tính delay, **trả response kèm delay ngay** (fetch thì không có dữ liệu), mute channel tới hết delay; client tuân thủ cũng ngừng gửi. Override lưu trong metadata log, có hiệu lực không cần restart.
- **Cơ chế:** [DESIGN – Quotas] (toàn bộ).
- **Follow-up:** (1) Vì sao theo broker mà không theo cluster? (tránh chia sẻ trạng thái giữa broker) (2) Thấy gì ở client? (latency tăng, không phải lỗi — 🧠)
- **Sai:** "quota từ chối request với lỗi".
- **Đánh giá:** hiểu multi-tenancy.

### A15. Share groups khác consumer groups thế nào? Delivery count, lock và DLQ hoạt động ra sao?
- **Đáp án kỳ vọng:** Nhiều consumer cùng ăn record của một partition; số consumer có thể > số partition; ack từng record (accept/release/reject/renew); record được giao với **acquisition lock** (30 s); delivery count (giới hạn 5) tránh poison message; 4.4: DLQ cho record bị reject/hết lượt. Đổi lại: không còn thứ tự theo partition.
- **Cơ chế:** [DESIGN – The Share Consumer], [CFG-G], [CFG-B], [KIP-932], [KIP-1191], [BLOG44], [SRC-SC].
- **Follow-up:** (1) Khi nào dùng? (task queue) (2) Lock hết hạn trước khi ack → ? (giao lại → duplicate; cần Renew/tăng lock) (3) Implicit vs explicit ack? (`share.acknowledgement.mode`)
- **Sai:** "share group thay thế hoàn toàn consumer group".
- **Đánh giá:** biết tính năng mới + trade-off ordering.

### A16. Tiered storage hoạt động thế nào và hạn chế là gì?
- **Đáp án kỳ vọng:** Hai tầng local/remote; **chỉ segment đã đóng** được copy sang remote qua `RemoteStorageManager` (plugin — Kafka không có sẵn implementation) + `RemoteLogMetadataManager` (mặc định dùng internal topic); `local.retention.*` quyết định thời gian giữ local; local không bị xoá trước khi copy xong; bật ở cả broker (`remote.log.storage.system.enable`) và topic (`remote.storage.enable`). GA từ 3.9.
- **Cơ chế:** [TIER], [KIP-405], [CFG-T], [UP44] (KIP-1241), [KIP-1176] (tier active segment: đã **Withdrawn**).
- **Follow-up:** (1) Đọc dữ liệu cũ khác gì? (từ remote, latency cao hơn — 🧠) (2) Chi phí/ rủi ro? (phụ thuộc plugin & object storage)
- **Sai:** "tier cả dữ liệu mới ghi ngay"; "Kafka có sẵn S3 plugin".
- **Đánh giá:** biết tính năng chi phí lớn của Kafka hiện đại.


---

## LEVEL 3 — REAL-WORLD SYSTEM DESIGN & TROUBLESHOOTING

> **Cách trả lời câu hỏi level 3 (khung 6 bước 🧠):** (1) làm rõ yêu cầu & ràng buộc (throughput, thứ tự, mất mát chấp nhận được, latency, SLA) → (2) chọn key & số partition → (3) chọn độ bền (RF / `min.insync.replicas` / `acks`) → (4) chọn ngữ nghĩa giao nhận & cách chống duplicate → (5) retry/DLQ/schema/monitoring → (6) nói rõ *failure mode* và con số ước lượng. Người phỏng vấn level này chấm **cách suy luận và trade-off**, không chấm thuộc lòng config. Các con số trong phần này là **giả định minh hoạ** trừ khi có nguồn.

### S1. Thiết kế pipeline sự kiện đơn hàng / thanh toán (order → payment → inventory → notification)
- **Đáp án kỳ vọng:**
  1. *Làm rõ:* mất message có chấp nhận không (thanh toán: **không**); thứ tự cần theo thực thể nào (theo `orderId`); độ trễ; số đơn/giây; ai là consumer.
  2. *Topic & key:* `orders.events` (key = `orderId`) để mọi sự kiện của một đơn nằm cùng partition → thứ tự theo đơn được giữ [DESIGN]. Không dùng "một topic mỗi đơn" (topic explosion — G1). Số partition chọn theo mức song song tối đa của consumer + dư địa tăng trưởng, vì đổi số partition làm remap key (§A2, E7).
  3. *Độ bền:* RF=3, `min.insync.replicas=2`, `acks=all`, `enable.idempotence=true`, `unclean.leader.election.enable=false`, rải broker qua ≥3 AZ (`broker.rack`) [OPS, CFG-T, DESIGN]. Chấp nhận: mất 1 AZ vẫn ghi được; mất 2 AZ → ghi bị từ chối (chọn *nhất quán hơn sẵn sàng*).
  4. *Ghi sự kiện không bị dual-write:* service ghi DB + bảng **outbox** trong *một* transaction DB, Debezium/Connect đọc outbox đẩy vào Kafka (D3) [DBZ-OUTBOX, MS-OUTBOX]. Không "ghi DB rồi `send()`" (một trong hai có thể thất bại).
  5. *Consumer:* at-least-once + **idempotent consumer** (bảng `processed_events` hoặc khoá tự nhiên + upsert/`UNIQUE`), commit offset *sau* khi xử lý; mỗi bước (payment, inventory) là một consumer group riêng (D1, D3).
  6. *Luồng nhiều bước:* saga theo choreography (mỗi service phản ứng với sự kiện) hoặc orchestration; sự kiện bù trừ (`PaymentFailed` → `ReleaseInventory`) (G1).
  7. *Schema:* Avro/Protobuf + Schema Registry, compatibility `BACKWARD` hoặc `FULL`; thêm field có default (E1) [CF-SR-EVOL].
  8. *Lỗi:* retry có giới hạn + DLQ (P4); alert theo **consumer lag** và **UnderReplicatedPartitions/ISR shrink** (E8).
  9. *Ước lượng:* ví dụ 2 000 đơn/s × 1 KB × 5 sự kiện/đơn ≈ 10 MB/s ingress; RF=3 → ≈ 20 MB/s replication nội bộ; retention 7 ngày ≈ `10 MB/s × 86400 × 7 × 3 ≈ 18 TB` (🧠 phép tính — dùng công thức E7).
- **Cơ chế bên dưới:** thứ tự theo key = thứ tự trong *một partition*; `acks=all` + `min.insync.replicas` quyết định cái gì được coi là "committed" (B3); outbox đổi bài toán *dual-write* thành *một transaction cục bộ + sao chép log* (D3); EOS của Kafka **không** bao phủ DB (câu A5).
- **Follow-up:** (1) Hai sự kiện của cùng một đơn nằm ở hai partition khác nhau thì sao? (mất thứ tự — thiết kế sai key). (2) Hot key (một merchant cực lớn)? (P2: key phức hợp, hoặc chấp nhận thứ tự yếu hơn trong phạm vi phụ). (3) Muốn "exactly-once" cho trừ kho? (idempotent consumer + unique constraint; transaction Kafka chỉ giúp Kafka→Kafka). (4) Cần replay để dựng lại read model? (đặt retention đủ dài hoặc tiered storage / compacted topic — §A4/§A5). (5) Debezium làm gì khi restart? (at-least-once → consumer phải idempotent) [DBZ-OUTBOX].
- **Sai thường gặp:** `acks=1` cho thanh toán; key ngẫu nhiên/null "cho cân tải" rồi đòi thứ tự theo đơn; "dùng transaction Kafka là DB và Kafka nhất quán"; commit offset trước khi xử lý.
- **Đánh giá:** chọn key/partition có lý do; hiểu dual-write; chọn semantics giao nhận có chủ đích; nêu được failure mode & ước lượng.

### S2. Thiết kế hệ thống thông báo (email/SMS/push) với retry và DLQ
- **Đáp án kỳ vọng:**
  1. *Yêu cầu:* thông báo có thể trễ nhưng không được thất lạc; nhà cung cấp ngoài (SMS gateway) lỗi tạm thời thường xuyên; trùng lặp gây khó chịu (tin nhắn lặp) nhưng không thảm hoạ.
  2. *Pipeline:* `notifications.requests` → worker gọi provider. **Ngữ nghĩa**: at-least-once; chống trùng bằng **idempotency key** (`notificationId`) gửi kèm cho provider hoặc bảng dedupe trong DB (D3).
  3. *Retry không chặn:* nếu thứ tự không quan trọng → **retry topic theo tầng trì hoãn** (`.retry-1m`, `.retry-10m`) rồi `.dlq`; consumer chuyển message lỗi sang retry-topic **rồi mới commit** offset gốc → partition chính không bị chặn (P4). Nếu cần giữ thứ tự theo user → retry *tại chỗ* (blocking) có giới hạn + backoff, hoặc `pause()` partition (C3), chấp nhận lag.
  4. *Phân loại lỗi:* lỗi **tạm thời** (timeout, 5xx) → retry; lỗi **vĩnh viễn** (payload sai, 4xx, lỗi deserialize — *poison pill*) → thẳng DLQ kèm header (lý do, stack, topic/partition/offset gốc). Không retry vô hạn.
  5. *DLQ:* có **owner, dashboard, alert theo độ sâu**, công cụ *redrive* (đẩy lại sau khi sửa) — DLQ không ai nhìn là "mất dữ liệu có hệ thống".
  6. *Kafka 4.4:* nếu mô hình là task-queue (không cần thứ tự) thì **share group** có `delivery.count.limit` (mặc định 5) và **DLQ gốc** (KIP-1191, 4.4) thay cho retry-topic tự dựng [KIP-1191, CFG-G, BLOG44]; đổi lại mất bảo đảm thứ tự theo partition (C5/A15).
  7. *Backpressure/giới hạn tốc độ* theo provider (rate limit) — `pause/resume`, kích thước `max.poll.records` nhỏ; `max.poll.interval.ms` phải ≥ thời gian xử lý tối đa của một batch kể cả retry in-process (A7).
- **Cơ chế bên dưới:** offset chỉ là một số nguyên mỗi partition nên *không thể* "ack/nack từng message" ở consumer group thường — đó là lý do retry-topic phải dựng bằng producer; share group đổi mô hình sang ack từng record với acquisition lock [DESIGN – The Share Consumer, KIP-932].
- **Follow-up:** (1) Poison pill làm kẹt partition — phát hiện thế nào? (lag một partition tăng, các partition khác bình thường, log lỗi lặp cùng offset). (2) Chuyển sang DLQ rồi producer DLQ thất bại? (không commit; retry; alert). (3) Retry-topic có giữ thứ tự không? (không). (4) Trùng khi producer DLQ thành công nhưng commit offset gốc thất bại? (at-least-once → có thể trùng; idempotent consumer).
- **Sai thường gặp:** `catch` rồi bỏ qua và commit (mất tin); retry vô hạn chặn partition; DLQ không có metadata để điều tra; `Thread.sleep` trong poll loop vượt `max.poll.interval.ms` → rebalance.
- **Đánh giá:** phân biệt lỗi tạm thời/vĩnh viễn; biết cái giá của retry-topic (mất thứ tự); thực tế vận hành DLQ.

### S3. Đồng bộ dữ liệu DB → search/cache (CDC + outbox)
- **Đáp án kỳ vọng:**
  1. *Hai cách:* (a) **CDC trực tiếp bảng nghiệp vụ** (Debezium đọc WAL/binlog) — nhanh triển khai nhưng lộ schema nội bộ ra ngoài; (b) **Outbox** — service ghi sự kiện *có chủ ý* vào bảng outbox cùng transaction, CDC chỉ đọc bảng này [DBZ-OUTBOX, MS-OUTBOX].
  2. *Key = khoá thực thể* (vd `product_id`) để các thay đổi của cùng thực thể đến đúng thứ tự; consumer của search chỉ cần **upsert theo id** → idempotent tự nhiên.
  3. *Topic compacted* cho "trạng thái mới nhất" (changelog) giúp consumer mới bootstrap nhanh: tombstone (`value=null`) biểu diễn xoá [DESIGN – Log Compaction]. Với event history đầy đủ → topic `delete` retention dài.
  4. *Backfill/initial snapshot:* Debezium snapshot rồi stream (⚠️ chi tiết từng connector: xem tài liệu Debezium); cần phối hợp với consumer đang chạy.
  5. *Thứ tự & trễ:* mỗi partition tuần tự nên một key hot làm chậm; search index có thể lệch thời gian ngắn (**eventual consistency**) — nói rõ SLA (vd "< 5 s").
  6. *Rủi ro:* schema DB đổi → event vỡ; xử lý bằng schema registry + versioned event, không đẩy raw row (E1).
  7. *Xoá dữ liệu (GDPR):* tombstone + compaction + `delete.retention.ms`; cleaner không tức thời nên dữ liệu cũ còn tồn tại một khoảng thời gian (A8) — 🧠 crypto-shredding là hướng khác.
- **Cơ chế bên dưới:** Connect source connector lưu *source offset* (vị trí log DB) trong topic offset của Connect → khi restart có thể phát lại một phần ⇒ at-least-once [CONNECT, CONNECT-UG]; compaction giữ ít nhất giá trị cuối cho mỗi key, không đảm bảo dedupe tức thời [DESIGN].
- **Follow-up:** (1) Cùng một transaction DB ghi hai bảng — thứ tự giữa hai topic? (không bảo đảm xuyên topic; dùng outbox một topic/key chung). (2) Consumer search chậm → lag; cách xử lý? (P7). (3) Dual-write có thể dùng được không? (không — D3). (4) Debezium chết lâu, WAL phình? (⚠️ phụ thuộc replication slot của DB — kiểm tra tài liệu Debezium/DB; 🧠 là rủi ro vận hành thật).
- **Sai thường gặp:** "ghi DB rồi publish Kafka trong cùng hàm là đủ"; coi compaction là dedupe tức thời; dùng offset Kafka làm khoá logic nghiệp vụ.
- **Đánh giá:** hiểu dual-write; chọn outbox vs CDC thô có lý do; hiểu giới hạn compaction/eventual consistency.

### S4. Troubleshooting: consumer lag tăng đột biến
- **Đáp án kỳ vọng (quy trình, không đoán):**
  1. *Đo trước:* lag **theo partition** (`kafka-consumer-groups.sh --describe`) — tất cả partition tăng, hay chỉ một? Tốc độ **produce** có tăng bất thường không? Lag tăng vì *vào nhiều hơn* hay *ra ít đi*? (P8, E8)
  2. *Chỉ một partition lag* → hot key/skew, hoặc **poison pill** kẹt, hoặc consumer sở hữu partition đó chậm/GC.
  3. *Mọi partition lag, consumer vẫn chạy* → xử lý chậm (phụ thuộc downstream: DB/HTTP), batch quá nhỏ/lớn, `max.poll.records` không hợp; CPU/IO consumer; mạng.
  4. *Lag kèm rebalance liên tục* → `max.poll.interval.ms` bị vượt, deploy, consumer crash-loop (P3); xem log `Revoke/Assign`, `CommitFailedException`.
  5. *Consumer idle nhưng lag không giảm* → consumer không có partition (số consumer > số partition), hoặc bị `pause()` quên `resume()`, hoặc đang `read_committed` bị **LSO kẹt** vì transaction mở lâu (câu A4) [DESIGN, CFG-C].
  6. *Vấn đề broker:* `UnderReplicatedPartitions`, request latency, disk I/O, throttle quota (E6) — consumer bị quota delay cũng làm lag tăng; metric `throttle-time` theo client có trong [MON].
  7. *Hành động:* sửa nguyên nhân gốc trước; thêm consumer **chỉ có tác dụng đến giới hạn số partition**; tăng partition là thay đổi có hậu quả (remap key, §A2) — không phải nút bấm khẩn cấp.
- **Cơ chế bên dưới:** lag = `log-end-offset − committed offset` của group trên từng partition; lag không phản ánh "thời gian chậm" nếu rate đổi nên cần cả *lag theo thời gian* (🧠). Một partition chỉ được **một consumer** trong group xử lý ⇒ song song tối đa = số partition [DESIGN].
- **Follow-up:** (1) Lag = 0 nhưng người dùng vẫn thấy trễ? (consumer đã commit trước khi xử lý xong; hoặc trễ phía producer/outbox). (2) Cách xử lý poison pill khẩn cấp? (bỏ qua bằng `seek` + ghi DLQ — có chủ đích, có ghi nhận). (3) Autoscale consumer theo lag? (hợp lý nhưng phải tính rebalance và trần = số partition; KIP-848/static membership giảm chi phí — C4).
- **Sai thường gặp:** "thêm consumer là hết lag"; "restart cả group" (gây rebalance, mất thời gian); tin vào một con số lag tổng.
- **Đánh giá:** phương pháp chẩn đoán có hệ thống từ triệu chứng → nguyên nhân; hiểu giới hạn song song.

### S5. Troubleshooting: "rebalance storm" sau mỗi lần deploy
- **Đáp án kỳ vọng:**
  1. *Giải thích hiện tượng:* rolling restart N pod ⇒ N lần member rời/vào ⇒ với giao thức **eager**, mỗi lần là một **stop-the-world** toàn group; consumer cũng có thể bị đá do `max.poll.interval.ms` (xử lý một batch quá lâu — A7) hoặc `session.timeout.ms` (pod bị giết/SIGKILL không rời group sạch) (A6, A7).
  2. *Biện pháp theo thứ tự ưu tiên:*
     - **Shutdown êm:** bắt SIGTERM → `consumer.wakeup()`/`close()` để member rời group chủ động (rebalance nhanh hơn chờ hết session timeout) (E9).
     - **Cooperative sticky** (`partition.assignment.strategy=CooperativeStickyAssignor`) để chỉ chuyển phần cần thiết [KIP-429, CFG-C].
     - **Static membership** (`group.instance.id` cố định theo pod, ví dụ StatefulSet) + `session.timeout.ms` đủ dài để pod restart kịp quay lại mà **không** kích hoạt rebalance [CFG-C, DESIGN, KIP-345].
     - **KIP-848** (`group.protocol=consumer`): không có global barrier; chú ý hạn chế hiện tại (client-side assignor chưa hỗ trợ; rack-aware chưa đầy đủ) [RB].
     - Giảm `max.poll.records`/tăng `max.poll.interval.ms` nếu một batch xử lý lâu.
     - Deploy chậm lại (`maxUnavailable` nhỏ, `minReadySeconds`) để mỗi đợt rebalance hoàn tất trước đợt sau (🧠).
  3. *Trade-off static membership:* khi một static member chết thật, partition của nó **không** được giao lại cho tới khi hết `session.timeout.ms` ⇒ tăng session timeout làm chậm phát hiện sự cố [CFG-C].
  4. *Kiểm chứng:* đếm số rebalance/giờ, thời gian rebalance (metric consumer-coordinator `rebalance-latency-avg/max/total` [MON]), lag trong lúc deploy.
- **Cơ chế bên dưới:** eager = mọi member `JoinGroup` rồi chờ barrier + `SyncGroup`; cooperative = hai vòng: revoke phần cần chuyển, rồi rebalance lần hai để giao lại [CF-COOP, KIP-429]; KIP-848 chuyển tính assignment lên coordinator, assignment piggyback trên heartbeat [RB, KIP-848].
- **Follow-up:** (1) Khi nào static membership là ý tồi? (autoscale nhanh, instance id không ổn định). (2) Vì sao `session.timeout.ms` tăng không giải quyết xử lý lâu? (A7). (3) Kubernetes `terminationGracePeriodSeconds` nhỏ hơn thời gian shutdown consumer? (bị SIGKILL → coi như chết đột ngột).
- **Sai thường gặp:** chỉ tăng `session.timeout.ms`; chạy `kubectl rollout restart` rồi trách Kafka; bỏ qua graceful shutdown.
- **Đánh giá:** biết kết hợp nhiều đòn bẩy (shutdown, assignor, static, KIP-848) thay vì một "config thần kỳ".

### S6. Sự cố: khách hàng bị trừ tiền hai lần
- **Đáp án kỳ vọng (điều tra + khắc phục + phòng ngừa):**
  1. *Giả thuyết theo đường đi của message:* (a) producer retry không idempotent (hoặc producer restart → PID mới) → duplicate trong topic; (b) **consumer at-least-once** xử lý xong nhưng chưa commit offset thì crash/rebalance → xử lý lại; (c) outbox/CDC phát lại sau restart; (d) UI/API client gửi hai request; (e) lock xử lý hết hạn (nếu dùng share group) → giao lại; (f) hai consumer group cùng xử lý (cấu hình sai).
  2. *Chứng cứ:* so sánh `topic/partition/offset` của hai lần xử lý; nếu **cùng offset** → lỗi phía consumer (b/e); nếu **hai offset khác nhau, cùng business id** → duplicate ở producer/nguồn (a/c/d). Xem log rebalance/`CommitFailedException` quanh thời điểm đó (P5, P3).
  3. *Khắc phục phía consumer (bắt buộc, vì at-least-once là mặc định hợp lý):* **idempotency key** (`paymentId`/`eventId`) với ràng buộc `UNIQUE` trong cùng DB transaction với side-effect; hoặc lưu offset trong cùng DB transaction (D3). Gọi cổng thanh toán bên ngoài phải truyền **idempotency key** của họ.
  4. *Khắc phục phía producer:* `enable.idempotence=true` (mặc định từ 3.0 — [KIP-679]); outbox cho dual-write; transactional producer nếu là Kafka→Kafka (D2).
  5. *Đối soát (reconciliation)* định kỳ giữa ledger và Kafka/payment provider; quy trình hoàn tiền.
  6. *Không "sửa" bằng cách đổi sang at-most-once* (sẽ đổi lỗi trùng thành lỗi mất).
- **Cơ chế bên dưới:** idempotent producer chỉ dedupe **trong một session producer** và theo từng partition (câu A3); EOS của Kafka không bao phủ side-effect ngoài Kafka (câu A5, D1); commit offset và side-effect không nằm trong cùng transaction nên luôn có cửa sổ trùng (D1) [DESIGN].
- **Follow-up:** (1) Idempotent consumer lưu khoá ở đâu, TTL bao lâu? (🧠 ít nhất > thời gian replay tối đa/retention). (2) Nếu API thanh toán không hỗ trợ idempotency key? (tự dựng bước "kiểm tra-rồi-gọi" với trạng thái trong DB; chấp nhận khoảng không chắc chắn và đối soát). (3) Vì sao không dùng transaction Kafka? (không bao gồm DB/HTTP).
- **Sai thường gặp:** "bật idempotence/EOS là hết trùng"; dedupe bằng cache in-memory (mất khi restart/rebalance); cho rằng trùng là lỗi của Kafka.
- **Đánh giá:** tư duy "effectively-once = at-least-once + idempotency"; phương pháp truy vết theo offset.

### S7. Broker/AZ gặp sự cố: thiết kế & phản ứng
- **Đáp án kỳ vọng:**
  1. *Thiết kế trước:* RF=3 trải qua 3 AZ (`broker.rack`), `min.insync.replicas=2`, `acks=all`, `unclean=false`; controller quorum KRaft 3 node (hoặc 5) đặt khác AZ [OPS, KRAFT]. Với mất **1 AZ**: ISR còn ≥2 → ghi tiếp; leader mới bầu từ ISR; client tự cập nhật metadata và retry (trong `delivery.timeout.ms`).
  2. *Chuyện gì xảy ra khi broker chết (B6):* controller phát hiện (broker heartbeat/`broker.session.timeout.ms`, mặc định 9 s [CFG-B]) → bầu leader mới trong ISR (hoặc ELR ở 4.1+) → follower còn lại truncate theo **leader epoch** [KIP-101, ELR]; client nhận `NotLeaderOrFollower`, làm mới metadata.
  3. *Mất 2/3 replica của partition:* ISR=1 < `min.insync.replicas` → **producer `acks=all` nhận `NotEnoughReplicas`**; đọc vẫn được; đây là **lựa chọn nhất quán thay vì sẵn sàng** — không "tự sửa" bằng unclean election trừ khi chấp nhận mất dữ liệu (B4).
  4. *Phản ứng vận hành:* xác định phạm vi (`UnderReplicatedPartitions`, `OfflinePartitionsCount`, `UnderMinIsrPartitionCount` — cả ba tên có trong trang Monitoring [MON]); không restart hàng loạt; đưa broker lại, chờ ISR đầy rồi **preferred leader election** để cân bằng; theo dõi tải replicate catch-up (có thể bão hoà mạng/đĩa — dùng throttle replication).
  5. *Phía ứng dụng:* producer có `delivery.timeout.ms` đủ để sống qua failover (120 s mặc định), consumer `read` tiếp sau khi leader mới; idempotent consumer vì có thể xử lý lại [CFG-P].
  6. *Mất dữ liệu không tránh được khi nào:* mất đồng thời mọi replica trong ISR trước khi flush (mất điện cả AZ nếu RF ở cùng AZ), hoặc bật unclean (B3).
- **Cơ chế bên dưới:** HW chỉ tiến khi mọi replica trong ISR đã fetch; leader mới luôn là một replica trong ISR nên có đủ mọi message committed; `min.insync.replicas` chặn việc ISR co về 1 mà vẫn ack [DESIGN, B1–B4].
- **Follow-up:** (1) Vì sao RF=3 mà `min.insync.replicas=3` là ý tồi? (mất 1 broker là dừng ghi). (2) Cluster 2 AZ thì sao? (không thể vừa chịu mất 1 AZ vừa giữ quorum controller; 🧠 cần AZ thứ 3 cho controller/tie-breaker). (3) Khi nào chọn unclean election? (chỉ khi ưu tiên sẵn sàng hơn toàn vẹn, ví dụ log/metrics — B4). (4) ELR khác gì? (B4) [ELR].
- **Sai thường gặp:** "RF=3 là không bao giờ mất"; đặt cả 3 replica cùng AZ/rack; không thử diễn tập failover.
- **Đánh giá:** suy luận availability vs consistency định lượng; tư duy vận hành.

### S8. Ước lượng dung lượng cho 100 000 message/giây, retention 7 ngày
- **Đáp án kỳ vọng (ví dụ số — *giả định*, phải hỏi lại kích thước message):**
  1. *Giả định:* 100 000 msg/s × 1 KB = **100 MB/s** ingress (trước nén). Nén (lz4/zstd) giảm tuỳ dữ liệu — 🧠 chỉ nên tính theo số **đo thực tế**, ví dụ hệ số 2–3 cho JSON (không có nguồn, đừng coi là chắc chắn).
  2. *Lưu trữ:* `100 MB/s × 86 400 × 7 × RF(3) ≈ 181 TB` (chưa nén, chưa headroom). Thêm 20–30% dư (🧠) → ≈ 220–235 TB; chia cho dung lượng đĩa dùng được mỗi broker để ra số broker tối thiểu theo *đĩa* (E7).
  3. *Mạng:* replication nội bộ ≈ `100 × (RF−1) = 200 MB/s`; egress consumer = `100 MB/s × số consumer group đọc toàn bộ`; ví dụ 3 group → 300 MB/s. Tính theo *tổng cluster* rồi chia cho số broker, kiểm tra với NIC (vd 10 Gbit/s ≈ 1,25 GB/s lý thuyết) và **dư địa khi mất 1 broker** (tải dồn lên broker còn lại).
  4. *Partition:* `max(t/p, t/c)` [CF-PARTITIONS]: nếu đo được mỗi partition produce ≈ 10 MB/s và consume ≈ 5 MB/s với handler thực tế → ≥ `100/5 = 20` partition, làm tròn lên để chia đều cho consumer & broker (vd 48–60) và chừa dư địa tăng trưởng (E7).
  5. *CPU/page cache:* RAM để cache "đuôi" log cho consumer bắt kịp (đọc từ page cache, không từ đĩa) [DESIGN – Persistence, HW]; TLS tốn CPU và mất zero-copy [DESIGN].
  6. *Giảm chi phí:* tiered storage để giữ retention dài ở object storage, giữ `local.retention` ngắn (§A5/câu A16); nén; giảm RF cho topic ít quan trọng (có hậu quả độ bền).
  7. *Kiểm chứng bằng thực nghiệm:* `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh` trên cấu hình thực (`kafka-producer-perf-test.sh` có ví dụ trong [TIER]; `kafka-consumer-perf-test.sh` được nhắc trong [UP44]) trước khi chốt.
- **Cơ chế bên dưới:** mỗi byte ghi được lưu RF lần và gửi RF−1 lần qua mạng broker→broker; mỗi consumer group là một luồng đọc độc lập; hiệu năng đọc phụ thuộc consumer có bắt kịp (page cache) hay đọc dữ liệu cũ (đĩa) [DESIGN].
- **Follow-up:** (1) Traffic tăng gấp đôi? (thêm broker + reassign partition — tốn I/O; nên làm trước khi cần). (2) Cross-AZ cost? (follower fetching KIP-392 cho consumer; replication cross-AZ là chi phí cố định) [KIP-392]. (3) Vì sao không đặt 10 000 partition cho "chắc"? (E7: file handle, recovery/failover chậm, overhead).
- **Sai thường gặp:** quên nhân RF; quên egress nhiều consumer group; không chừa headroom khi mất broker; dùng số lý thuyết thay vì benchmark.
- **Đánh giá:** biết lập luận định lượng, nêu giả định, và kiểm chứng.

### S9. Thiết kế Disaster Recovery đa region (MirrorMaker 2)
- **Đáp án kỳ vọng:**
  1. *Làm rõ RPO/RTO.* Replication giữa region với MM2 là **bất đồng bộ** → RPO > 0 (mất phần chưa kịp sao chép khi region chết). Cần **RPO=0** → phải đồng bộ (stretch cluster) và chịu latency cross-region trong `acks=all` (E4) [GEO].
  2. *Active/passive:* region chính ghi; MM2 sao chép topic (+ consumer offsets/checkpoint) sang region phụ; khi failover consumer chuyển sang cluster phụ — **topic ở đích có tiền tố tên cluster nguồn** (`primary.orders`), nên ứng dụng phải đọc đúng tên (hoặc đổi `replication.policy.class`) [GEO].
  3. *Active/active:* hai flow hai chiều (`A->B, B->A`); mỗi region ghi topic cục bộ, đọc cả topic cục bộ và topic có tiền tố từ remote; MM2 tránh vòng lặp nhờ tiền tố [GEO]. Phải thiết kế để **xung đột/ghi trùng** hợp lệ (key theo region, CRDT/last-writer-wins ở tầng ứng dụng — 🧠).
  4. *Offset khi failover:* `MirrorCheckpointConnector` ghi checkpoint (offset nguồn + offset đã dịch sang đích) vào topic `<nguồn>.checkpoints.internal` ở cluster đích; không dịch được *mọi* offset nhưng với một consumer group tìm được vị trí an toàn để `seek()` (`RemoteClusterUtils.translateOffsets`) [KIP-382, GEO]. Offset ở cluster đích **khác** offset nguồn vì MM2 ghi lại bằng producer. Luôn thiết kế consumer idempotent vì có thể xử lý lại một đoạn (🧠). Tự động đồng bộ offset (`sync.group.offsets`, KIP-545): ⚠️ CHƯA KIỂM CHỨNG.
  5. *Diễn tập:* chạy game-day failover định kỳ (đo RTO thực), kiểm tra schema registry, ACL, quota, cấu hình topic ở cluster phụ đồng bộ; quy trình **failback**.
  6. *Giám sát:* `replication-latency-ms`, `checkpoint-latency-ms` [GEO]; cảnh báo khi trễ vượt RPO mục tiêu.
  7. *Lựa chọn khác:* stretch cluster chỉ khi region gần nhau (latency thấp) và chấp nhận rủi ro phân vùng mạng; dịch vụ managed có replication riêng (⚠️ không đánh giá trong tài liệu này).
- **Cơ chế bên dưới:** MM2 = các connector Kafka Connect (`MirrorSourceConnector`, `MirrorCheckpointConnector`, `MirrorHeartbeatConnector`) sao chép record giữa hai cluster [KIP-382, GEO]; vì ghi vào cluster đích bằng producer nên **offset ở đích khác offset nguồn** — gốc của bài toán dịch offset (🧠 suy ra từ cơ chế) [GEO, CONNECT].
- **Follow-up:** (1) MM2 có exactly-once không? (có tuỳ chọn cho *dedicated MirrorMaker cluster* từ 3.5.0 — [GEO]; ranh giới transaction nguồn có được bảo toàn hay không: ⚠️ không kiểm chứng). (2) Thứ tự xuyên region? (chỉ theo partition của từng cluster; remote topic là một luồng riêng). (3) Schema Registry đa region? (⚠️ ngoài phạm vi đã kiểm chứng; 🧠 cần sao chép/đồng bộ schema id).
- **Sai thường gặp:** "MM2 đồng bộ nên RPO=0"; quên tiền tố topic; chưa từng diễn tập failover; dùng MirrorMaker 1 (đã gỡ ở 4.0 [UP40]).
- **Đánh giá:** biết cái giá của đa region (RPO/RTO, topology, offset); thận trọng với điều chưa chắc.

### S10. Migration: ZooKeeper → KRaft, nâng cấp lên 4.x, chuyển consumer sang KIP-848
- **Đáp án kỳ vọng:**
  1. *Điều kiện bắt buộc (nguồn chính thức):* Kafka ≥ 4.0 **chỉ hỗ trợ KRaft**; nâng lên 4.x đòi cluster ở KRaft với software & metadata version ≥ 3.3.x; cluster cũ hơn 3.3.x nên lên 3.9.x trước; **cluster ZooKeeper phải được migrate sang KRaft trước** khi nâng lên 4.x [UP40, UP44]. Client (cả Streams/Connect) phải ≥ **2.1** trước khi nâng broker lên 4.0, và broker phải ≥ 2.1 trước khi nâng client Java lên 4.0 vì nhiều API protocol cũ đã bị gỡ [UP40].
  2. *Quy trình rolling upgrade (trong tài liệu):* nâng từng broker một (tắt → thay code → khởi động), **quan sát hành vi & hiệu năng**, rồi **finalize** bằng `kafka-features.sh … upgrade --release-version <x.y>`. **Hạ cấp metadata không được hỗ trợ** nếu giữa hai phiên bản có thay đổi metadata (4.0, 4.3 có; 4.2 không; mục *Upgrading to 4.4.0* trong trang upgrade nêu phạm vi nâng cấp từ 3.3.x tới 4.3.0 nhưng **không** có đoạn riêng về downgrade metadata — ⚠️ đối chiếu `MetadataVersion` của 4.4 trước khi dựa vào đường lùi) ⇒ *trước khi finalize* mới còn đường lùi [UP40, UP44].
  3. *Trước khi nâng:* đọc "notable changes" của từng phiên bản đi qua; kiểm tra client cũ (≥2.1 cho 4.0); config bị gỡ (DefaultPartitioner, MM1, `linger.ms` mặc định 0→5 làm đổi latency); chạy thử trên môi trường staging có tải giống production.
  4. *Chuyển sang KIP-848:* server bật khi finalize 4.0; **client chủ động** đổi `group.protocol=consumer` theo từng consumer group, rolling; chú ý `partition.assignment.strategy`/client-side assignor tuỳ biến không dùng được (4.4: chưa hỗ trợ) và rack-aware chưa đầy đủ. **Sau khi group dùng protocol mới, cluster chỉ downgrade được tới ≥ 3.4.1** [UP40, RB].
  5. *Transaction:* 4.0 bật transactional protocol mới (KIP-890) khi finalize; hạ cấp protocol an toàn theo tài liệu; trang upgrade nêu bản vá 4.2.1 cho lỗi rolling upgrade gây `UnsupportedVersionException` ở cluster dùng transactional producer (KAFKA-20322) [UP44].
  6. *Kế hoạch lùi:* snapshot metadata/backup config; giữ khả năng rollback client trước; không finalize cho tới khi ổn định; tách thay đổi (nâng broker ≠ đổi protocol consumer ≠ đổi config producer).
  7. *Migration ZK→KRaft cụ thể:* quy trình dual-write/migration mode của KIP-866 — ⚠️ **không đọc trong phiên này**; tham khảo tài liệu 3.9 và upgrade guide trước khi thực hiện.
- **Cơ chế bên dưới:** `metadata.version`/feature flags (qua `kafka-features.sh`) tách "binary đã nâng" khỏi "tính năng được bật" để có thể rollback trước khi finalize [UP40, UP44]; KRaft lưu metadata trong log `__cluster_metadata` nhân bản qua Raft [KRAFT, KIP-500].
- **Follow-up:** (1) Vì sao không nâng và finalize ngay? (mất khả năng downgrade khi metadata đã đổi). (2) Phát hiện client quá cũ? (⚠️ metric/quan sát phiên bản client trên broker — kiểm tra [MON]). (3) Nâng client trước hay broker trước? (🧠 thường broker trước, client sau, vì broker mới tương thích ngược; kiểm tra bảng tương thích trong [UP44]).
- **Sai thường gặp:** nâng thẳng từ ZK 2.x lên 4.x; finalize ngay sau khi nâng binary; bật nhiều thay đổi cùng lúc nên không biết nguyên nhân khi lỗi.
- **Đánh giá:** quản trị thay đổi, đọc tài liệu chính thức, có kế hoạch rollback.

### S11. Audit log / event sourcing: replay, schema evolution và quyền được xoá (GDPR)
- **Đáp án kỳ vọng:**
  1. *Kafka làm "nguồn sự thật" được không?* Có thể giữ log dài hạn bằng **retention lớn/vô hạn + tiered storage** [TIER], nhưng Kafka không có truy vấn tuỳ ý/index phụ → cần **read model** (DB/search) dựng từ log; đây là CQRS (G1). Đánh đổi vận hành: dung lượng, thời gian replay.
  2. *Replay:* consumer group mới đọc từ `earliest` (`auto.offset.reset=earliest` chỉ áp dụng khi **không có offset đã commit** [CFG-C]) hoặc `seek` theo timestamp (`offsetsForTimes`); replay phải **idempotent**; kiểm soát tốc độ để không tranh tài nguyên với production (quota, E6).
  3. *Schema evolution theo thời gian dài:* event cũ vẫn phải đọc được ⇒ Schema Registry với compatibility `BACKWARD`/`FULL` (hoặc `*_TRANSITIVE` nếu replay từ đầu: kiểm tra với *mọi* phiên bản đã đăng ký, không chỉ phiên bản liền trước [CF-SR-EVOL]); event **versioned**, upcaster khi đọc.
  4. *Topic compacted ≠ lịch sử:* compaction giữ giá trị cuối mỗi key nên **không** dùng cho audit log đầy đủ; dùng `delete` retention dài hoặc tiered (câu A8, §A5).
  5. *Quyền được xoá (GDPR) với log bất biến:* (a) **không đưa PII vào event** (tham chiếu bằng id, dữ liệu cá nhân ở kho riêng có thể xoá); (b) **crypto-shredding**: mã hoá PII bằng khoá theo người dùng, xoá khoá (🧠); (c) topic compacted + tombstone cho dữ liệu "trạng thái" — nhưng cleaner không tức thời và bản sao/backup/tiered vẫn còn (A8); (d) viết lại topic (copy-without) — tốn kém. ⚠️ *Các yêu cầu pháp lý cụ thể nằm ngoài phạm vi kiểm chứng của tài liệu này.*
  6. *Toàn vẹn audit:* quyền ghi hạn chế qua ACL (E5) [SEC-ACL]; không cho xoá topic; sao chép sang cluster/ kho lưu trữ chỉ-đọc (MM2/Connect sink → object storage) cho lưu trữ dài hạn.
- **Cơ chế bên dưới:** log bất biến theo thiết kế — xoá chỉ xảy ra theo retention hoặc compaction ở mức segment [DESIGN, IMPL-LOG]; vì thế "xoá một record cụ thể" không phải thao tác tức thời hay đơn giản trong Kafka.
- **Follow-up:** (1) Làm sao tạo snapshot để replay nhanh? (🧠 topic snapshot compacted/read model checkpoint; ngoài Kafka). (2) Replay làm lệch thứ tự giữa topic? (không có thứ tự toàn cục xuyên topic/partition — §A1/P2). (3) Giữ event 7 năm trên Kafka? (cân nhắc tiered + sink lưu trữ lạnh).
- **Sai thường gặp:** "Kafka là database nên query trực tiếp"; "xoá bằng cách đặt retention ngắn rồi chờ" cho yêu cầu pháp lý khẩn; dùng compacted topic cho audit; không có chiến lược schema cho event cũ.
- **Đánh giá:** hiểu bản chất log bất biến, tư duy dài hạn (schema, replay, quy định), biết nói rõ giới hạn.

---

---


# PHỤ LỤC


## Phụ lục A — Danh mục nguồn (key → URL → trạng thái)

> **Cách đọc.** Mỗi `[KEY]` trong văn bản tra ở đây. *Nội dung* các trang được tải và đọc ngày **13/12/2026**; *tình trạng liên kết* (HTTP) được kiểm tra lại ngày **14/12/2026** bằng `curl` (theo redirect): **86/86 URL trả HTTP 200**. HTTP 200 chỉ chứng tỏ trang tồn tại, không chứng tỏ mọi câu trong trang đều được dùng. Nguồn thứ cấp (blog nhà cung cấp, README) chỉ dùng để *đối chiếu* hoặc cho phần client Go. Mã nguồn đọc từ nhánh `trunk` (không phải tag 4.4.0) nên chi tiết cấp code có thể khác bản phát hành.


### Tài liệu chính thức Apache Kafka 4.4

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `DESIGN` | Design | 200 | <https://kafka.apache.org/44/design/design/> |
| `INTRO` | Introduction | 200 | <https://kafka.apache.org/44/getting-started/introduction/> |
| `UP44` | Upgrading (4.4) | 200 | <https://kafka.apache.org/44/getting-started/upgrade/> |
| `UP40` | Upgrading (4.0) | 200 | <https://kafka.apache.org/40/getting-started/upgrade/> |
| `RB` | Consumer Rebalance Protocol | 200 | <https://kafka.apache.org/44/operations/consumer-rebalance-protocol/> |
| `ELR` | Eligible Leader Replicas | 200 | <https://kafka.apache.org/44/operations/eligible-leader-replicas/> |
| `TIER` | Tiered Storage | 200 | <https://kafka.apache.org/44/operations/tiered-storage/> |
| `TXN` | Transaction Protocol | 200 | <https://kafka.apache.org/44/operations/transaction-protocol/> |
| `KRAFT` | KRaft | 200 | <https://kafka.apache.org/44/operations/kraft/> |
| `MON` | Monitoring | 200 | <https://kafka.apache.org/44/operations/monitoring/> |
| `OPS` | Basic Kafka Operations | 200 | <https://kafka.apache.org/44/operations/basic-kafka-operations/> |
| `HW` | Hardware and OS | 200 | <https://kafka.apache.org/44/operations/hardware-and-os/> |
| `GEO` | Geo-Replication (Cross-Cluster Data Mirroring) | 200 | <https://kafka.apache.org/44/operations/geo-replication-cross-cluster-data-mirroring/> |
| `MT` | Multi-Tenancy | 200 | <https://kafka.apache.org/44/operations/multi-tenancy/> |
| `CFG-B` | Broker Configs | 200 | <https://kafka.apache.org/44/configuration/broker-configs/> |
| `CFG-P` | Producer Configs | 200 | <https://kafka.apache.org/44/configuration/producer-configs/> |
| `CFG-C` | Consumer and Share Consumer Configs | 200 | <https://kafka.apache.org/44/configuration/consumer-configs/> |
| `CFG-T` | Topic Configs | 200 | <https://kafka.apache.org/44/configuration/topic-configs/> |
| `CFG-G` | Group Configs | 200 | <https://kafka.apache.org/44/configuration/group-configs/> |
| `MSGFMT` | Message Format | 200 | <https://kafka.apache.org/44/implementation/message-format/> |
| `IMPL-LOG` | Implementation – Log | 200 | <https://kafka.apache.org/44/implementation/log/> |
| `SEC-SASL` | Authentication using SASL | 200 | <https://kafka.apache.org/44/security/authentication-using-sasl/> |
| `SEC-SSL` | Encryption and Authentication using SSL | 200 | <https://kafka.apache.org/44/security/encryption-and-authentication-using-ssl/> |
| `SEC-ACL` | Authorization and ACLs | 200 | <https://kafka.apache.org/44/security/authorization-and-acls/> |
| `CONNECT` | Kafka Connect – Overview | 200 | <https://kafka.apache.org/44/kafka-connect/overview/> |
| `CONNECT-UG` | Kafka Connect – User Guide | 200 | <https://kafka.apache.org/44/kafka-connect/user-guide/> |
| `STREAMS-CORE` | Streams – Core Concepts | 200 | <https://kafka.apache.org/44/streams/core-concepts/> |
| `STREAMS-ARCH` | Streams – Architecture | 200 | <https://kafka.apache.org/44/streams/architecture/> |
| `STREAMS-CFG` | Streams – Configuring a Streams Application | 200 | <https://kafka.apache.org/44/streams/developer-guide/config-streams/> |

### Thông báo phát hành (apache.org)

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `BLOG44` | Apache Kafka 4.4.0 Release Announcement | 200 | <https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/> |
| `BLOG42` | Apache Kafka 4.2.0 Release Announcement | 200 | <https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/> |
| `BLOG40` | Apache Kafka 4.0.0 Release Announcement | 200 | <https://kafka.apache.org/blog/2025/03/18/apache-kafka-4.0.0-release-announcement/> |

### KIP (cwiki.apache.org)

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `KIP-98` | KIP-98 Exactly Once Delivery and Transactional Messaging | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging> |
| `KIP-101` | KIP-101 Leader Epoch rather than High Watermark for Truncation | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation> |
| `KIP-320` | KIP-320 Allow fetchers to detect and handle log truncation | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-320%3A+Allow+fetchers+to+detect+and+handle+log+truncation> |
| `KIP-345` | KIP-345 Static membership | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-345%3A+Introduce+static+membership+protocol+to+reduce+consumer+rebalances> |
| `KIP-382` | KIP-382 MirrorMaker 2.0 | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-382%3A+MirrorMaker+2.0> |
| `KIP-392` | KIP-392 Fetch from closest replica | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica> |
| `KIP-405` | KIP-405 Kafka Tiered Storage | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-405%3A+Kafka+Tiered+Storage> |
| `KIP-429` | KIP-429 Consumer Incremental Rebalance Protocol | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol> |
| `KIP-447` | KIP-447 Producer scalability for exactly once semantics | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics> |
| `KIP-500` | KIP-500 Replace ZooKeeper with a Self-Managed Metadata Quorum | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum> |
| `KIP-595` | KIP-595 A Raft Protocol for the Metadata Quorum | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-595%3A+A+Raft+Protocol+for+the+Metadata+Quorum> |
| `KIP-631` | KIP-631 The Quorum-based Kafka Controller | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-631%3A+The+Quorum-based+Kafka+Controller> |
| `KIP-679` | KIP-679 Producer will enable the strongest delivery guarantee by default | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-679%3A+Producer+will+enable+the+strongest+delivery+guarantee+by+default> |
| `KIP-848` | KIP-848 The Next Generation of the Consumer Rebalance Protocol | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol> |
| `KIP-890` | KIP-890 Transactions Server-Side Defense | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-890%3A+Transactions+Server-Side+Defense> |
| `KIP-932` | KIP-932 Queues for Kafka | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka> |
| `KIP-966` | KIP-966 Eligible Leader Replicas | 200 | <https://cwiki.apache.org/confluence/spaces/KAFKA/pages/263426970/KIP-966+Eligible+Leader+Replicas> |
| `KIP-1071` | KIP-1071 Streams Rebalance Protocol | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-1071%3A+Streams+Rebalance+Protocol> |
| `KIP-1150` | KIP-1150 Diskless Topics | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-1150%3A+Diskless+Topics> |
| `KIP-1176` | KIP-1176 Tiered Storage for Active Log Segment (Withdrawn) | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-1176%3A+Tiered+Storage+for+Active+Log+Segment> |
| `KIP-1191` | KIP-1191 Dead-letter queues for share groups | 200 | <https://cwiki.apache.org/confluence/display/KAFKA/KIP-1191:+Dead-letter+queues+for+share+groups> |

### Bài báo gốc & blog nhà cung cấp (nguồn thứ cấp)

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `PAPER-NETDB` | Kreps, Narkhede, Rao — Kafka: a Distributed Messaging System for Log Processing (NetDB 2011), PDF | 200 | <https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf> |
| `CF-EOS` | Confluent — Exactly-once Semantics is Possible | 200 | <https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/> |
| `CF-TXN` | Confluent — Transactions in Apache Kafka | 200 | <https://www.confluent.io/blog/transactions-apache-kafka/> |
| `CF-PARTITIONS` | Confluent — How to Choose the Number of Topics/Partitions | 200 | <https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/> |
| `CF-COOP` | Confluent — Cooperative Rebalancing in the Kafka Consumer, Streams & ksqlDB | 200 | <https://www.confluent.io/blog/cooperative-rebalancing-in-kafka-streams-consumer-ksqldb/> |
| `CF-848` | Confluent — KIP-848: A New Consumer Rebalance Protocol | 200 | <https://www.confluent.io/blog/kip-848-consumer-rebalance-protocol/> |
| `CF-SR-EVOL` | Confluent Docs — Schema Evolution and Compatibility | 200 | <https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html> |
| `CF-SR-WIRE` | Confluent Docs — Formats, Serializers, and Deserializers | 200 | <https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html> |
| `DBZ-OUTBOX` | Debezium — Outbox Event Router | 200 | <https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html> |
| `MS-OUTBOX` | microservices.io — Transactional outbox | 200 | <https://microservices.io/patterns/data/transactional-outbox.html> |

### Thư viện client Go (README / tài liệu repo)

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `RDKAFKA` | librdkafka INTRODUCTION.md | 200 | <https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md> |
| `CFG-GO` | confluent-kafka-go | 200 | <https://github.com/confluentinc/confluent-kafka-go> |
| `FRANZ` | franz-go | 200 | <https://github.com/twmb/franz-go> |
| `KAFKAGO` | segmentio/kafka-go | 200 | <https://github.com/segmentio/kafka-go> |
| `SARAMA` | IBM/sarama | 200 | <https://github.com/IBM/sarama> |

### Tài liệu chính thức Apache Kafka 4.4

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `STREAMS-DSL` | Streams – DSL API | 200 | <https://kafka.apache.org/44/streams/developer-guide/dsl-api/> |

### Dự án ngoài Apache Kafka (README)

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `CRUISE-CONTROL` | linkedin/cruise-control (README) | 200 | <https://github.com/linkedin/cruise-control> |
| `KSQLDB` | confluentinc/ksql — ksqlDB (README) | 200 | <https://github.com/confluentinc/ksql> |

### Mã nguồn apache/kafka (nhánh trunk, đọc 13/12/2026)

| Key | Nguồn | HTTP (14/12/2026) | URL |
|---|---|---|---|
| `SRC-KP` | KafkaProducer.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java> |
| `SRC-RA` | RecordAccumulator.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java> |
| `SRC-SENDER` | Sender.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java> |
| `SRC-TM` | TransactionManager.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java> |
| `SRC-BIP` | BuiltInPartitioner.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java> |
| `SRC-KC` | KafkaConsumer.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java> |
| `SRC-SC` | KafkaShareConsumer.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaShareConsumer.java> |
| `SRC-AC` | AbstractCoordinator.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java> |
| `SRC-CKC` | ClassicKafkaConsumer.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java> |
| `SRC-AKC` | AsyncKafkaConsumer.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AsyncKafkaConsumer.java> |
| `SRC-GCS` | GroupCoordinatorService.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java> |
| `SRC-PSE` | ProducerStateEntry.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java> |
| `SRC-LC` | LogCleaner.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/storage/src/main/java/org/apache/kafka/storage/internals/log/LogCleaner.java> |
| `SRC-LOG` | UnifiedLog.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java> |
| `SRC-KRAFT` | KafkaRaftClient.java | 200 | <https://raw.githubusercontent.com/apache/kafka/trunk/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java> |

### Nguồn đã thử nhưng **không** dùng (giới hạn)

| Nguồn | Kết quả | Hệ quả |
|---|---|---|
| Jay Kreps — *The Log* (LinkedIn Engineering) | URL thử → HTTP 404 khi tải bằng `curl` | Không dùng làm nguồn cho tuyên bố nào; chỉ là tài liệu đọc thêm nổi tiếng (⚠️ chưa tự xác nhận nội dung trong phiên này) |
| Uber Engineering — Reliable Reprocessing (DLQ/retry) | HTTP 406 (từ chối tải tự động) | Không dùng; mô hình retry-topic/DLQ trong tài liệu là 🧠 suy luận từ cơ chế Kafka |
| Trang tài liệu share group đoán URL (`/44/operations/share-groups/`, `/44/design/queues-for-kafka/`) | HTTP 404 (URL tự đoán, không tồn tại) | Thông tin share group lấy từ `DESIGN`, `CFG-G`, `KIP-932`, `KIP-1191`, `BLOG42/44` |
| URL đầu tiên thử cho KIP-1191 | HTTP 404 (sai tên trang) | Đã dùng URL đúng: `KIP-1191:+Dead-letter+queues+for+share+groups` |
| KIP-1163 *Diskless Core*, KIP-1164 | Chỉ được **nêu tên** trong KIP-1150; trang riêng chưa tải | Không dùng làm nguồn |
| Bài báo NetDB 2011 (`PAPER-NETDB`) | Tải được (HTTP 200) nhưng môi trường không có công cụ trích văn bản PDF | **Không** dùng làm căn cứ cho tuyên bố nào; chỉ liệt kê làm tài liệu gốc để đọc thêm |
| Các bài đã tải nhưng không trích dẫn riêng: `BLOG40`, `CF-848`, `CF-EOS`, `CF-TXN`, `KIP-890`, `KIP-966` | HTTP 200, đã đọc để đối chiếu | Nội dung tương ứng được dẫn qua tài liệu chính thức (`UP40`, `TXN`, `ELR`, `RB`…) |


## Phụ lục B — Bảng giá trị mặc định (Apache Kafka 4.4, đối chiếu trang cấu hình 4.4)

> Giá trị đọc từ trang cấu hình 4.4 ngày 13/12/2026. Giá trị mặc định **đổi theo phiên bản** — khi làm việc với cluster cũ, tra trang cấu hình đúng phiên bản. Cột "Ghi chú" nêu mốc đổi mặc định đã xác nhận.

### B.1 Producer [CFG-P]

| Config | Mặc định | Ghi chú |
|---|---|---|
| `acks` | `all` | Đổi từ 3.0 [KIP-679] |
| `enable.idempotence` | `true` | Đổi từ 3.0 [KIP-679]; yêu cầu `acks=all`, `retries>0`, `max.in.flight ≤ 5` |
| `retries` | 2147483647 | Giới hạn thực tế bởi `delivery.timeout.ms` |
| `delivery.timeout.ms` | 120000 (2 phút) | Trần từ `send()` tới kết quả cuối |
| `request.timeout.ms` | 30000 | |
| `linger.ms` | **5** | Từ 4.0 (trước đó 0) [UP40], [CFG-P] |
| `batch.size` | 16384 | |
| `buffer.memory` | 33554432 (32 MiB) | |
| `max.block.ms` | 60000 | |
| `max.in.flight.requests.per.connection` | 5 | |
| `compression.type` | `none` | |
| `transaction.timeout.ms` | 60000 | Giới hạn trên phía broker: `transaction.max.timeout.ms` |

### B.2 Consumer [CFG-C]

| Config | Mặc định | Ghi chú |
|---|---|---|
| `group.protocol` | `classic` | `consumer` = KIP-848 (opt-in) [RB] |
| `session.timeout.ms` | 45000 | Không dùng với protocol `consumer` (broker quy định) [RB] |
| `heartbeat.interval.ms` | 3000 | |
| `max.poll.interval.ms` | 300000 (5 phút) | |
| `max.poll.records` | 500 | |
| `fetch.min.bytes` | 1 | |
| `fetch.max.wait.ms` | 500 | |
| `fetch.max.bytes` | 52428800 (50 MiB) | |
| `max.partition.fetch.bytes` | 1048576 (1 MiB) | |
| `enable.auto.commit` | `true` | `auto.commit.interval.ms` = 5000 |
| `auto.offset.reset` | `latest` | Chỉ dùng khi *không có offset đã commit* hoặc offset không còn hợp lệ |
| `isolation.level` | `read_uncommitted` | `read_committed` đọc tới LSO |
| `partition.assignment.strategy` | `RangeAssignor, CooperativeStickyAssignor` | |

### B.3 Broker / Topic [CFG-B], [CFG-T]

| Config | Mặc định | Ghi chú |
|---|---|---|
| `default.replication.factor` | 1 | **Không** an toàn cho production |
| `min.insync.replicas` | 1 | Khuyến nghị 2 với RF=3 (B3) |
| `unclean.leader.election.enable` | `false` | |
| `replica.lag.time.max.ms` | 30000 | Ngưỡng loại follower khỏi ISR |
| `broker.session.timeout.ms` | 9000 | KRaft |
| `num.partitions` | 1 | |
| `num.replica.fetchers` | 1 | |
| `message.max.bytes` | 1048588 | |
| `cleanup.policy` | `delete` | |
| `retention.ms` | 604800000 (7 ngày) | `log.retention.check.interval.ms` = 300000 |
| `segment.bytes` | 1073741824 (1 GiB) | Tối thiểu 1 MiB (KIP-1030, [UP40]) |
| `segment.ms` | 604800000 (7 ngày) | |
| `min.cleanable.dirty.ratio` | 0.5 | |
| `delete.retention.ms` | 86400000 (1 ngày) | Thời gian giữ tombstone |
| `log.cleaner.threads` | 1 | |
| `offsets.topic.replication.factor` | 3 | |
| `offsets.retention.minutes` | 10080 (7 ngày) | |
| `transaction.state.log.replication.factor` / `.min.isr` | 3 / 2 | |
| `transactional.id.expiration.ms` | 604800000 (7 ngày) | |
| `log.dir.failure.timeout.ms` | 30000 | |

### B.4 Group protocol mới & Share group [CFG-B], [CFG-G]

| Config | Mặc định | Ghi chú |
|---|---|---|
| `group.consumer.heartbeat.interval.ms` | 5000 | KIP-848 |
| `group.consumer.session.timeout.ms` | 45000 | KIP-848 |
| `share.record.lock.duration.ms` (group) / `group.share.record.lock.duration.ms` (broker) | 30000 | Hợp lệ 1000–3600000 (broker) |
| `share.delivery.count.limit` (group) | 5 | Tối thiểu 2 |
| `share.partition.max.record.locks` (group) / `group.share.partition.max.record.locks` (broker) | 2000 | |
| `share.heartbeat.interval.ms` / `share.session.timeout.ms` (group) | 5000 / 45000 | |

---


---


## Phụ lục C — Nhật ký kiểm chứng & giới hạn

### C.1 Phương pháp
1. Tải ~85 trang nguồn (tài liệu 4.4, KIP, blog phát hành, README client Go, mã nguồn `trunk`) vào thư mục riêng (13/12/2026); trích văn bản; **grep đối chiếu từng tuyên bố quan trọng** (giá trị mặc định, tên config, cơ chế).
2. Mọi tuyên bố đã đối chiếu mang `[KEY]`; suy luận của người biên soạn mang `🧠`; điều không đối chiếu được mang `⚠️ CHƯA KIỂM CHỨNG` (không giả vờ chắc chắn).
3. Pha review (14/12/2026): kiểm tra lại HTTP toàn bộ 86 URL của Phụ lục A; truy các mục `⚠️` còn lại và **giải quyết được một phần** bằng cách đọc thêm nguồn; sửa các chỗ sai/thiếu phát hiện được (C.2).

### C.2 Các sửa đổi quan trọng phát sinh trong pha review (minh hoạ rằng review có tác dụng)
| Phát hiện | Sửa |
|---|---|
| KIP-1176 (tier cả active segment) được mô tả như đề xuất đang tiến hành | Đọc trang KIP: **"Current state: Withdrawn"** → sửa ở A5/G3/A16 |
| `OutOfOrderSequenceException` bị mô tả mơ hồ | KIP-98: lỗi fatal; `trunk`: producer idempotent *không transactional* **bump epoch partition và reset sequence về 0** → ghi rõ hành vi theo phiên bản (A3) |
| Trạng thái `PREPARED_TRANSACTION` ghi "chưa kiểm chứng" | Đọc `TransactionManager`: javadoc "Prepare a transaction for a two-phase commit"; thêm lưu ý vào D2 và câu A4 (không khẳng định phạm vi vì chưa đọc KIP) |
| Diskless (KIP-1150/1163) mô tả lẫn lộn | KIP-1150 ghi "Accepted" nhưng chỉ là đồng thuận về nhu cầu; KIP-1163/1164 chỉ được nêu tên → viết lại G3 |
| MM2 offset translation ghi "chưa kiểm chứng" | Đọc KIP-382 + tài liệu geo-replication: checkpoint topic, `translateOffsets`, giới hạn "không dịch được mọi offset"; MM2 EOS từ 3.5.0 → viết lại E4/S9 |
| Cooperative rebalance "hai vòng", Schema Registry FORWARD/FULL/TRANSITIVE, `num.standby.replicas`, ngưỡng `RequestHandlerAvgIdlePercent`, share coordinator < 3 broker, 4.2.1 deadlock, tên metric (URP, UnderMinIsr, OfflinePartitions, rebalance-latency, throttle-time) | Đối chiếu nguồn đã tải và gỡ nhãn `⚠️` tương ứng |
| Thiếu mục ①–⑦ ở E4–E9 | Bổ sung (ví dụ cấu hình MM2, quota, use case/trade-off) |
| Thiếu kịch bản hỏng ổ đĩa | Thêm hàng vào B6 (`log.dir.failure.timeout.ms`, metric offline log dir) |

### C.3 Giới hạn của chính tài liệu này (đọc trước khi tin)
- **Tự review**: người viết và người review là cùng một tác nhân; chưa có chuyên gia Kafka độc lập duyệt. Đây là lý do mọi mục không đối chiếu được đều được đánh dấu thay vì khẳng định.
- **Không chạy thực nghiệm**: không dựng cluster; các lab (Phụ lục D) và đoạn mã minh hoạ chưa được chạy/biên dịch. Số liệu capacity là **giả định minh hoạ**.
- **`trunk` ≠ 4.4.0**: chi tiết cấp mã nguồn đọc từ nhánh `trunk` ngày 13/12/2026; tài liệu 4.4 là nguồn chính cho hành vi theo phiên bản.
- **Nguồn thứ cấp**: blog Confluent, README client Go chỉ dùng để đối chiếu hoặc mô tả client; hành vi client Go phụ thuộc phiên bản thư viện.
- **Phạm vi chưa phủ sâu** (không thể coi là đã học): **Cruise Control** và **ksqlDB** (dự án ngoài Apache Kafka — chỉ có mô tả ngắn từ README), **Kerberos/GSSAPI**, **quy trình migration ZooKeeper→KRaft** (KIP-866), **KIP-939 (2PC ngoài)**, Pulsar/Redpanda/Kinesis (chỉ so sánh ở mức khung), quản lý Schema Registry đa region.
- Thông tin có thể **lỗi thời** sau 14/12/2026 (các KIP "Accepted"/đang phát triển như KIP-1071, KIP-1150).

### C.4 Danh sách các mục `⚠️ CHƯA KIỂM CHỨNG` còn lại (tự động trích từ văn bản)
| # | Vị trí | Trích đoạn |
|---|---|---|
| 1 | 1.1 Bảng thay đổi quan trọng (đã đối chiếu nguồn) | …mbership. Trang KIP ghi "Accepted". **Mức độ GA/ roadmap đổi default: ⚠️ CHƯA KIỂM CHỨNG** ¦ [STREAMS-CFG], [BLOG44], [KIP-1071] ¦… |
| 2 | 1.1 Bảng thay đổi quan trọng (đã đối chiếu nguồn) | …ấp 4.4 đã đọc → coi là *chưa* là tính năng GA. Trạng thái triển khai: ⚠️ CHƯA KIỂM CHỨNG ¦ [KIP-1150], [UP44] ¦… |
| 3 | A2. Data model: topic, partition, offset, record | …(Ví dụ minh hoạ; các cờ `--property` của console tool: ⚠️ CHƯA KIỂM CHỨNG trong phiên này.)… |
| 4 | A3. Storage engine của broker | …leader-epoch checkpoint [KIP-405] (đuôi `.index`/`.txnindex` cụ thể: ⚠️ CHƯA KIỂM CHỨNG).… |
| 5 | A3. Storage engine của broker | …napshot của metadata [KRAFT]; việc dùng cho segment của topic thường: ⚠️ CHƯA KIỂM CHỨNG.)… |
| 6 | topic "clicks": giữ 3 ngày | …key không có ý nghĩa ở đây [DESIGN]; broker có từ chối hẳn hay không: ⚠️ CHƯA KIỂM CHỨNG.… |
| 7 | A5. Tiered Storage (KIP-405) | …IP-405] (câu "client không cần sửa gì" nằm ở trang GA release notes — ⚠️ CHƯA KIỂM CHỨNG trực tiếp).… |
| 8 | B2. Leader epoch & truncation (KIP-101, KIP-320) | …lý bằng cơ chế phát hiện truncation thay vì reset mù quáng [KIP-320] (⚠️ chi tiết RPC `OffsetsForLeaderEpoch` phía client chưa đọc kỹ). Và `partitionLeaderEpoch` **không** nằm trong… |
| 9 | B6. Kịch bản lỗi của broker & các cơ chế giảm thiểu | …oryOffline` để cảnh báo (cơ chế dời replica sang thư mục/broker khác: ⚠️ CHƯA KIỂM CHỨNG) ¦ Partition có replica trên thư mục hỏng mất replica đó (🧠 các partition khác trên broker vẫ… |
| 10 | D2. Transactions (Exactly-once trong Kafka) | …cho kịch bản 2PC với hệ thống ngoài; KIP và phạm vi hỗ trợ tương ứng: ⚠️ CHƯA ĐỌC) [SRC-TM].… |
| 11 | D2. Transactions (Exactly-once trong Kafka) | …; tên exception cụ thể trong sơ đồ này chưa được biên dịch/kiểm chứng ⚠️ — hãy đối chiếu javadoc `KafkaProducer` khi dùng.)… |
| 12 | E3. Kafka Streams | …nstance.id` dùng cho static membership [STREAMS-CFG]. Mức GA/roadmap: ⚠️ CHƯA KIỂM CHỨNG.… |
| 13 | E3. Kafka Streams | …ions"*) [KSQLDB]. Repo có tệp giấy phép `LICENSE-ConfluentCommunity` (⚠️ điều khoản giấy phép chưa đọc — kiểm tra trước khi dùng thương mại). Mối quan hệ chi tiết với Kafka Streams v… |
| 14 | E3. Kafka Streams | …thương mại). Mối quan hệ chi tiết với Kafka Streams và cách vận hành: ⚠️ CHƯA KIỂM CHỨNG; chỉ cần biết ksqlDB tồn tại như lớp SQL trên Kafka.… |
| 15 | E4. MirrorMaker 2 & multi-region | …2]. Tuỳ chọn tự động đồng bộ offset (`sync.group.offsets…`, KIP-545): ⚠️ CHƯA KIỂM CHỨNG (KIP-382 chỉ nhắc KIP-545 như hạng mục liên quan). **Exactly-once** cho MM2: hỗ trợ với *dedi… |
| 16 | E5. Security | …ải được bằng FQDN [SEC-SASL]. (Chi tiết vận hành ticket/renew/keytab: ⚠️ chưa đọc.)… |
| 17 | E7. Performance & capacity planning | …này, viết cho bối cảnh ZooKeeper nên một số chi tiết về controller/ZK ⚠️ có thể đã lỗi thời sau KRaft): nhiều **file handle** hơn (mỗi segment mở file log + index); khả năng **không… |
| 18 | E8. Monitoring & troubleshooting | …a-leader-election.sh` [OPS]. Cách triển khai/vận hành Cruise Control: ⚠️ CHƯA KIỂM CHỨNG.… |
| 19 | E9. Client ecosystem cho Java & Go | …ra API tương ứng — phải kiểm tra từng API trong `confluent-kafka-go` (⚠️ CHƯA KIỂM CHỨNG phần binding) ¦… |
| 20 | E9. Client ecosystem cho Java & Go | …của Confluent ¦ Transactions/EOS: **không thấy** trong README đã đọc (⚠️ CHƯA KIỂM CHỨNG — đừng khẳng định "không hỗ trợ") ¦… |
| 21 | E9. Client ecosystem cho Java & Go | …epo thuộc IBM [SARAMA] ¦ Tính năng EOS/KIP-848 và tình trạng bảo trì: ⚠️ CHƯA KIỂM CHỨNG ¦… |
| 22 | E9. Client ecosystem cho Java & Go | …n có dùng Sarama → đánh giá nhu cầu nâng cấp theo tình trạng bảo trì (⚠️ CHƯA KIỂM CHỨNG) [SARAMA].… |
| 23 | G2. Khung so sánh Kafka với các lựa chọn khác | …aged (SQS/Kinesis/MSK/Confluent Cloud…) — đánh đổi chi phí & lock-in (⚠️ không kiểm chứng chi tiết sản phẩm).… |
| 24 | G2. Khung so sánh Kafka với các lựa chọn khác | …- Pulsar/Redpanda: kiến trúc/triển khai khác Kafka (⚠️ CHƯA KIỂM CHỨNG trong phiên này) — chỉ nên so sánh khi đã đọc tài liệu chính thức của chúng.… |
| 25 | G3. Hướng đi của Kafka (để trả lời "Kafka đang đi đâu?") | …]. Không thấy trong ghi chú nâng cấp 4.4 đã đọc → coi là **chưa GA** (⚠️ trạng thái triển khai hiện tại CHƯA KIỂM CHỨNG).… |
| 26 | G3. Hướng đi của Kafka (để trả lời "Kafka đang đi đâu?") | …tocol (KIP-1071): có trong 4.4 như tuỳ chọn `group.protocol=streams` (⚠️ mức GA chưa kiểm chứng) [STREAMS-CFG].… |
| 27 | A4. Transactions của Kafka hoạt động thế nào (coordinator, m | …epareTransaction()` phục vụ 2PC với hệ thống ngoài — tính năng riêng, ⚠️ chưa đọc KIP tương ứng nên không khẳng định phạm vi); "consumer cũng transactional".… |
| 28 | S3. Đồng bộ dữ liệu DB → search/cache (CDC + outbox) | …4. *Backfill/initial snapshot:* Debezium snapshot rồi stream (⚠️ chi tiết từng connector: xem tài liệu Debezium); cần phối hợp với consumer đang chạy.… |
| 29 | S3. Đồng bộ dữ liệu DB → search/cache (CDC + outbox) | …thể dùng được không? (không — D3). (4) Debezium chết lâu, WAL phình? (⚠️ phụ thuộc replication slot của DB — kiểm tra tài liệu Debezium/DB; 🧠 là rủi ro vận hành thật).… |
| 30 | S9. Thiết kế Disaster Recovery đa region (MirrorMaker 2) | …một đoạn (🧠). Tự động đồng bộ offset (`sync.group.offsets`, KIP-545): ⚠️ CHƯA KIỂM CHỨNG.… |
| 31 | S9. Thiết kế Disaster Recovery đa region (MirrorMaker 2) | …hấp nhận rủi ro phân vùng mạng; dịch vụ managed có replication riêng (⚠️ không đánh giá trong tài liệu này).… |
| 32 | S9. Thiết kế Disaster Recovery đa region (MirrorMaker 2) | ….5.0 — [GEO]; ranh giới transaction nguồn có được bảo toàn hay không: ⚠️ không kiểm chứng). (2) Thứ tự xuyên region? (chỉ theo partition của từng cluster; remote topic là một luồng r… |
| 33 | S9. Thiết kế Disaster Recovery đa region (MirrorMaker 2) | …er; remote topic là một luồng riêng). (3) Schema Registry đa region? (⚠️ ngoài phạm vi đã kiểm chứng; 🧠 cần sao chép/đồng bộ schema id).… |
| 34 | S10. Migration: ZooKeeper → KRaft, nâng cấp lên 4.x, chuyển  | …3.3.x tới 4.3.0 nhưng **không** có đoạn riêng về downgrade metadata — ⚠️ đối chiếu `MetadataVersion` của 4.4 trước khi dựa vào đường lùi) ⇒ *trước khi finalize* mới còn đường lùi [UP… |
| 35 | S10. Migration: ZooKeeper → KRaft, nâng cấp lên 4.x, chuyển  | …n ZK→KRaft cụ thể:* quy trình dual-write/migration mode của KIP-866 — ⚠️ **không đọc trong phiên này**; tham khảo tài liệu 3.9 và upgrade guide trước khi thực hiện.… |
| 36 | S10. Migration: ZooKeeper → KRaft, nâng cấp lên 4.x, chuyển  | …hả năng downgrade khi metadata đã đổi). (2) Phát hiện client quá cũ? (⚠️ metric/quan sát phiên bản client trên broker — kiểm tra [MON]). (3) Nâng client trước hay broker trước? (🧠 th… |
| 37 | S11. Audit log / event sourcing: replay, schema evolution và | …kup/tiered vẫn còn (A8); (d) viết lại topic (copy-without) — tốn kém. ⚠️ *Các yêu cầu pháp lý cụ thể nằm ngoài phạm vi kiểm chứng của tài liệu này.*… |

## Phụ lục D — Gợi ý bài lab (tự thực hành để hiểu sâu)

> **Quan trọng:** các lệnh dưới đây là *khung thực hành gợi ý* dựa trên tên công cụ có trong tài liệu 4.4 (`kafka-storage.sh`, `kafka-topics.sh`, `kafka-consumer-groups.sh`, `kafka-dump-log.sh`, `kafka-reassign-partitions.sh`, `kafka-leader-election.sh`, `kafka-metadata-quorum.sh`, `kafka-features.sh`, `kafka-producer-perf-test.sh`) [OPS], [KRAFT], [UP44]. **Tôi chưa chạy các lab này trong phiên biên soạn** — cú pháp tham số chính xác phải đối chiếu `--help` / tài liệu. Cách dựng cluster (ví dụ docker-compose, image `apache/kafka` và tag phiên bản): ⚠️ CHƯA KIỂM CHỨNG; có thể dựng từ bản phát hành tải về theo hướng dẫn KRaft trong [KRAFT] (`kafka-storage.sh format`).

| Lab | Mục tiêu | Làm gì | Quan sát để hiểu |
|---|---|---|---|
| L1 | Segment & index | Tạo topic `segment.bytes` nhỏ (≥ 1 MiB); ghi dữ liệu; liệt kê file trong thư mục log; dùng `kafka-dump-log.sh` giải mã segment (⚠️ tham số cho segment thường) | Tên file = base offset; `.log/.index/.timeindex` (A3) |
| L2 | ISR & leader epoch | Cluster ≥ 3 broker, topic RF=3; dừng broker leader; `kafka-topics.sh --describe` trước/sau | Leader đổi, ISR co lại, epoch tăng (B1, B2, B6) |
| L3 | Durability matrix | RF=3, `min.insync.replicas=2`; dừng 1 rồi 2 broker; producer `acks=all` | `NotEnoughReplicas` khi ISR < 2 (B3) |
| L4 | Ordering & idempotence | Producer `max.in.flight=5` có/không idempotence, ép lỗi mạng (ví dụ dừng/khởi động broker) | Thứ tự & trùng lặp (C2, P2, P5) |
| L5 | Rebalance | Chạy N consumer; thêm/bớt consumer với classic-eager, cooperative-sticky, static membership, `group.protocol=consumer` | Thời gian dừng xử lý, log revoke/assign (C4, P3) |
| L6 | Transactions & LSO | Transactional producer mở transaction không commit; consumer `read_committed` vs `read_uncommitted` | Consumer `read_committed` kẹt ở LSO (D2) |
| L7 | Compaction | Topic `cleanup.policy=compact`, nhỏ `segment.ms`, ghi nhiều lần cùng key + tombstone | Offset giữ nguyên, key trùng bị loại sau khi cleaner chạy (A4, A8) |
| L8 | Lag & slow consumer | Consumer cố ý `sleep`; quan sát `kafka-consumer-groups.sh --describe` | Lag theo partition, `max.poll.interval.ms` (P3, S4) |
| L9 | Capacity | `kafka-producer-perf-test.sh` thay đổi `linger.ms`, `batch.size`, `compression.type`, `acks` | Đánh đổi throughput/latency (E7) |
| L10 | Upgrade/finalize (staging) | Nâng một cụm thử nghiệm theo rolling upgrade rồi `kafka-features.sh … upgrade --release-version` | Tách "nâng binary" khỏi "finalize" (S10) |

## Phụ lục E — Báo cáo review đối chiếu tiêu chí nghiệm thu

> Báo cáo này do chính người biên soạn viết sau khi đọc lại tài liệu (xem C.3 về giới hạn tự review). Quy ước trạng thái: **Đạt** = đủ theo tiêu chí và đã kiểm tra bằng script/đọc; **Đạt có giới hạn** = đạt phần chính, còn khoảng trống nêu rõ; **Chưa đạt** = không đạt. Số liệu: ~33,232 từ; 42 câu hỏi phỏng vấn (Level 1: 15, Level 2: 16, Level 3: 11); ~804 thẻ nguồn `[KEY]`; 86 URL nguồn đã kiểm tra HTTP; 37 vị trí còn `⚠️`.

| # | Tiêu chí | Trạng thái | Bằng chứng | Khoảng trống / giới hạn |
|---|---|---|---|---|
| 1 | Bao phủ mọi chủ đề trong outline đã duyệt | **Đạt có giới hạn** | Bảng ánh xạ E.1: 16/16 nhóm chủ đề có mục tương ứng; GlobalKTable (E3) và Connect EOS source (E2) đã phủ có nguồn | Cruise Control (12.2) và ksqlDB (9.5) là dự án **ngoài Apache Kafka**: chỉ có mô tả ngắn lấy từ README của chính dự án (E8/E3), **không** phủ sâu cơ chế/vận hành; Kerberos, KIP-866 (migration ZK→KRaft) chưa phủ |
| 2 | Mỗi khái niệm lớn có định nghĩa, cơ chế & luồng, kiến trúc, ví dụ, use case, trade-off, lỗi thường gặp | **Đạt có giới hạn** | Kiểm tra bằng script: mọi mục A1–A5, B1–B5, C1–C5, D1–D3, E1–E9 có đủ ①–⑦; B6 là bảng tổng hợp phần ⑦ của B1–B5 (có ghi chú) | Một số ví dụ mã chưa được biên dịch/chạy (C.3); mức độ sâu giữa các mục không đồng đều (A–D sâu hơn E5/E6) |
| 3 | Kịch bản production: delivery guarantees, ordering/partitioning, rebalancing, retry & DLQ, duplicates/idempotency, replication/fault tolerance, performance/scalability, monitoring/troubleshooting | **Đạt** | Phần P (P1–P8) đúng 8 chủ đề, mỗi mục theo dạng triệu chứng → cơ chế → chẩn đoán → xử lý; bổ sung bằng Level 3 (S1–S11) | Quy trình xử lý là 🧠 suy luận từ cơ chế đã nguồn, chưa kiểm thử trên cluster thật |
| 4 | Tuyên bố kỹ thuật quan trọng có nguồn; link kiểm tra; phân biệt phiên bản; không bịa | **Đạt có giới hạn** | Phụ lục A: 86/86 URL HTTP 200 (14/12/2026), các nguồn lỗi nêu riêng; mọi `[KEY]` dùng trong văn bản đều có trong Phụ lục A (script kiểm tra); tag phiên bản `(≥ 4.0)`…; nhãn 🧠/⚠️ phân biệt suy luận/chưa kiểm chứng | Một phần tuyên bố là 🧠 (không có nguồn trực tiếp — nêu rõ); 37 vị trí `⚠️` (C.4); HTTP 200 ≠ đã đọc từng câu; mã nguồn từ `trunk` |
| 5 | Câu hỏi 3 level: Fundamental, Advanced technical, Real-world system design & troubleshooting | **Đạt** | F1–F15, A1–A16, S1–S11 (42 câu) | Ít hơn mục tiêu ban đầu của kế hoạch (~100–130 câu); ưu tiên độ sâu mỗi câu hơn số lượng |
| 6 | Mỗi câu: đáp án kỳ vọng, giải thích cơ chế, follow-up, đáp án sai thường gặp, nhà tuyển dụng đánh giá gì | **Đạt** | Script kiểm tra: 42/42 câu có đủ 5 mục | Chất lượng đáp án mẫu phụ thuộc độ chính xác của nguồn đã dẫn |
| 7 | Review toàn bộ: thiếu chủ đề, sai sự thật, lỗi thời, mâu thuẫn, tuyên bố không nguồn | **Đạt có giới hạn** | C.2: các lỗi thực sự phát hiện & sửa (KIP-1176 Withdrawn, `OutOfOrderSequence`, `PREPARED_TRANSACTION`, Diskless, MM2 offset, v.v.); giải quyết ~25 mục `⚠️`; kiểm tra tính nhất quán giá trị default giữa thân bài và Phụ lục B | Tự review (không độc lập); nội dung có thể lỗi thời sau 14/12/2026; chưa chạy thực nghiệm |
| 8 | Đọc lại tài liệu cuối cùng và lập báo cáo review | **Đạt có giới hạn** | Phụ lục này; đọc lại toàn bộ phần thân (§0–§1, Phần A–E, P, G, Level 1–3) bằng mắt ở bước cuối + kiểm tra tự động cấu trúc/thẻ nguồn/liên kết (xem E.2) | Người đọc lại cũng là người viết (không độc lập); lượt đọc cuối tập trung vào mâu thuẫn, ký hiệu tham chiếu, số liệu mặc định và nhãn nguồn — không phải kiểm tra lại từng câu với nguồn gốc; Phụ lục A–D đã được sinh/kiểm tra bằng script nhiều hơn là đọc từng dòng |

### E.1 Ánh xạ outline đã duyệt → vị trí trong tài liệu

| Nhóm chủ đề (outline) | Vị trí | Ghi chú |
|---|---|---|
| 0 Orientation | A1, F1, G2 | |
| 1 Data model | A2, A4 | |
| 2 Broker & storage | A3, A4, A5 | fsync/page cache/zero-copy ở A3 |
| 3 Control plane (KRaft) | B5 | ZK era chỉ ở mức baseline §1.2 |
| 4 Replication & durability | B1–B4, B6 | rack awareness & KIP-392 ở B6 |
| 5 Producer | C1, C2 | |
| 6 Consumer & groups | C3, C4, C5 | |
| 7 Delivery semantics & transactions | D1–D3 | KIP-890 ở D2 |
| 8 Schema & serialization | E1 | claim-check ở D/E1 |
| 9 Ecosystem | E2 Connect (gồm EOS source), E3 Streams (gồm GlobalKTable/join), E4 MM2 | ksqlDB: chỉ mô tả ngắn từ README (E3) |
| 10 Security & multi-tenancy | E5, E6 | Kerberos chưa kiểm chứng |
| 11 Performance & capacity | E7, P7, S8 | |
| 12 Operations & observability | E8, P8, S7, S9, S10 | Cruise Control: chỉ mô tả ngắn từ README (E8) |
| 13 Patterns & trade-offs | G1, G2, S1–S3, S11 | |
| 14 Client ecosystem (Java/Go) | E9 | |
| 15 Emerging | G3, §1 | KIP-1150/1071 |

### E.2 Những gì đã (và chưa) được đọc lại ở bước cuối
- **Đã kiểm tra bằng script trên bản ghép cuối:** đủ ①–⑦ cho khái niệm lớn; đủ 5 mục cho mọi câu hỏi; mọi `[KEY]` có trong Phụ lục A; không còn thẻ `[KEY]` placeholder; số câu theo level; liệt kê toàn bộ `⚠️`; 86/86 URL HTTP 200.
- **Đã đọc lại trực tiếp (toàn bộ phần thân):** §0–§1, Phần A–E, P1–P8, G1–G3, Level 1 (F1–F15), Level 2 (A1–A16), Level 3 (S1–S11). Các lỗi tìm thấy ở lượt này đã sửa: mơ hồ ký hiệu `A1–A5` (mục Phần A vs câu hỏi Level 2 — nay phân biệt `§A#` / `câu A#`), mục Kerberos/GSSAPI và tên giao thức listener (đã có nguồn [SEC-SASL]), cách nói về `offsetsForTimes`, hàng 2 của bảng B3, câu về giảm số partition, chú thích bật KIP-848 trong ví dụ C4.
- **Giới hạn:** đây là tự rà soát của chính người viết, không phải review độc lập; ví dụ code/lab chưa chạy thật trên cluster; các mục `⚠️ CHƯA KIỂM CHỨNG` (Phụ lục C.4) vẫn còn nguyên. Nếu dùng tài liệu cho phỏng vấn thật, nên đọc kỹ các mục có `⚠️` và đối chiếu số liệu phiên bản với tài liệu chính thức.

### E.3 Việc còn lại (nếu muốn nâng chất lượng)
1. Dựng cluster và chạy các lab ở Phụ lục D để kiểm chứng ví dụ/giả định.
2. Đọc & bổ sung sâu hơn: Cruise Control và ksqlDB (hiện chỉ có ghi chú mức README), KIP-866 (migration ZK→KRaft), KIP-939 (2PC), vận hành Kerberos (ticket/keytab), KIP-1071 (mức GA), Schema Registry đa region.
3. Nhờ một kỹ sư Kafka độc lập duyệt phần Replication (B1–B4), Transactions (D2) và Level 3.
4. Mở rộng ngân hàng câu hỏi (kế hoạch ban đầu ~100 câu).
