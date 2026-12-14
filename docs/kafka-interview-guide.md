# Apache Kafka — Cẩm nang ôn phỏng vấn Backend Engineer (Mid → Senior)

> **Phiên bản tham chiếu:** Apache Kafka **4.4** · **Ngôn ngữ:** tiếng Việt (giữ thuật ngữ quan trọng bằng tiếng Anh) · **Cập nhật:** 14/12/2026
>
> **Đối tượng:** Backend Developer (Java/Go, REST, DB, microservices) ôn phỏng vấn Backend Engineer mức **Mid → Senior**.
>
> **Mục tiêu:** hiểu *vì sao* Kafka thiết kế như vậy, nắm cơ chế đủ để giải thích khi bị hỏi sâu, biết trade-off khi dùng thật — **không** đi vào chi tiết ở mức contributor (không cần đọc KIP hay mã nguồn).

## Lộ trình đọc

| Quỹ thời gian | Đọc gì |
|---|---|
| **1 đêm trước phỏng vấn** | Tóm tắt 1 trang (cuối tài liệu) → Replication & độ bền → Producer & Consumer (rebalance, idempotence) → Delivery semantics → câu hỏi Level 1 & 2 |
| **3 ngày** | Toàn bộ phần kiến thức + 8 kịch bản production + cả 3 level câu hỏi |
| **1–2 tuần** | Toàn bộ + làm các lab nhỏ ở cuối tài liệu |

## Mục lục

- [Nền tảng: Kafka là gì và nó lưu dữ liệu thế nào](#nền-tảng-kafka-là-gì-và-nó-lưu-dữ-liệu-thế-nào)
  - [Kafka là gì — mô hình tư duy](#kafka-là-gì--mô-hình-tư-duy)
  - [Topic, partition, offset, record](#topic-partition-offset-record)
  - [Lưu trữ trên broker — đủ để trả lời phỏng vấn](#lưu-trữ-trên-broker--đủ-để-trả-lời-phỏng-vấn)
  - [Vì sao Kafka nhanh](#vì-sao-kafka-nhanh)
- [Producer & Consumer](#producer--consumer)
  - [Producer](#producer)
  - [Consumer](#consumer)
- [Replication & độ bền dữ liệu](#replication--độ-bền-dữ-liệu)
  - [Replication cơ bản](#replication-cơ-bản)
  - [`acks` × `min.insync.replicas` × RF](#acks--mininsyncreplicas--rf)
  - [`acks=all` có đảm bảo không mất dữ liệu không?](#acksall-có-đảm-bảo-không-mất-dữ-liệu-không)
  - [Vì sao Kafka không `fsync` mỗi message](#vì-sao-kafka-không-fsync-mỗi-message)
  - [Rack / AZ awareness](#rack--az-awareness)
  - [Chuyện gì xảy ra khi broker chết](#chuyện-gì-xảy-ra-khi-broker-chết)
  - [KRaft — control plane (không còn ZooKeeper)](#kraft--control-plane-không-còn-zookeeper)
  - [Lỗi hay gặp](#lỗi-hay-gặp)
- [Delivery semantics, exactly-once & idempotency](#delivery-semantics-exactly-once--idempotency)
  - [Ba mức đảm bảo](#ba-mức-đảm-bảo)
  - [Exactly-once của Kafka — phạm vi chính xác](#exactly-once-của-kafka--phạm-vi-chính-xác)
  - [Idempotent consumer — cách làm "effectively-once" với DB](#idempotent-consumer--cách-làm-effectively-once-với-db)
  - [Outbox pattern — giải bài toán dual-write](#outbox-pattern--giải-bài-toán-dual-write)
  - [Lỗi hay gặp](#lỗi-hay-gặp-1)
- [Hệ sinh thái & những thay đổi của Kafka 4.x](#hệ-sinh-thái--những-thay-đổi-của-kafka-4x)
  - [Schema & serialization](#schema--serialization)
  - [Kafka Connect](#kafka-connect)
  - [Kafka Streams](#kafka-streams)
  - [MirrorMaker 2 & multi-region](#mirrormaker-2--multi-region)
  - [Security & quota (ở mức đủ phỏng vấn)](#security--quota-ở-mức-đủ-phỏng-vấn)
  - [Client Go (hay được hỏi nếu stack là Go)](#client-go-hay-được-hỏi-nếu-stack-là-go)
  - [Kafka 4.x — những thay đổi nên biết](#kafka-4x--những-thay-đổi-nên-biết)
- [Vận hành & kịch bản production](#vận-hành--kịch-bản-production)
  - [Chọn số partition](#chọn-số-partition)
  - [Ước lượng dung lượng (cách tính, số là ví dụ)](#ước-lượng-dung-lượng-cách-tính-số-là-ví-dụ)
  - [Metrics cần theo dõi](#metrics-cần-theo-dõi)
- [Kịch bản production: 8 tình huống hay gặp](#kịch-bản-production-8-tình-huống-hay-gặp)
  - [1. Message bị mất / không biết có mất không](#1-message-bị-mất--không-biết-có-mất-không)
  - [2. Thứ tự bị đảo / partition nóng](#2-thứ-tự-bị-đảo--partition-nóng)
  - [3. Rebalance storm](#3-rebalance-storm)
  - [4. Retry & Dead-Letter Queue](#4-retry--dead-letter-queue)
  - [5. Duplicate message & idempotency](#5-duplicate-message--idempotency)
  - [6. Broker / AZ chết](#6-broker--az-chết)
  - [7. Throughput không lên / lag không giảm](#7-throughput-không-lên--lag-không-giảm)
  - [8. Monitoring & troubleshooting — quy trình nhanh](#8-monitoring--troubleshooting--quy-trình-nhanh)
  - [Pattern kiến trúc hay gặp & anti-pattern](#pattern-kiến-trúc-hay-gặp--anti-pattern)
- [Câu hỏi phỏng vấn — Level 1: Fundamental](#câu-hỏi-phỏng-vấn--level-1-fundamental)
  - F1, F2, F3, F4, F5, F6, F7, F8, F9, F10, F11, F12, F13, F14, F15
- [Câu hỏi phỏng vấn — Level 2: Advanced technical](#câu-hỏi-phỏng-vấn--level-2-advanced-technical)
  - A1, A2, A3, A4, A5, A6, A7, A8, A9, A10, A11, A12
- [Câu hỏi phỏng vấn — Level 3: System design & troubleshooting](#câu-hỏi-phỏng-vấn--level-3-system-design--troubleshooting)
  - S1, S2, S3, S4, S5, S6, S7, S8, S9
- [Cheat-sheet, tóm tắt đêm trước phỏng vấn & nguồn](#cheat-sheet-tóm-tắt-đêm-trước-phỏng-vấn--nguồn)
  - [Tóm tắt 1 trang](#tóm-tắt-1-trang)
  - [Giá trị mặc định đáng nhớ (đối chiếu tài liệu 4.4)](#giá-trị-mặc-định-đáng-nhớ-đối-chiếu-tài-liệu-44)
  - [Gợi ý lab (tự thực hành để hiểu sâu)](#gợi-ý-lab-tự-thực-hành-để-hiểu-sâu)
  - [Độ tin cậy & cách đọc tài liệu này](#độ-tin-cậy--cách-đọc-tài-liệu-này)
  - [Nguồn tham khảo](#nguồn-tham-khảo)

---

## Nền tảng: Kafka là gì và nó lưu dữ liệu thế nào

### Kafka là gì — mô hình tư duy

Kafka là một **distributed commit log**: dữ liệu được **ghi nối đuôi (append-only)** vào log, **giữ lại theo retention** (không xoá khi đã đọc), và nhiều consumer đọc độc lập bằng cách tự nhớ vị trí (**offset**) của mình.

Khác biệt cốt lõi so với message queue truyền thống (RabbitMQ, SQS):

| | Kafka | Queue truyền thống |
|---|---|---|
| Message sau khi đọc | **Vẫn còn** đến hết retention | Bị xoá sau khi ack |
| Ai theo dõi vị trí đọc | **Consumer** (một con số offset mỗi partition) | Broker (trạng thái từng message) |
| Đọc lại (replay) | Có — chỉ cần tua offset | Thường không |
| Nhiều bên đọc cùng dữ liệu | Dễ — mỗi consumer group đọc độc lập | Phải fan-out qua exchange/topic riêng |
| Thứ tự | Trong **từng partition** | Tuỳ sản phẩm |
| Xử lý lỗi từng message | Phải tự xây retry/DLQ (hoặc dùng share group từ 4.2) | Thường có sẵn |

> Câu trả lời an toàn khi phỏng vấn: *"Kafka không phải queue nhanh hơn — nó là log phân tán có thể replay. Queue phù hợp task đơn giản, Kafka phù hợp event streaming, nhiều consumer độc lập, throughput lớn và cần replay."*

### Topic, partition, offset, record

- **Topic**: tên logic của một luồng event (ví dụ `orders`).
- **Partition**: một topic được chia thành N partition; mỗi partition là **một log có thứ tự**, và là **đơn vị song song** của Kafka.
- **Offset**: số thứ tự (64-bit) của record **trong một partition**. Offset **chỉ duy nhất trong partition**, không duy nhất toàn topic. Một record được định danh bằng `(topic, partition, offset)`.
- **Record**: gồm key, value, headers, timestamp. Key quyết định partition.

#### Key quyết định partition — và thứ tự

- Producer chọn partition bằng `hash(key) mod số partition`. Cùng key → cùng partition → **thứ tự được giữ**.
- Key `null`: producer rải record theo kiểu sticky (dồn vào một partition cho tới khi đầy batch rồi chuyển) để batch hiệu quả.
- **Kafka chỉ đảm bảo thứ tự trong một partition.** Không có thứ tự toàn cục giữa các partition hay giữa các topic.
- **Tăng số partition** làm `hash(key) mod N` đổi → event mới của cùng một key có thể sang partition khác → mất thứ tự giữa "trước" và "sau" lúc tăng. Và Kafka **không hỗ trợ giảm** số partition.

**Lỗi hay gặp:** nghĩ rằng "key giúp tăng throughput" (key chỉ đảm bảo cùng key vào cùng partition); chọn key lệch (một khách hàng chiếm 80% traffic → *hot partition*); dùng `userId` làm key trong khi thứ tự cần theo `orderId`.

### Lưu trữ trên broker — đủ để trả lời phỏng vấn

- Mỗi partition là một thư mục chứa nhiều **segment** (file log + index). Ghi luôn nối vào **active segment**; khi đầy (`segment.bytes`, mặc định 1 GiB) hoặc quá `segment.ms` (7 ngày) thì roll sang segment mới.
- Đọc theo offset: tìm đúng segment, dùng index thưa nhảy tới gần vị trí rồi quét. Đọc tuần tự rất nhanh.
- Kafka ghi vào **page cache của OS**, không ép `fsync` mỗi lần ghi. Độ bền dựa vào **replication**, không dựa vào fsync (xem phần replication).

#### Retention (cleanup.policy = delete)

- Xoá dữ liệu cũ theo thời gian (`retention.ms`, mặc định 7 ngày) hoặc kích thước (`retention.bytes`).
- Xoá theo **cả segment**, không theo từng message → dữ liệu có thể sống lâu hơn `retention.ms` một chút; **active segment không bị xoá**.

#### Log compaction (cleanup.policy = compact)

Dùng cho dữ liệu dạng **changelog / trạng thái mới nhất theo key** (cấu hình, bảng tham chiếu, state của Kafka Streams).

- Giữ **ít nhất bản mới nhất của mỗi key**; offset **không đổi**, thứ tự không đổi (có thể có "lỗ hổng" offset).
- Xoá một key: gửi **tombstone** (value = `null`); tombstone được giữ thêm `delete.retention.ms` (mặc định 1 ngày) rồi mới bị dọn.
- Không phải tức thời, không đảm bảo "chỉ còn một record mỗi key" (phần đầu log chưa được compact vẫn có bản cũ), và **không phải lịch sử đầy đủ** — đừng dùng compacted topic làm audit log.

#### Tiered storage (từ 3.9 GA)

Giữ segment **đã đóng** ở object storage (S3…) thay vì đĩa broker, để retention dài mà rẻ. Cần plugin `RemoteStorageManager` (Kafka không kèm sẵn), bật ở cả broker và từng topic. Segment đang ghi (active) **chưa** được đẩy lên remote.

### Vì sao Kafka nhanh

1. **I/O tuần tự** — ghi nối đuôi, đọc tuần tự; nhanh hơn rất nhiều so với truy cập đĩa ngẫu nhiên.
2. **Dựa vào page cache của OS**, không tự cache trong heap JVM (tránh nhân đôi bộ nhớ và áp lực GC). Consumer bắt kịp thường đọc thẳng từ page cache, không chạm đĩa.
3. **Batching** end-to-end: producer gom batch, broker lưu/gửi theo batch, consumer fetch theo batch.
4. **Nén theo batch** (`compression.type`: lz4/zstd/snappy/gzip) — tiết kiệm băng thông và đĩa, đổi bằng CPU.
5. **Zero-copy (`sendfile`)** — dữ liệu đi từ page cache thẳng ra card mạng, không copy qua user space.
6. Điểm yếu cần thừa nhận: **bật TLS làm mất zero-copy**; nén tốn CPU; quá nhiều partition làm tăng overhead và thời gian failover.

**Lỗi hay gặp:** trả lời "vì lưu trên RAM" (sai — Kafka ghi đĩa, tận dụng page cache); liệt kê từ khoá mà không giải thích được vì sao.

---

## Producer & Consumer

### Producer

#### Đường đi của một message

1. `send()` là **bất đồng bộ**: serialize → chọn partition → nhét vào **buffer** theo từng partition (gom thành batch).
2. Một thread nền (**Sender**) lấy batch và gửi tới **leader** của partition.
3. Kết quả trả về qua `Future`/callback. **Luôn xử lý callback** — nếu bỏ qua, lỗi gửi bị nuốt mất.

#### Các config quan trọng

| Config | Mặc định | Ý nghĩa |
|---|---|---|
| `acks` | `all` | `0`: không chờ · `1`: leader ghi xong · `all`: chờ các replica **trong ISR** |
| `enable.idempotence` | `true` (từ 3.0) | Chống trùng khi retry (xem dưới) |
| `retries` | rất lớn | Thực tế bị chặn bởi `delivery.timeout.ms` |
| `delivery.timeout.ms` | 120 000 (2 phút) | Tổng thời gian tối đa từ `send()` đến kết quả cuối |
| `linger.ms` | **5** (từ 4.0; trước là 0) | Chờ tối đa bấy nhiêu để gom batch |
| `batch.size` | 16 KiB | Kích thước batch tối đa mỗi partition |
| `buffer.memory` | 32 MiB | Buffer đầy → `send()` bị block tối đa `max.block.ms` (60 s) rồi lỗi |
| `max.in.flight.requests.per.connection` | 5 | Số request chưa được ack trên một connection |
| `compression.type` | `none` | Nén theo batch |

Quy tắc ghi nhớ: **`linger.ms`/`batch.size` ↑ → throughput ↑, latency ↑**; nén ↑ → băng thông ↓, CPU ↑.

#### Idempotent producer — cơ chế

- Broker cấp cho producer một **PID**; producer đánh **sequence number tăng dần theo từng partition**.
- Broker nhớ sequence cuối: nhận đúng "cuối + 1" thì ghi; trùng (cũ hơn) thì bỏ qua; nhảy cóc thì báo lỗi `OutOfOrderSequence`.
- Vì vậy retry sau khi mất response **không tạo bản trùng**, và vì broker chỉ nhớ **5 batch** gần nhất mỗi producer nên `max.in.flight ≤ 5` mới vẫn giữ được thứ tự khi retry.
- **Giới hạn:** chỉ chống trùng **trong một session producer** (PID đổi khi producer restart) và **không** chống được việc ứng dụng tự gọi `send()` hai lần.

#### Thứ tự khi retry

Không có idempotence mà `max.in.flight > 1`: batch 1 lỗi, batch 2 thành công, retry batch 1 → **đảo thứ tự**. Idempotence (mặc định từ 3.0) giải quyết cả hai: không trùng và giữ thứ tự.

### Consumer

#### Poll loop và offset

- Consumer **kéo (pull)** dữ liệu bằng `poll()`; vị trí đọc là **offset**, được lưu trong topic nội bộ **`__consumer_offsets`** theo `(group, topic, partition)`.
- **Commit offset = "lần sau bắt đầu đọc từ đây"**, không có nghĩa "đã xử lý xong" — trừ khi *bạn* commit sau khi xử lý.
- Hai kiểu commit:
  - **Auto-commit** (`enable.auto.commit=true`, mặc định, mỗi 5 s): tiện nhưng nếu xử lý bất đồng bộ hoặc crash giữa chừng thì có thể **mất** message (đã commit nhưng chưa xử lý) hoặc **xử lý lại**.
  - **Manual commit sau khi xử lý** (`commitSync`/`commitAsync`): an toàn hơn → **at-least-once**.
- `auto.offset.reset` (`latest` mặc định / `earliest`): **chỉ áp dụng khi không có offset đã commit** (group mới) hoặc offset không còn hợp lệ (đã bị xoá do retention).

#### Consumer group

- Các consumer cùng `group.id` **chia nhau partition**: mỗi partition chỉ thuộc **một** consumer trong group tại một thời điểm. Nhiều consumer hơn partition → số thừa **ngồi rảnh**.
- Các **group khác nhau đọc độc lập**, mỗi group có offset riêng.
- ⇒ **Mức song song tối đa của một group = số partition.** Muốn scale consumer vượt số partition: tăng partition (có hậu quả với thứ tự theo key) hoặc dùng *share group* (từ 4.2).

#### Rebalance

**Rebalance** = chia lại partition giữa các consumer của group. Xảy ra khi: consumer vào/ra group, consumer bị coi là chết, đổi subscription, đổi số partition.

Ba thông số hay bị nhầm:

| Config | Mặc định | Dùng để |
|---|---|---|
| `heartbeat.interval.ms` | 3 s | Tần suất gửi heartbeat (thread nền) |
| `session.timeout.ms` | 45 s | Không có heartbeat trong khoảng này → coi là **chết** |
| `max.poll.interval.ms` | 5 phút | Khoảng tối đa giữa hai lần `poll()` → quá hạn thì consumer **tự rời group** (phát hiện xử lý bị kẹt dù heartbeat vẫn chạy) |

Xử lý batch lâu hơn `max.poll.interval.ms` → rebalance. Cách chữa: giảm `max.poll.records` (500), tăng `max.poll.interval.ms`, hoặc tách xử lý nặng ra khỏi vòng poll. **Tăng `session.timeout.ms` không giúp xử lý lâu** (đó là việc của `max.poll.interval.ms`).

Các giao thức rebalance:

| Giao thức | Cách hoạt động | Hệ quả |
|---|---|---|
| **Eager** (cũ) | Mọi consumer **thu hồi hết** partition, rồi join lại và được chia lại | Cả group **dừng** trong lúc rebalance |
| **Cooperative sticky** (`CooperativeStickyAssignor`) | Chỉ thu hồi phần **cần chuyển**, consumer khác tiếp tục chạy | Ít gián đoạn hơn |
| **Giao thức mới (KIP-848)** | Broker tính assignment, gửi qua heartbeat, **không có "barrier" toàn group** | Rebalance gần như không gây dừng cả group |

Giảm rebalance thực tế:

- **Static membership**: đặt `group.instance.id` cố định cho mỗi instance → restart nhanh (trong `session.timeout.ms`) **không kích hoạt rebalance**. Đổi lại, khi instance chết thật, partition chỉ được giao lại sau khi hết session timeout.
- **Graceful shutdown**: bắt SIGTERM → `close()` để rời group ngay thay vì chờ timeout.
- Dùng cooperative sticky hoặc giao thức mới; deploy từ từ; đừng autoscale quá nhạy.

#### Giao thức rebalance mới (KIP-848) — cần nắm ở mức nào

- GA từ **Kafka 4.0** phía broker; **client phải bật** bằng `group.protocol=consumer` (mặc định vẫn là `classic`; kế hoạch đổi mặc định ở 5.0).
- Ở 4.4: **chưa hỗ trợ client-side assignor tuỳ biến**, rack-aware assignment chưa đầy đủ → kiểm tra trước khi migrate.
- Client không phải Java (Go…) phải hỗ trợ riêng — kiểm tra từng thư viện/phiên bản.

#### Lag

**Lag = (offset cuối của partition) − (offset đã commit của group)**. Lag tăng đều trên mọi partition → xử lý chậm hơn tốc độ vào; lag chỉ ở một partition → hot key hoặc *poison message*; lag tăng kèm rebalance liên tục → xem `max.poll.interval.ms`.

---

## Replication & độ bền dữ liệu

### Replication cơ bản

- Mỗi partition có **replication factor (RF)** bản sao nằm trên các broker khác nhau. Một bản là **leader** (nhận mọi ghi/đọc của client), các bản còn lại là **follower** — chúng **kéo (fetch)** dữ liệu từ leader.
- **ISR (in-sync replicas)** = tập replica (gồm cả leader) đang **sống và bắt kịp** leader. Follower không fetch kịp trong `replica.lag.time.max.ms` (30 s) bị loại khỏi ISR, bắt kịp lại thì được vào lại.
- Một message được coi là **committed** khi **mọi replica trong ISR** đã có nó. Consumer **chỉ đọc được dữ liệu đã committed**.
- Khi leader chết, controller bầu **leader mới từ ISR** → mọi message đã committed vẫn còn, vì replica trong ISR đều có đủ.

### `acks` × `min.insync.replicas` × RF

- `acks=all`: leader chỉ trả ack khi **toàn bộ ISR hiện tại** đã ghi. Nếu số replica trong ISR **< `min.insync.replicas`** thì ghi bị từ chối với `NotEnoughReplicas`.
- `min.insync.replicas` (mặc định 1) chỉ có tác dụng khi producer dùng `acks=all`.

Cấu hình "dữ liệu quan trọng" thường dùng:

```properties
# topic
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false   # mặc định đã là false
# producer
acks=all
enable.idempotence=true
```

Hành vi với RF=3, `min.insync.replicas=2`, `acks=all`:

| Số replica còn trong ISR | Ghi | Đọc | Ghi chú |
|---|---|---|---|
| 3 | OK | OK | Bình thường |
| 2 | OK | OK | Chịu được mất **1** broker |
| 1 | **Bị từ chối** (`NotEnoughReplicas`) | Vẫn đọc được | Chọn **nhất quán hơn sẵn sàng** — dữ liệu đã ack không mất |
| 0 | Không ghi/đọc được | | Partition offline cho tới khi một replica ISR quay lại |

Vì sao không đặt `min.insync.replicas = RF` (=3)? Mất **một** broker là dừng ghi hoàn toàn.

### `acks=all` có đảm bảo không mất dữ liệu không?

**Không tuyệt đối.** Những cách vẫn mất dữ liệu:

1. ISR co về 1 replica mà `min.insync.replicas=1` → leader duy nhất chết là mất phần chưa kịp sang follower. (Vì vậy phải đặt `min.insync.replicas=2`.)
2. Bật `unclean.leader.election.enable=true`: cho phép replica **ngoài ISR** (thiếu dữ liệu) lên làm leader khi ISR chết hết → đổi **tính nhất quán lấy tính sẵn sàng**. Mặc định tắt; chỉ cân nhắc với dữ liệu chấp nhận mất (log, metrics).
3. **Mất đồng thời tất cả replica trong ISR** trước khi OS kịp flush từ page cache xuống đĩa (ví dụ cả ba replica cùng một rack/AZ mất điện).
4. Bug phía client: không xử lý lỗi `send()`, hoặc consumer commit trước khi xử lý.

### Vì sao Kafka không `fsync` mỗi message

Mặc định Kafka **không ép fsync**: ghi vào page cache của OS, OS flush nền. `fsync` mỗi lần ghi chậm đi vài bậc độ lớn. Kafka đặt cược vào **replication**: dữ liệu nằm trong RAM của nhiều broker (khác rack/AZ) khó mất cùng lúc hơn là một đĩa hỏng. Khi một broker crash rồi chạy lại, nó kiểm tra phần log cuối và phải **đồng bộ lại với leader** trước khi vào lại ISR.

### Rack / AZ awareness

Đặt `broker.rack` (AZ) cho từng broker để Kafka **rải các replica của một partition ra nhiều rack**. Với RF=3 trên 3 AZ + `min.insync.replicas=2` → mất cả một AZ vẫn ghi được. Cluster chỉ có 2 AZ thì không thể vừa chịu mất 1 AZ vừa giữ được quorum cho controller.

### Chuyện gì xảy ra khi broker chết

1. Controller phát hiện broker mất (hết heartbeat, mặc định `broker.session.timeout.ms` = 9 s).
2. Với mỗi partition mà broker đó là leader: bầu leader mới trong ISR.
3. Producer/consumer nhận lỗi `NotLeaderOrFollower`, **refresh metadata** và gửi lại tới leader mới (trong giới hạn `delivery.timeout.ms`).
4. Khi broker quay lại: làm follower, đồng bộ lại, vào ISR; **preferred leader election** (mặc định tự động) trả leader về replica ưu tiên để cân tải.

Từ 4.1, cluster mới bật **Eligible Leader Replicas (ELR)** mặc định: giúp chọn leader an toàn hơn trong các trường hợp biên khi ISR nhỏ hơn `min.insync.replicas`. Ở mức phỏng vấn mid/senior chỉ cần biết nó tồn tại và nằm trong nhóm cải tiến độ bền gần đây.

### KRaft — control plane (không còn ZooKeeper)

- Từ **Kafka 4.0, ZooKeeper bị gỡ hoàn toàn**; metadata của cluster (topic, partition, leader, config…) nằm trong một log nội bộ do một nhóm **controller** (quorum) nhân bản bằng giao thức Raft.
- Quorum thường **3 hoặc 5** controller (cần đa số sống: 3 chịu mất 1, 5 chịu mất 2). Chạy số chẵn không có lợi.
- Một controller là **active**, các controller còn lại là standby giữ sẵn metadata trong RAM → failover controller nhanh; broker **đọc** metadata từ controller thay vì bị đẩy.
- Có thể chạy **combined** (broker + controller trên cùng process, hợp cho dev/nhỏ) hoặc **tách riêng controller** (thường chọn cho production).
- Cluster còn dùng ZooKeeper **phải migrate sang KRaft trước** khi nâng lên 4.x (nâng qua 3.9 rồi migrate).

### Lỗi hay gặp

- Để `default.replication.factor=1` rồi để broker auto-create topic → topic production không có dự phòng.
- RF=3 nhưng cả 3 replica nằm cùng AZ.
- Đặt `min.insync.replicas=1` rồi tin rằng `acks=all` là "không bao giờ mất".
- Bật unclean leader election "cho chắc chắn hoạt động" mà không hiểu hậu quả mất dữ liệu.

---

## Delivery semantics, exactly-once & idempotency

### Ba mức đảm bảo

| Mức | Nghĩa | Xảy ra khi |
|---|---|---|
| **At-most-once** | Tối đa một lần — có thể **mất**, không trùng | Producer `acks=0` / không retry; hoặc consumer **commit offset trước khi xử lý** |
| **At-least-once** | Ít nhất một lần — không mất, có thể **trùng** | Producer `acks=all` + retry; consumer **xử lý xong rồi mới commit** |
| **Exactly-once** | Ảnh hưởng chỉ xảy ra một lần | Cần phối hợp nhiều thứ (xem dưới) |

Mặc định thực dụng: **at-least-once** + làm cho phía xử lý **idempotent**. Vì sao luôn có cửa sổ trùng: "xử lý xong" và "commit offset" là hai việc riêng — crash giữa hai việc đó thì lần sau xử lý lại.

### Exactly-once của Kafka — phạm vi chính xác

Kafka có exactly-once cho luồng **đọc từ Kafka → xử lý → ghi lại vào Kafka** (ví dụ Kafka Streams). Ba mảnh ghép:

1. **Idempotent producer** — retry không tạo bản trùng (PID + sequence number theo partition).
2. **Transactions** — ghi vào **nhiều partition** *và* commit **offset của consumer** trong **một transaction nguyên tử**: hoặc tất cả cùng hiện ra, hoặc không cái nào.
3. Consumer phía sau đọc bằng `isolation.level=read_committed` → chỉ thấy dữ liệu của transaction đã commit.

```java
producer.initTransactions();            // transactional.id cố định cho mỗi instance
while (true) {
  var records = consumer.poll(Duration.ofMillis(500));
  producer.beginTransaction();
  try {
    for (var r : records) producer.send(transform(r));
    producer.sendOffsetsToTransaction(offsetsOf(records), consumer.groupMetadata());
    producer.commitTransaction();
  } catch (Exception e) {
    producer.abortTransaction();
  }
}
```

Cơ chế cần nhớ:

- **`transactional.id`** cho phép Kafka nhận ra "cùng một producer logic" qua các lần restart. Mỗi lần `initTransactions()` tăng **epoch** → producer cũ ("zombie") bị **fence**, không ghi được nữa.
- Một **transaction coordinator** trên broker ghi trạng thái vào topic nội bộ `__transaction_state`; khi commit/abort, nó ghi **marker** vào mọi partition tham gia.
- Transaction đang mở **chặn** consumer `read_committed` ở partition đó (consumer chỉ đọc tới *LSO* — vị trí transaction mở đầu tiên) → đừng để transaction mở lâu; mặc định tự abort sau `transaction.timeout.ms` = 60 s.
- Với Kafka Streams chỉ cần `processing.guarantee=exactly_once_v2`. Kafka 4.0 cải tiến giao thức transaction phía server (cần finalize `transaction.version=2` khi nâng cấp).

#### Exactly-once KHÔNG bao phủ gì?

**Mọi side-effect ngoài Kafka**: ghi DB, gọi HTTP, gửi email/SMS, trừ tiền. Transaction của Kafka không bao gồm các hệ thống đó. Trả lời "Kafka có exactly-once thật không?" cho đúng: *"Có, trong phạm vi Kafka-to-Kafka. End-to-end phải dùng at-least-once cộng idempotency ở biên."*

### Idempotent consumer — cách làm "effectively-once" với DB

Cho mỗi event một **id bất biến** (`eventId`/`paymentId`) và ghi nhận "đã xử lý" **trong cùng DB transaction** với side-effect:

```sql
BEGIN;
INSERT INTO processed_events(event_id) VALUES (:id);   -- UNIQUE(event_id): trùng thì lỗi → bỏ qua
-- ... side-effect nghiệp vụ trong cùng transaction ...
COMMIT;   -- sau đó mới commit offset Kafka
```

Biến thể: **upsert theo khoá tự nhiên**, hoặc **lưu luôn offset trong DB** cùng transaction rồi `seek()` về offset đó khi khởi động. Gọi API bên ngoài thì gửi kèm `Idempotency-Key`. Bảng dedupe cần TTL **dài hơn** khoảng thời gian có thể bị giao lại.

### Outbox pattern — giải bài toán dual-write

Vấn đề: service vừa **ghi DB** vừa **gửi event Kafka** — hai hệ thống khác nhau, không có transaction chung. Ghi DB xong crash trước khi gửi → mất event; gửi xong DB lỗi → có event "ma".

Cách giải: trong **một DB transaction**, ghi dữ liệu nghiệp vụ **và** một dòng vào bảng `outbox`. Một tiến trình riêng đọc bảng outbox rồi đẩy lên Kafka — thường bằng **CDC** (ví dụ **Debezium**, có sẵn Outbox Event Router) đọc log của DB.

- Kết quả là **at-least-once** (relay có thể gửi lặp sau restart) ⇒ consumer vẫn cần **idempotent**.
- Thứ tự theo key/aggregate giữ được nếu thiết kế key đúng; không có thứ tự toàn cục.
- Đổi lại: thêm một bảng, một relay, và độ trễ nhỏ.

### Lỗi hay gặp

- Nghĩ bật `enable.idempotence` hoặc EOS là hết trùng ở mọi nơi.
- Dedupe bằng cache trong bộ nhớ (mất khi restart/rebalance).
- Gửi event Kafka **trước khi** commit DB (consumer thấy event của dữ liệu chưa tồn tại).
- Mở transaction Kafka quá lâu, kéo consumer `read_committed` bị đứng.
- Đổi sang at-most-once để "hết trùng" — đổi lỗi trùng thành lỗi mất.

---

## Hệ sinh thái & những thay đổi của Kafka 4.x

### Schema & serialization

Kafka chỉ lưu **byte**. "Hợp đồng dữ liệu" nằm ở tầng schema (Avro / Protobuf / JSON Schema) cùng **Schema Registry** (của Confluent — không thuộc Apache Kafka core).

- Serializer ghi vào message: *magic byte + schema ID (4 byte) + payload*; consumer đọc schema ID, lấy schema từ registry để giải mã.
- Chế độ tương thích (mặc định **BACKWARD**):
  - `BACKWARD`: consumer dùng schema **mới** đọc được dữ liệu ghi bằng schema **cũ** → nâng cấp **consumer trước**.
  - `FORWARD`: consumer dùng schema **cũ** đọc được dữ liệu schema **mới** → nâng cấp producer trước.
  - `FULL`: cả hai. Hậu tố `_TRANSITIVE`: kiểm tra với **mọi** phiên bản cũ, không chỉ bản liền trước.
- Quy tắc tiến hoá an toàn: **thêm field có default**; đừng đổi kiểu/nghĩa field.
- Payload lớn (mặc định ~1 MiB/message): dùng **claim-check** — lưu file ở S3, event chỉ mang tham chiếu — thay vì tăng `max.message.bytes`.

### Kafka Connect

Framework chạy **connector** đưa dữ liệu vào/ra Kafka không cần tự viết client: **source** (hệ thống ngoài → Kafka, ví dụ Debezium CDC) và **sink** (Kafka → Elasticsearch/S3/DB…).

- Chạy **distributed mode** để scale và chịu lỗi; trạng thái cấu hình/offset/status nằm trong 3 topic nội bộ (phải replicated, compacted).
- Đơn vị song song: **task** (`tasks.max`); **SMT** để biến đổi từng record.
- **Xử lý lỗi** (sink): mặc định **fail fast**. Có thể bật `errors.tolerance=all` + `errors.deadletterqueue.topic.name` để đẩy record lỗi sang **DLQ**. Nguy cơ: `tolerance=all` mà không giám sát DLQ → **âm thầm bỏ dữ liệu**.
- Exactly-once: sink từ 0.11, source từ 3.3 — **phụ thuộc từng connector**.

### Kafka Streams

Thư viện Java (không phải cluster riêng) để xử lý stream: đọc topic → biến đổi / aggregate / join → ghi topic.

- **Mức song song tối đa = số partition của topic đầu vào** (mỗi partition ứng với một task).
- Stateful (aggregation, join): state lưu ở **state store cục bộ**, được sao lưu lên **changelog topic**; instance khác lên thay thì **replay changelog** để dựng lại state → restore chậm nếu state lớn → dùng **standby replicas** (`num.standby.replicas`) và static membership.
- `KStream` = luồng event; `KTable` = bảng (changelog, cùng key là upsert, `null` là xoá); `GlobalKTable` = bảng **được nạp đầy đủ vào mỗi instance** nên join KStream–GlobalKTable **không cần co-partitioning**, nhưng tốn bộ nhớ → chỉ hợp bảng tham chiếu nhỏ.
- Exactly-once: `processing.guarantee=exactly_once_v2`.

*Ngoài Apache Kafka:* **ksqlDB** (lớp SQL của Confluent trên Kafka) và **Cruise Control** (LinkedIn, tự động cân bằng tải cluster) — chỉ cần biết chúng tồn tại và làm gì.

### MirrorMaker 2 & multi-region

MM2 (xây trên Kafka Connect) sao chép topic, config, consumer group offset giữa các cluster. MirrorMaker 1 đã **bị gỡ ở 4.0**.

- Topic ở cluster đích có **tiền tố tên cluster nguồn** (`primary.orders`) để tránh hai cluster ghi chung topic và tránh vòng lặp.
- Sao chép **bất đồng bộ ⇒ RPO > 0** (mất phần chưa kịp sao chép khi cả region sập).
- Offset ở đích **khác** offset nguồn → MM2 ghi **checkpoint** để dịch offset khi failover; luôn thiết kế consumer idempotent vì có thể xử lý lại một đoạn.

| Mô hình | Ưu | Nhược |
|---|---|---|
| Một cluster nhiều AZ | Đồng bộ, RPO=0 trong region | Không chịu mất cả region |
| Active/passive (MM2) | Chịu mất region | RPO > 0, phải diễn tập failover và offset |
| Active/active (MM2 hai chiều) | Latency cục bộ | Xung đột dữ liệu, key/idempotency khó |
| Stretch cluster nhiều region | RPO=0 | Latency cross-region ảnh hưởng `acks=all`, rủi ro phân vùng mạng |

### Security & quota (ở mức đủ phỏng vấn)

- **TLS** mã hoá đường truyền (và có thể xác thực client bằng certificate); nhớ là TLS làm mất zero-copy.
- **SASL**: `PLAIN` (chỉ dùng với TLS), `SCRAM`, `OAUTHBEARER` (tích hợp IdP), `GSSAPI/Kerberos`. Listener dùng giao thức `SASL_SSL` hoặc `SASL_PLAINTEXT`.
- **ACL**: tài nguyên không có ACL khớp thì **bị từ chối** (trừ super user); đừng bật `allow.everyone.if.no.acl.found=true` ở production. Nhớ cấp ACL cho **consumer group**, không chỉ topic.
- **Quota** (byte rate, request rate) theo user/client-id: broker **làm chậm** client vượt quota bằng cách trì hoãn response, không trả lỗi → client thấy latency tăng. Quota áp **theo từng broker**.

### Client Go (hay được hỏi nếu stack là Go)

| Thư viện | Bản chất | Lưu ý |
|---|---|---|
| `confluent-kafka-go` | Wrapper (cgo) quanh **librdkafka** (C) | Cần toolchain cgo; thư viện C hỗ trợ ≠ binding Go đã phơi ra API — kiểm tra từng API |
| `franz-go` | **Pure Go**, README nêu hỗ trợ transactions/EOS, cooperative-sticky, KIP-848 | Không cần cgo |
| `segmentio/kafka-go` | Pure Go, API `Reader`/`Writer` đơn giản | `ReadMessage` với consumer group tự commit offset — dễ commit trước khi xử lý xong |
| `IBM/sarama` | Pure Go (trước thuộc Shopify) | Tính năng EOS/KIP-848 và tình trạng bảo trì: tự kiểm tra |

Điểm cần nhớ khi dùng Go: **đừng "goroutine cho mỗi message"** trong một partition (mất thứ tự); commit **sau** khi xử lý; shutdown êm (rời group); kiểm tra thư viện bạn dùng có hỗ trợ idempotence/transactions/KIP-848 hay chưa thay vì giả định giống client Java.

### Kafka 4.x — những thay đổi nên biết

| Thay đổi | Từ | Vì sao hay bị hỏi |
|---|---|---|
| **Bỏ ZooKeeper**, chỉ còn KRaft | 4.0 | "Metadata và bầu controller lưu ở đâu?" |
| Giao thức rebalance mới (KIP-848) GA; client bật bằng `group.protocol=consumer` | 4.0 | Rebalance storm, "stop-the-world" |
| `linger.ms` mặc định 0 → 5 ms; bỏ MirrorMaker 1; client phải ≥ 2.1 để nâng broker lên 4.0 | 4.0 | Câu hỏi về default và nâng cấp |
| ELR (Eligible Leader Replicas) mặc định trên cluster mới | 4.1 | Độ bền khi ISR nhỏ |
| **Share groups** ("Queues for Kafka") production-ready | 4.2 | Kafka vs RabbitMQ/SQS |
| DLQ cho share groups | 4.4 | Retry/DLQ gốc trong Kafka |
| Tiered storage GA | 3.9 | Retention dài, chi phí |

#### Share groups — "Kafka làm queue"

Khác consumer group: **nhiều consumer có thể cùng ăn record của một partition**, nên số consumer **vượt được** số partition; ack **từng record** (accept / release / reject); mỗi record được giao với một **lock** (mặc định 30 s, hết hạn mà chưa ack thì giao lại → có thể trùng), và có **delivery count** (giới hạn mặc định 5) chống poison message; 4.4 có DLQ gốc. Đổi lại: **không còn thứ tự theo partition**.

#### Nâng cấp lên 4.x — những điều nhớ

- ZooKeeper cluster **phải migrate sang KRaft trước**. Từ 4.0, client và broker phải ≥ 2.1.
- Nâng broker từng cái (rolling) rồi mới **finalize** feature/metadata version (`kafka-features.sh`); sau khi finalize có thể không hạ cấp được → quan sát ổn định rồi hãy finalize.
- Đổi từng thứ một (nâng broker ≠ bật protocol consumer mới ≠ đổi config producer) để biết nguyên nhân khi có lỗi.

---

## Vận hành & kịch bản production

### Chọn số partition

- Đo thông lượng **một partition** cho produce (`p`) và consume (`c`), mục tiêu cả topic là `t` → cần **ít nhất `max(t/p, t/c)`** partition. Rồi tính theo **mức song song consumer mong muốn** và chừa dư địa tăng trưởng.
- Nhiều partition hơn → song song hơn, nhưng cũng nhiều file handle hơn, failover/recovery lâu hơn, thêm overhead replication và bộ nhớ phía client. Đừng đặt 10 000 partition "cho chắc".
- **Không giảm được** số partition; tăng thì **remap key** (xem phần Nền tảng) → với topic phụ thuộc thứ tự, tạo topic mới + migrate thay vì tăng.

### Ước lượng dung lượng (cách tính, số là ví dụ)

Ví dụ: ingress 50 MB/s, RF=3, retention 3 ngày, 2 consumer group.

- **Lưu trữ** ≈ `ingress × thời gian retention × RF` = `50 MB/s × 86 400 × 3 × 3 ≈ 39 TB` (+20–30% dư địa).
- **Mạng replication** (broker → broker) ≈ `ingress × (RF − 1)` = 100 MB/s.
- **Egress cho consumer** ≈ `ingress × số group đọc hết` = 100 MB/s.
- Luôn kiểm tra dư địa **khi mất một broker** (tải dồn lên các broker còn lại) và **benchmark thật** bằng `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh`; nén cho hệ số khác nhau tuỳ dữ liệu — đừng tin số lý thuyết.
- Chi phí cross-AZ: cho consumer đọc từ **follower gần nhất** (`client.rack`, follower fetching) để giảm traffic liên AZ; giảm chi phí lưu trữ bằng **tiered storage**.

### Metrics cần theo dõi

| Metric | Ý nghĩa | Kỳ vọng |
|---|---|---|
| `UnderReplicatedPartitions` | Partition thiếu replica trong ISR | **0** |
| `UnderMinIsrPartitionCount` | Partition có ISR < `min.insync.replicas` → **không ghi được** với `acks=all` | **0** |
| `OfflinePartitionsCount` | Partition không có leader | **0** |
| `ActiveControllerCount` | Tổng toàn cluster | đúng **1** |
| `IsrShrinksPerSec` / `IsrExpandsPerSec` | ISR co/giãn liên tục = follower chập chờn | thấp, ổn định |
| `RequestHandlerAvgIdlePercent`, `NetworkProcessorAvgIdlePercent` | Thread broker còn rảnh bao nhiêu | tài liệu: lý tưởng **> 0.3** |
| Consumer `records-lag-max` hoặc lag theo group | Consumer chậm so với producer | không tăng liên tục |
| `rebalance-latency-*` (consumer) | Sức khoẻ rebalance | |

**Nguyên tắc cảnh báo:** page theo *triệu chứng người dùng thấy* (lag vượt SLA, `UnderMinIsr > 0`, `OfflinePartitions > 0`, controller ≠ 1), còn metric nội bộ (idle%, ISR shrink) dùng để **chẩn đoán**. Lệnh hữu ích: `kafka-topics.sh --describe` (Leader/Replicas/Isr), `kafka-consumer-groups.sh --describe --group G` (CURRENT-OFFSET/LOG-END-OFFSET/LAG), `kafka-leader-election.sh`, `kafka-reassign-partitions.sh` (có `--throttle` để giới hạn băng thông di chuyển dữ liệu).

---

## Kịch bản production: 8 tình huống hay gặp

### 1. Message bị mất / không biết có mất không

**Nguyên nhân thường gặp:** `acks=0/1`; ISR co về 1 với `min.insync.replicas=1`; producer **không kiểm tra callback**; consumer **commit trước khi xử lý**; unclean leader election; consumer lag vượt retention nên dữ liệu bị xoá trước khi đọc; group mới với `auto.offset.reset=latest` bỏ qua dữ liệu có sẵn.

**Chẩn đoán:** `kafka-topics.sh --describe` (RF/ISR), kiểm tra config hiệu lực của topic, log callback producer, `kafka-consumer-groups.sh --describe`, so lag với retention.

**Khắc phục & thiết kế:** RF=3, `min.insync.replicas=2`, `acks=all`, idempotence bật, tắt auto-commit và commit **sau** xử lý, luôn log/đếm lỗi trong callback, cảnh báo `UnderMinIsrPartitionCount > 0` và lag so với retention.

### 2. Thứ tự bị đảo / partition nóng

**Nguyên nhân:** chỉ có thứ tự trong partition mà key lại khác nhau cho cùng một thực thể; retry khi `max.in.flight > 1` mà không idempotence; **tăng số partition** làm remap key; consumer xử lý song song trong cùng một partition; **hot key** (một tenant chiếm phần lớn traffic).

**Khắc phục:** key = **thực thể cần thứ tự** (orderId, accountId); bật idempotence; song song **giữa** các key/partition, tuần tự **trong** một key; hot key thì tách tenant lớn sang topic riêng hoặc "salting" (đánh đổi: mất thứ tự giữa các salt). Muốn song song cao mà không cần thứ tự → cân nhắc share group.

### 3. Rebalance storm

**Triệu chứng:** log liên tục revoke/assign, lag tăng theo đợt, `CommitFailedException`.

**Nguyên nhân (theo xác suất):** xử lý một batch vượt `max.poll.interval.ms`; GC/stall vượt `session.timeout.ms`; **rolling deploy** với giao thức eager; autoscaling co giãn liên tục; mạng chập chờn.

**Khắc phục tức thời:** giảm `max.poll.records`, tăng `max.poll.interval.ms`, tạm dừng autoscale. **Phòng ngừa:** graceful shutdown, `CooperativeStickyAssignor` hoặc `group.protocol=consumer`, **static membership** (`group.instance.id`), deploy chậm (`maxUnavailable` nhỏ), tách xử lý nặng khỏi thread poll (dùng `pause()`/`resume()`).

### 4. Retry & Dead-Letter Queue

Phân loại lỗi trước: **tạm thời** (timeout, 5xx) → retry có backoff; **vĩnh viễn** (payload sai, validation, deserialize lỗi — *poison message*) → thẳng DLQ, đừng retry; không phân loại được → retry hữu hạn rồi DLQ.

| Cách | Giữ thứ tự? | Rủi ro |
|---|---|---|
| Retry tại chỗ (không commit cho tới khi xong) | **Có** | Một message hỏng chặn cả partition; dễ vượt `max.poll.interval.ms` |
| Retry topic (`orders.retry.1m`, `.10m`) rồi DLQ | **Không** | Cần thiết kế delay, giới hạn số lần, chống vòng lặp |
| DLQ topic sau N lần thất bại | Không | DLQ không ai nhìn = mất dữ liệu có hệ thống |
| Connect sink DLQ (`errors.tolerance=all` + `errors.deadletterqueue.topic.name`) | — | Âm thầm bỏ dữ liệu nếu không giám sát |
| Share group (4.4): record bị reject hoặc quá delivery count → DLQ | Không áp dụng | Cần cấu hình tương ứng |

**DLQ tốt:** header chứa lý do lỗi + topic/partition/offset gốc + số lần thử; **alert khi có message mới**; có công cụ **redrive** (đẩy lại sau khi sửa); cùng RF/min ISR với topic gốc.

### 5. Duplicate message & idempotency

**Trùng đến từ đâu:** producer retry (khi không idempotent hoặc producer restart); consumer xử lý xong chưa kịp commit rồi crash/rebalance; outbox relay gửi lặp; MM2 hai chiều; share group hết lock trước khi ack.

**Cách xử lý:** idempotence ở producer; **idempotent consumer** (bảng `processed_events` với `UNIQUE(event_id)` trong cùng DB transaction, hoặc upsert theo khoá tự nhiên); gửi `Idempotency-Key` khi gọi API ngoài; mỗi event có `event_id` bất biến. Chẩn đoán: so `topic/partition/offset` của hai lần xử lý — **cùng offset** → lỗi phía consumer (commit/rebalance); **khác offset, cùng business id** → trùng ở producer/nguồn.

### 6. Broker / AZ chết

- Thiết kế trước: RF=3 trải 3 AZ (`broker.rack`), `min.insync.replicas=2`, `acks=all`, controller quorum 3–5 node khác AZ.
- Khi broker chết: leader mới bầu từ ISR; client tự refresh metadata và retry. Mất **1 AZ** → vẫn ghi được; mất **2/3 replica** → ghi bị từ chối (`NotEnoughReplicas`), đọc vẫn được.
- Phản ứng: xem `UnderReplicatedPartitions`, `OfflinePartitionsCount`, `UnderMinIsrPartitionCount`; **tránh vội bật unclean election**; khi broker về, chờ ISR đầy rồi cân lại leader; dùng throttle khi replicate lại để không bão hoà mạng/đĩa.
- Diễn tập định kỳ (kill broker, cắt mạng một AZ) và đo thời gian phục hồi.

### 7. Throughput không lên / lag không giảm

Tìm nút cổ chai theo tầng: **producer** (`linger.ms`/`batch.size`, nén, `buffer.memory` hết?) → **broker** (idle% của handler/network, đĩa, page cache, TLS, RF) → **consumer** (handler chậm, `max.poll.records`, số partition). Consumer nhiều hơn partition thì thừa. Thêm broker **không tự dời partition cũ** → cần reassign (có throttle). "Thêm partition cho nhanh" mà nút cổ chai là xử lý của consumer thì vô ích.

### 8. Monitoring & troubleshooting — quy trình nhanh

1. **Phạm vi:** một topic/group hay cả cluster?
2. **Control plane:** controller, `OfflinePartitionsCount`.
3. **Replication:** ISR, URP, min-ISR.
4. **Tải:** idle%, request latency, đĩa/mạng.
5. **Client:** lỗi producer, rebalance, lag, thời gian xử lý.

Sau sự cố viết postmortem: mốc thời gian, thay đổi gần nhất (deploy/config/scale), RF/min-ISR/acks lúc đó, có mất dữ liệu đã commit không, biện pháp ngăn tái diễn.

### Pattern kiến trúc hay gặp & anti-pattern

| Pattern | Lưu ý với Kafka |
|---|---|
| Event-driven microservices | Mỗi service một consumer group; replay nhờ log được giữ lại |
| Transactional outbox + CDC | At-least-once → consumer idempotent |
| Event sourcing / CQRS | Compaction **không** phải lịch sử đầy đủ; cần retention dài hoặc tiered storage |
| Saga | Mỗi bước idempotent; có event bù trừ |
| Claim-check | Payload lớn lưu ngoài, event mang tham chiếu |

**Anti-pattern:** dùng Kafka như database truy vấn; request/reply đồng bộ trên đường nóng; payload khổng lồ; quá nhiều partition/topic; consumer không idempotent; không giám sát DLQ; nhiều ứng dụng không liên quan chung một consumer group.

---

## Câu hỏi phỏng vấn — Level 1: Fundamental

Mỗi câu có: **Trả lời mẫu** (nói được trong 1–2 phút), **Cơ chế** (để tự giải thích khi bị hỏi sâu), **Hay hỏi tiếp**, **Sai thường gặp**. Hãy **tự trả lời thành tiếng trước khi đọc đáp án**.

### F1. Kafka là gì? Khác message queue truyền thống ở điểm nào?

**Trả lời mẫu:** Kafka là nền tảng event streaming xây trên **log phân tán, append-only, giữ lại theo retention**. Message không bị xoá khi đã đọc; consumer tự giữ vị trí đọc (offset) nên có thể **replay**, và nhiều consumer group đọc độc lập cùng dữ liệu. Queue truyền thống thì broker theo dõi trạng thái từng message và xoá sau khi ack.

**Cơ chế:** vị trí của consumer chỉ là **một số nguyên mỗi partition** nên ack rất rẻ và tua lại rất dễ. Từ 4.2 có *share groups* cho kiểu dùng giống queue.

**Hay hỏi tiếp:** Khi nào không nên dùng Kafka? (task queue đơn giản, request/reply đồng bộ, cần routing phức tạp). Share groups thay đổi bức tranh thế nào?

**Sai thường gặp:** "Kafka là queue nhanh hơn RabbitMQ"; "message bị xoá khi consumer đọc xong"; "Kafka là database".

### F2. Topic, partition, offset là gì? Offset có duy nhất trên toàn topic không?

**Trả lời mẫu:** Topic là luồng logic; partition là một log có thứ tự và là đơn vị song song; offset là số thứ tự trong partition. Offset **chỉ duy nhất trong một partition**; định danh một record là `(topic, partition, offset)`.

**Cơ chế:** mỗi partition là một thư mục gồm các segment; offset là bộ đếm theo partition. Sau compaction, offset vẫn giữ nguyên (có thể có "lỗ hổng").

**Hay hỏi tiếp:** Record gồm những gì? (key, value, headers, timestamp).

**Sai thường gặp:** "Offset duy nhất toàn topic".

### F3. Kafka đảm bảo thứ tự thế nào? Làm sao mọi event của một user được xử lý theo thứ tự?

**Trả lời mẫu:** Thứ tự **chỉ trong từng partition**. Dùng `key = userId` → hash tới cùng partition → consumer thấy đúng thứ tự gửi. Để giữ thứ tự khi retry: bật idempotence (mặc định).

**Cơ chế:** producer chọn partition bằng `hash(key) mod N`; một partition chỉ do một consumer trong group xử lý.

**Hay hỏi tiếp:** Tăng partition thì sao? (remap key → mất thứ tự giữa trước/sau). Retry với `max.in.flight=5` có đảo không? (không, nếu idempotence). Xử lý song song trong một partition? (mất thứ tự ở tầng ứng dụng).

**Sai thường gặp:** "Kafka đảm bảo thứ tự toàn cục"; "key giúp tăng throughput".

### F4. Producer gửi message như thế nào? `acks` là gì?

**Trả lời mẫu:** `send()` bất đồng bộ: serialize → chọn partition → vào buffer theo batch → thread nền gửi tới **leader**. `acks=0` không chờ; `1` chờ leader ghi; `all` chờ **mọi replica trong ISR**. Mặc định hiện nay là `acks=all` và idempotence bật.

**Hay hỏi tiếp:** `linger.ms`, `batch.size` làm gì? (gom batch: throughput ↑, latency ↑; `linger.ms` mặc định 5 ms từ 4.0). `send()` lỗi thì làm gì? (xử lý callback, đừng re-send mù). `acks=all` có đủ để không mất dữ liệu không? (xem câu A1).

**Sai thường gặp:** "`acks=all` nghĩa là ghi ra đĩa trên mọi replica"; "`send()` là đồng bộ".

### F5. Consumer group là gì? Số consumer nhiều hơn số partition thì sao?

**Trả lời mẫu:** Các consumer cùng `group.id` chia nhau partition; **mỗi partition chỉ thuộc một consumer** trong group tại một thời điểm. Consumer thừa thì rảnh. Nhiều group độc lập đọc cùng topic.

**Hay hỏi tiếp:** Consumer đã bằng số partition mà vẫn chậm thì scale thế nào? (tối ưu handler; tăng partition + chấp nhận remap key; share group).

**Sai thường gặp:** "Thêm consumer luôn tăng throughput".

### F6. Offset lưu ở đâu? Commit là gì? Auto-commit có rủi ro gì?

**Trả lời mẫu:** Lưu trong topic nội bộ `__consumer_offsets`. Offset đã commit là chỗ consumer **bắt đầu đọc lại** nếu restart. Auto-commit (bật mặc định, mỗi 5 s) chỉ an toàn khi xử lý xong batch trước lần `poll` kế tiếp; nếu xử lý bất đồng bộ thì có thể **mất message**. Khuyến nghị tắt auto-commit, commit **sau khi xử lý**.

**Hay hỏi tiếp:** `commitSync` vs `commitAsync`? `auto.offset.reset` làm gì? (chỉ khi chưa có offset đã commit). Offset hết hạn khi nào? (`offsets.retention.minutes`, 7 ngày, khi group không hoạt động).

**Sai thường gặp:** "Offset lưu ở ZooKeeper" (đã cũ); "commit nghĩa là đã xử lý xong".

### F7. Replication factor, leader, follower, ISR là gì?

**Trả lời mẫu:** Mỗi partition có RF bản; một **leader** nhận ghi/đọc, **follower** kéo dữ liệu từ leader. **ISR** là tập replica còn sống và bắt kịp (trong `replica.lag.time.max.ms`). Message "committed" khi mọi replica trong ISR đã có; consumer chỉ đọc được dữ liệu committed.

**Hay hỏi tiếp:** Leader chết thì sao? (bầu leader mới từ ISR). ISR co về 1 thì sao? (xem F13).

**Sai thường gặp:** "Follower được leader đẩy dữ liệu"; "ISR là replica đã nhận message cụ thể đó".

### F8. Vì sao Kafka nhanh?

**Trả lời mẫu:** I/O tuần tự; dựa vào page cache của OS; batching; nén theo batch; zero-copy `sendfile`. Thừa nhận: bật TLS mất zero-copy.

**Hay hỏi tiếp:** Zero-copy giảm gì? (bớt copy qua user space). Điều gì làm Kafka chậm? (TLS, nén tốn CPU, quá nhiều partition, đĩa chậm, GC).

**Sai thường gặp:** "Vì lưu trên RAM".

### F9. Retention và log compaction khác nhau thế nào?

**Trả lời mẫu:** Retention (`delete`) xoá segment cũ theo thời gian/kích thước. Compaction (`compact`) giữ **ít nhất bản mới nhất của mỗi key** — dùng cho changelog/state; xoá key bằng tombstone (value `null`).

**Hay hỏi tiếp:** Compaction có đảm bảo mỗi key chỉ một record? (không — phần đầu log chưa compact). Active segment có bị compact/xoá không? (không).

**Sai thường gặp:** "Compaction xoá message cũ ngay lập tức".

### F10. At-most-once, at-least-once, exactly-once là gì? Kafka mặc định là gì?

**Trả lời mẫu:** Mặc định thực dụng là **at-least-once** (producer `acks=all` + retry, consumer xử lý rồi commit). Exactly-once trong Kafka dùng idempotent producer + transactions + `read_committed`, và chỉ trong phạm vi Kafka-to-Kafka; end-to-end cần idempotent consumer.

**Hay hỏi tiếp:** "Exactly-once có thật không?" (câu A3). Idempotent producer chống gì? (câu A2).

**Sai thường gặp:** "Kafka exactly-once mặc định"; "idempotence = exactly-once end-to-end".

### F11. Rebalance là gì? Khi nào xảy ra?

**Trả lời mẫu:** Chia lại partition giữa các consumer của group. Xảy ra khi consumer vào/ra/chết (quá `session.timeout.ms` hoặc `max.poll.interval.ms`), đổi subscription, đổi số partition. Eager rebalance dừng cả group; cooperative và giao thức mới giảm gián đoạn; static membership tránh rebalance khi restart.

**Hay hỏi tiếp:** Giảm rebalance thế nào? `max.poll.interval.ms` khác `session.timeout.ms` ra sao? (câu A4).

**Sai thường gặp:** "Rebalance chỉ xảy ra khi thêm consumer".

### F12. ZooKeeper vs KRaft?

**Trả lời mẫu:** Trước đây metadata và bầu controller dùng ZooKeeper. **KRaft**: metadata là một log do nhóm controller nhân bản bằng Raft. Từ **4.0 chỉ còn KRaft**; cluster ZooKeeper phải migrate trước khi nâng lên 4.x.

**Hay hỏi tiếp:** 3 hay 5 controller? (cần đa số; 3 chịu mất 1, 5 chịu mất 2). Combined mode dùng production được không? (thường tách riêng controller).

**Sai thường gặp:** "Kafka 4 vẫn cần ZooKeeper".

### F13. `min.insync.replicas` làm gì? Cấu hình thế nào cho dữ liệu quan trọng?

**Trả lời mẫu:** Số replica in-sync tối thiểu (tính cả leader) để một lần ghi `acks=all` thành công; không đủ thì producer nhận `NotEnoughReplicas`. Dữ liệu quan trọng: RF=3, `min.insync.replicas=2`, `acks=all`, `unclean.leader.election.enable=false`.

**Hay hỏi tiếp:** Nếu `min.insync.replicas = RF` thì sao? (mất một broker là dừng ghi). Chỉ có tác dụng với acks nào? (`all`).

**Sai thường gặp:** "`min.insync.replicas` đảm bảo dữ liệu đã ghi đĩa".

### F14. Vì sao Kafka dùng pull thay vì push?

**Trả lời mẫu:** Với pull, consumer tự điều chỉnh tốc độ nên không bị broker làm quá tải, tụt lại rồi bắt kịp được, và có thể **batch** tối ưu (kéo mọi thứ sau vị trí hiện tại). Nhược điểm là polling khi rỗng — giải bằng long-poll (`fetch.min.bytes`, `fetch.max.wait.ms`).

**Hay hỏi tiếp:** Backpressure thể hiện ở đâu? (consumer lag).

### F15. Chọn số partition thế nào? Tăng partition sau này có vấn đề gì?

**Trả lời mẫu:** Dựa mục tiêu throughput `t` và throughput đo được mỗi partition khi produce `p`/consume `c`: cần ≥ `max(t/p, t/c)`; cộng thêm mức song song consumer mong muốn và dư địa tăng trưởng. Tăng sau này đổi `hash(key) mod N` → mất thứ tự giữa trước/sau; **không giảm được**.

**Hay hỏi tiếp:** Chi phí của quá nhiều partition? (file handle, failover/recovery lâu, overhead replication, bộ nhớ client).

**Sai thường gặp:** "Càng nhiều partition càng nhanh".

---

## Câu hỏi phỏng vấn — Level 2: Advanced technical

Người phỏng vấn level này muốn thấy bạn **giải thích được cơ chế** và nói được **trade-off**, không chỉ đọc thuộc cấu hình.

### A1. `acks=all` thì message có thể bị mất không? Khi nào?

**Trả lời mẫu:** **Có thể.** `acks=all` nghĩa là *mọi replica đang trong ISR* đã nhận — không phải mọi replica được gán, và cũng không phải "đã fsync". Các trường hợp mất: (1) ISR co về 1 và `min.insync.replicas=1` → leader duy nhất chết; (2) bật `unclean.leader.election.enable`; (3) mất đồng thời mọi replica trong ISR trước khi OS flush (ví dụ cùng một AZ mất điện); (4) lỗi phía client (không xử lý callback). Giảm rủi ro: RF=3, `min.insync.replicas=2`, `unclean=false`, rải broker qua nhiều AZ.

**Cơ chế:** tài liệu Kafka nói rõ ack từ "tất cả replica" không có nghĩa toàn bộ replica được gán đã nhận (ví dụ RF=2, một replica chết, `acks=all` vẫn thành công). Mặc định không ép fsync; độ bền dựa vào replication.

**Hay hỏi tiếp:** RF=3, `min.insync.replicas=2`, còn đúng 1 replica sống? (ghi bị từ chối, đọc vẫn được). Có nên fsync mỗi message? (đắt; thường không cần vì đã có replication).

**Sai thường gặp:** "`acks=all` đảm bảo không bao giờ mất"; "`acks=all` là fsync trên mọi replica".

### A2. Idempotent producer hoạt động thế nào? Vì sao `max.in.flight ≤ 5`?

**Trả lời mẫu:** Broker cấp **PID**; producer đánh **sequence number theo từng partition** từ 0 tăng dần. Broker chỉ nhận khi sequence đúng bằng "cuối + 1"; thấp hơn → bản trùng, bỏ qua; cao hơn → lỗi out-of-order. Broker chỉ nhớ **5 batch** gần nhất mỗi producer nên `max.in.flight ≤ 5`. Retry không làm đảo thứ tự vì client không gửi batch mới cho partition đang retry trước khi batch đó xong. Phạm vi: **một session** producer.

**Hay hỏi tiếp:** Producer restart thì sao? (PID mới → muốn dedupe xuyên restart phải dùng `transactional.id`). Idempotence yêu cầu gì? (`acks=all`, `retries>0`). Có chống được app tự gọi `send()` hai lần không? (không).

**Sai thường gặp:** "Idempotence dedupe theo nội dung message"; "chống trùng xuyên restart".

### A3. "Kafka có exactly-once thật không?" — trả lời sao cho chính xác?

**Trả lời mẫu:** Có, **trong phạm vi read-process-write giữa các topic Kafka** (Streams hoặc producer+consumer): idempotent producer + transactions (ghi nhiều partition và commit offset nguyên tử) + `read_committed`. **Không** bao phủ side-effect ngoài Kafka (DB, HTTP, email). Muốn "hiệu dụng một lần" end-to-end: at-least-once + idempotent consumer / outbox–inbox.

**Cơ chế:** `transactional.id` + epoch để fence producer "zombie"; transaction coordinator ghi marker commit/abort vào các partition; consumer `read_committed` chỉ đọc tới LSO. Transaction mở lâu sẽ chặn consumer `read_committed`; hết `transaction.timeout.ms` (60 s) thì bị abort.

**Hay hỏi tiếp:** Làm sao Kafka → Postgres đúng một lần? (bảng dedupe/upsert trong cùng DB transaction, commit offset sau). Outbox giải quyết gì? (dual-write phía producer).

**Sai thường gặp:** "Bật `enable.idempotence` là xong"; "EOS bao phủ cả database".

### A4. `session.timeout.ms`, `heartbeat.interval.ms`, `max.poll.interval.ms` khác nhau thế nào?

**Trả lời mẫu:** `session.timeout.ms` (45 s): không có heartbeat trong khoảng này → coi là chết. `heartbeat.interval.ms` (3 s): tần suất heartbeat, gửi bởi thread nền. `max.poll.interval.ms` (5 phút): thời gian tối đa giữa hai lần `poll()`; vượt quá → consumer **chủ động rời group** — chống trường hợp heartbeat vẫn chạy nhưng việc xử lý bị kẹt. Với giao thức mới (KIP-848), session/heartbeat do broker quy định.

**Hay hỏi tiếp:** Static member vượt `max.poll.interval`? Chọn giá trị thế nào? (dựa vào p99 thời gian xử lý một batch và `max.poll.records`).

**Sai thường gặp:** nhầm hai timeout; "tăng `session.timeout.ms` để xử lý được lâu hơn" (đó là việc của `max.poll.interval.ms`).

### A5. So sánh rebalance Eager, Cooperative và giao thức mới (KIP-848)

**Trả lời mẫu:** *Eager*: thu hồi hết partition, JoinGroup/SyncGroup, có barrier → cả group dừng. *Cooperative sticky*: chỉ chuyển phần cần thiết (qua hai vòng rebalance), consumer khác tiếp tục. *KIP-848* (`group.protocol=consumer`): coordinator tính assignment phía **broker**, gửi qua heartbeat, hoàn toàn incremental, không barrier. Ở 4.4: chưa hỗ trợ client-side assignor tuỳ biến, rack-aware chưa đầy đủ. Lộ trình: 5.0 đổi mặc định, 6.0 KafkaConsumer chỉ còn protocol mới.

**Hay hỏi tiếp:** Migrate thế nào? (rolling, đổi `group.protocol=consumer` ở client). Downgrade? (sau khi dùng protocol mới, cluster chỉ hạ được tới ≥ 3.4.1). Client Go có hỗ trợ không? (tuỳ thư viện — kiểm tra).

**Sai thường gặp:** "cooperative = KIP-848"; "KIP-848 mặc định bật ở client 4.x".

### A6. Log compaction hoạt động ra sao? Điều gì được đảm bảo?

**Trả lời mẫu:** Cleaner (thread nền) chọn log "bẩn" nhất, dựng bảng key → offset cuối của phần đầu log rồi viết lại segment bỏ các key có bản mới hơn. Đảm bảo: consumer bắt kịp thấy mọi message; **thứ tự và offset không đổi**; consumer đọc từ đầu thấy **ít nhất** trạng thái cuối của mỗi key; tombstone tồn tại `delete.retention.ms`. Active segment không bị compact.

**Hay hỏi tiếp:** `min.cleanable.dirty.ratio` (0.5). Consumer chậm hơn `delete.retention.ms` thì bỏ lỡ tombstone. GDPR xoá dữ liệu? (tombstone + chờ cleaner, bản backup/tiered vẫn còn; crypto-shredding là hướng khác).

**Sai thường gặp:** "Compaction đảm bảo duy nhất mỗi key"; "chạy tức thời".

### A7. ISR và unclean leader election: đánh đổi gì?

**Trả lời mẫu:** Mặc định chỉ replica trong ISR được bầu làm leader → không mất message committed. Khi **cả ISR chết**, partition offline. **Unclean election** cho phép replica ngoài ISR (thiếu dữ liệu) lên leader: partition **sống lại nhưng có thể mất message** đã được ack. Là lựa chọn giữa **availability** và **consistency**; dữ liệu quan trọng tắt, log/metrics có thể bật. ELR (mặc định cluster mới từ 4.1) là cải tiến giúp chọn leader an toàn hơn ở các trường hợp biên.

**Hay hỏi tiếp:** ISR bị co khi nào? (follower không fetch kịp trong `replica.lag.time.max.ms`). Hậu quả với producer `acks=all`? (nếu ISR < `min.insync.replicas` → từ chối ghi).

**Sai thường gặp:** "ELR cho phép mất dữ liệu"; "ISR = replica đã nhận message cụ thể".

### A8. Page cache, zero-copy và fsync: Kafka đảm bảo độ bền thế nào mà không fsync mỗi lần ghi?

**Trả lời mẫu:** Ghi vào page cache của OS; flush nền. Độ bền dựa vào **replication** (nhiều replica ở nhiều rack) + khi broker crash thì kiểm tra lại phần log cuối và đồng bộ lại với leader trước khi vào ISR. Zero-copy `sendfile` đưa dữ liệu từ page cache ra card mạng, không dùng khi bật TLS.

**Hay hỏi tiếp:** Khi nào cân nhắc `flush.messages`? (hiếm). Vì sao không cache trong heap? (nhân đôi với page cache, thêm GC).

**Sai thường gặp:** "Kafka fsync mỗi batch"; "page cache là bộ đệm trong JVM".

### A9. Đường đi trong producer: buffer, batching và các timeout

**Trả lời mẫu:** Thread ứng dụng: serialize → chọn partition → thêm vào **RecordAccumulator** (queue batch theo partition, bộ nhớ lấy từ `buffer.memory`). Thread **Sender**: lấy batch đã sẵn sàng (đầy hoặc quá `linger.ms`) theo broker → gửi. Buffer đầy → `send()` block tối đa `max.block.ms` rồi lỗi. Batch hết hạn theo `delivery.timeout.ms` (nên ≥ `linger.ms + request.timeout.ms`).

**Hay hỏi tiếp:** `linger.ms` mặc định đổi thế nào ở 4.0? (0 → 5). Partitioner mặc định? (hash key; key null thì sticky).

**Sai thường gặp:** "producer gửi từng message ngay"; "`retries` là số lần cố định" (bị chặn bởi `delivery.timeout.ms`).

### A10. Share groups khác consumer groups thế nào?

**Trả lời mẫu:** Nhiều consumer **cùng ăn record của một partition**; số consumer có thể vượt số partition; ack **từng record** (accept/release/reject); mỗi record có **lock** (30 s mặc định) — hết hạn mà chưa ack thì giao lại; **delivery count** (giới hạn 5) chống poison message; 4.4 có DLQ. Đổi lại: **không còn thứ tự theo partition**. Production-ready từ 4.2.

**Hay hỏi tiếp:** Khi nào dùng? (task queue không cần thứ tự). Lock hết hạn trước khi ack? (giao lại → có thể trùng).

**Sai thường gặp:** "Share group thay thế hoàn toàn consumer group".

### A11. Tiered storage hoạt động thế nào và có hạn chế gì?

**Trả lời mẫu:** Hai tầng local/remote; chỉ **segment đã đóng** được copy sang remote qua plugin `RemoteStorageManager`; `local.retention.*` quyết định thời gian giữ trên đĩa broker; bật ở cả broker (`remote.log.storage.system.enable`) và topic (`remote.storage.enable`). GA từ 3.9. Hạn chế: phụ thuộc plugin/object storage; đọc dữ liệu cũ từ remote có latency cao hơn; segment đang ghi vẫn nằm local.

### A12. KRaft hoạt động thế nào? Khác ZooKeeper chỗ nào?

**Trả lời mẫu:** Một nhóm controller (3/5) chạy Raft trên log metadata; leader của quorum là active controller, các controller khác là hot standby giữ metadata trong RAM; broker **đọc** metadata thay vì bị đẩy; có snapshot định kỳ. Lợi ích: bỏ một hệ thống phải vận hành, failover controller nhanh, hỗ trợ nhiều partition hơn.

**Hay hỏi tiếp:** Bao nhiêu controller? (đa số sống; số chẵn không lợi). Vì sao phải `kafka-storage format`? (khởi tạo log metadata, tránh bầu leader với log rỗng).

**Sai thường gặp:** "KRaft là Raft cho cả dữ liệu" (chỉ metadata); "controller đẩy metadata xuống broker".

---

## Câu hỏi phỏng vấn — Level 3: System design & troubleshooting

> **Khung trả lời 6 bước:** (1) làm rõ yêu cầu (mất message có chấp nhận không, thứ tự theo thực thể nào, throughput, latency) → (2) chọn **key & số partition** → (3) chọn **độ bền** (RF / `min.insync.replicas` / `acks`) → (4) chọn **ngữ nghĩa giao nhận & chống trùng** → (5) **retry / DLQ / schema / monitoring** → (6) nêu rõ **failure mode** và **con số ước lượng**.
>
> Người phỏng vấn level này chấm **cách suy luận và trade-off**, không chấm thuộc lòng config. Các con số dưới đây chỉ là **giả định minh hoạ**.

### S1. Thiết kế pipeline sự kiện đơn hàng / thanh toán

**Cách trả lời:**
1. **Làm rõ:** thanh toán không được mất; thứ tự cần theo `orderId`; số đơn/giây; ai là consumer.
2. **Topic & key:** `orders.events`, key = `orderId` → mọi event của một đơn cùng partition, giữ thứ tự theo đơn. Không tạo "một topic mỗi đơn". Chọn số partition theo mức song song consumer + dư địa (đổi sau này làm remap key).
3. **Độ bền:** RF=3, `min.insync.replicas=2`, `acks=all`, idempotence bật, `unclean=false`, rải qua ≥3 AZ. Mất 1 AZ vẫn ghi; mất 2 AZ thì từ chối ghi (chọn nhất quán hơn sẵn sàng).
4. **Tránh dual-write:** ghi DB + bảng **outbox** trong một transaction, Debezium đẩy outbox lên Kafka.
5. **Consumer:** at-least-once + **idempotent consumer** (`UNIQUE(event_id)` trong cùng DB transaction), commit offset **sau** khi xử lý; mỗi bước (payment, inventory, notification) là một consumer group riêng.
6. **Nhiều bước:** saga (choreography hoặc orchestration) với event bù trừ (`PaymentFailed` → `ReleaseInventory`).
7. **Schema:** Avro/Protobuf + Schema Registry, compatibility `BACKWARD`/`FULL`.
8. **Lỗi:** retry hữu hạn + DLQ; alert theo consumer lag và `UnderReplicatedPartitions`.
9. **Ước lượng:** 2 000 đơn/s × 1 KB × 5 event ≈ 10 MB/s ingress; RF=3 → ~20 MB/s replication nội bộ; retention 7 ngày ≈ `10 × 86 400 × 7 × 3 ≈ 18 TB`.

**Hay hỏi tiếp:** Hai event của một đơn nằm khác partition? (sai key → mất thứ tự). Merchant cực lớn gây hot key? (key phức hợp, tách topic, chấp nhận thứ tự yếu hơn ở phạm vi phụ). "Exactly-once" cho trừ kho? (idempotent consumer + unique constraint; transaction Kafka chỉ giúp Kafka→Kafka). Debezium restart thì sao? (at-least-once → consumer idempotent).

**Sai thường gặp:** `acks=1` cho thanh toán; key null "cho cân tải" rồi đòi thứ tự theo đơn; "dùng transaction Kafka là DB và Kafka nhất quán"; commit offset trước khi xử lý.

### S2. Hệ thống thông báo (email/SMS/push) với retry và DLQ

**Cách trả lời:**
1. **Yêu cầu:** có thể trễ nhưng không được thất lạc; provider ngoài hay lỗi tạm thời; trùng gây khó chịu nhưng không thảm hoạ.
2. **Pipeline:** `notifications.requests` → worker gọi provider; **at-least-once**, chống trùng bằng **idempotency key** (`notificationId`) hoặc bảng dedupe.
3. **Retry không chặn** (khi không cần thứ tự): consumer đẩy message lỗi sang **retry topic** (`.retry-1m`, `.retry-10m`) rồi **mới commit** offset gốc → partition chính không bị kẹt; hết số lần → `.dlq`. Cần thứ tự theo user → retry tại chỗ có giới hạn + backoff (hoặc `pause()` partition), chấp nhận lag.
4. **Phân loại lỗi:** tạm thời (timeout/5xx) → retry; vĩnh viễn (payload sai/4xx/lỗi deserialize) → thẳng DLQ kèm header (lý do, topic/partition/offset gốc).
5. **DLQ có owner**: dashboard, alert theo độ sâu, công cụ redrive.
6. **Kafka 4.4:** nếu là task-queue không cần thứ tự → **share group** có delivery count + DLQ gốc, thay cho retry topic tự dựng.
7. **Rate limit theo provider:** `pause()/resume()`, `max.poll.records` nhỏ; `max.poll.interval.ms` ≥ thời gian xử lý tối đa của một batch kể cả retry.

**Hay hỏi tiếp:** Poison message làm kẹt partition — phát hiện thế nào? (lag một partition tăng, log lỗi lặp cùng offset). Retry topic có giữ thứ tự không? (không). Producer DLQ thành công nhưng commit offset gốc thất bại? (có thể trùng → idempotent).

**Sai thường gặp:** `catch` rồi bỏ qua và commit (mất tin); retry vô hạn chặn partition; DLQ không có metadata; `Thread.sleep` trong poll loop vượt `max.poll.interval.ms`.

### S3. Đồng bộ dữ liệu DB → search/cache (CDC + outbox)

**Cách trả lời:**
1. **Hai cách:** CDC trực tiếp bảng nghiệp vụ (nhanh nhưng lộ schema nội bộ) hoặc **outbox** (service chủ động ghi event vào bảng outbox, CDC chỉ đọc bảng đó).
2. **Key = khoá thực thể** (`product_id`) để thay đổi cùng thực thể đến đúng thứ tự; consumer search **upsert theo id** → idempotent tự nhiên.
3. **Topic compacted** cho "trạng thái mới nhất" giúp consumer mới bootstrap nhanh; tombstone biểu diễn xoá. Cần lịch sử đầy đủ → topic `delete` retention dài.
4. **Eventual consistency:** nêu rõ SLA (ví dụ < 5 s); một key hot làm chậm vì mỗi partition tuần tự.
5. **Rủi ro:** schema DB đổi làm vỡ event → dùng Schema Registry + event có version, đừng đẩy raw row.
6. **Xoá dữ liệu (GDPR):** tombstone + compaction + `delete.retention.ms`; cleaner không tức thời.

**Hay hỏi tiếp:** Cùng một DB transaction ghi hai bảng — thứ tự giữa hai topic? (không bảo đảm xuyên topic; dùng một topic/key chung qua outbox). Debezium chết lâu thì sao? (phụ thuộc cơ chế replication slot/log của DB — kiểm tra tài liệu Debezium và DB, là rủi ro vận hành thật).

**Sai thường gặp:** "ghi DB rồi publish Kafka trong cùng hàm là đủ"; coi compaction là dedupe tức thời.

### S4. Troubleshooting: consumer lag tăng đột biến

**Cách trả lời (quy trình, không đoán):**
1. **Đo trước:** lag **theo partition** — tất cả tăng hay chỉ một? Tốc độ produce có tăng bất thường không?
2. **Chỉ một partition lag** → hot key, **poison message** kẹt, hoặc consumer giữ partition đó chậm/GC.
3. **Mọi partition lag, consumer vẫn chạy** → xử lý chậm (downstream DB/HTTP), `max.poll.records` không hợp, CPU/IO/mạng.
4. **Lag kèm rebalance liên tục** → vượt `max.poll.interval.ms`, deploy, crash-loop (xem log revoke/assign, `CommitFailedException`).
5. **Consumer idle mà lag không giảm** → số consumer > số partition, quên `resume()` sau `pause()`, hoặc `read_committed` bị kẹt vì transaction mở lâu.
6. **Phía broker:** `UnderReplicatedPartitions`, request latency, đĩa, quota throttle (`throttle-time`).
7. **Hành động:** sửa nguyên nhân gốc; thêm consumer chỉ có tác dụng **đến giới hạn số partition**; tăng partition không phải nút bấm khẩn cấp (remap key).

**Hay hỏi tiếp:** Lag = 0 nhưng người dùng vẫn thấy trễ? (commit trước khi xử lý xong, hoặc trễ ở producer/outbox). Xử lý poison message khẩn cấp? (có chủ đích: ghi DLQ rồi `seek` qua, có ghi nhận). Autoscale theo lag? (hợp lý nhưng chú ý rebalance và trần = số partition).

**Sai thường gặp:** "thêm consumer là hết lag"; "restart cả group" (gây rebalance); tin vào một con số lag tổng.

### S5. "Rebalance storm" sau mỗi lần deploy

**Cách trả lời:**
1. **Giải thích:** rolling restart N pod = N lần member rời/vào; với giao thức **eager**, mỗi lần là một lần dừng cả group; pod bị `SIGKILL` không rời group sạch nên phải chờ `session.timeout.ms`.
2. **Biện pháp theo thứ tự:** shutdown êm (SIGTERM → `close()`); **cooperative sticky**; **static membership** (`group.instance.id` cố định theo pod, ví dụ StatefulSet) kèm `session.timeout.ms` đủ để pod quay lại; thử **KIP-848** (nhớ các giới hạn ở 4.4); giảm `max.poll.records`/tăng `max.poll.interval.ms` nếu batch lâu; deploy chậm lại (`maxUnavailable` nhỏ, `minReadySeconds`).
3. **Trade-off static membership:** khi một member chết thật, partition của nó chưa được giao lại cho tới hết `session.timeout.ms`.
4. **Kiểm chứng:** đếm số rebalance/giờ, `rebalance-latency-*`, lag trong lúc deploy.

**Hay hỏi tiếp:** Khi nào static membership là ý tồi? (autoscale nhanh, id không ổn định). `terminationGracePeriodSeconds` nhỏ hơn thời gian shutdown consumer? (bị SIGKILL → coi như chết đột ngột).

**Sai thường gặp:** chỉ tăng `session.timeout.ms`; bỏ qua graceful shutdown; trách Kafka thay vì cách deploy.

### S6. Sự cố: khách hàng bị trừ tiền hai lần

**Cách trả lời:**
1. **Giả thuyết theo đường đi của message:** producer retry không idempotent (hoặc producer restart → PID mới); consumer at-least-once xử lý xong chưa commit thì crash/rebalance; outbox/CDC phát lại; client/UI gửi hai request; lock hết hạn (share group); hai consumer group cùng xử lý do cấu hình sai.
2. **Chứng cứ:** so `topic/partition/offset` hai lần xử lý — **cùng offset** → lỗi phía consumer; **hai offset khác nhau, cùng business id** → trùng ở producer/nguồn.
3. **Khắc phục phía consumer (bắt buộc):** idempotency key (`paymentId`) với `UNIQUE` trong cùng DB transaction với side-effect; gọi cổng thanh toán bên ngoài phải truyền idempotency key của họ.
4. **Phía producer:** idempotence bật (mặc định); outbox cho dual-write.
5. **Đối soát** định kỳ ledger với provider; quy trình hoàn tiền.
6. **Đừng sửa bằng cách đổi sang at-most-once** — đổi lỗi trùng thành lỗi mất.

**Hay hỏi tiếp:** Idempotent consumer lưu khoá ở đâu, TTL bao lâu? (lâu hơn thời gian replay tối đa). Nếu API thanh toán không hỗ trợ idempotency key? (tự dựng bước "kiểm tra-rồi-gọi" với trạng thái trong DB, chấp nhận khoảng không chắc chắn, đối soát). Vì sao không dùng transaction Kafka? (không bao gồm DB/HTTP).

**Sai thường gặp:** "bật idempotence/EOS là hết trùng"; dedupe bằng cache in-memory; cho rằng trùng là lỗi của Kafka.

### S7. Broker/AZ gặp sự cố: thiết kế & phản ứng

**Cách trả lời:**
1. **Thiết kế trước:** RF=3 trên 3 AZ (`broker.rack`), `min.insync.replicas=2`, `acks=all`, `unclean=false`; controller quorum 3 hoặc 5 node đặt ở các AZ khác nhau.
2. **Khi broker chết:** controller phát hiện (hết heartbeat) → bầu leader mới trong ISR → client nhận `NotLeaderOrFollower`, refresh metadata, retry.
3. **Mất 2/3 replica của một partition:** ISR=1 < `min.insync.replicas` → producer `acks=all` nhận `NotEnoughReplicas`, đọc vẫn được — chọn nhất quán hơn sẵn sàng; không "tự sửa" bằng unclean election trừ khi chấp nhận mất dữ liệu.
4. **Phản ứng vận hành:** xác định phạm vi (`UnderReplicatedPartitions`, `OfflinePartitionsCount`, `UnderMinIsrPartitionCount`); không restart hàng loạt; khi broker về, chờ ISR đầy rồi cân lại leader; throttle tải replicate.
5. **Phía ứng dụng:** `delivery.timeout.ms` đủ để sống qua failover (mặc định 120 s); consumer idempotent vì có thể xử lý lại.
6. **Khi nào vẫn mất dữ liệu:** mất đồng thời mọi replica trong ISR trước khi flush (ví dụ cả 3 replica cùng AZ), hoặc bật unclean.

**Hay hỏi tiếp:** Vì sao RF=3 mà `min.insync.replicas=3` là ý tồi? (mất 1 broker là dừng ghi). Cluster chỉ có 2 AZ? (không thể vừa chịu mất 1 AZ vừa giữ quorum controller; cần AZ thứ 3 cho controller). Khi nào chọn unclean election? (ưu tiên availability, dữ liệu như log/metrics).

**Sai thường gặp:** "RF=3 là không bao giờ mất"; đặt cả 3 replica cùng AZ; chưa từng diễn tập failover.

### S8. Ước lượng dung lượng cho 100 000 message/giây, retention 7 ngày

**Cách trả lời (số là giả định — phải hỏi lại kích thước message):**
1. **Ingress:** 100 000 msg/s × 1 KB = **100 MB/s** (trước nén; nén giảm tuỳ dữ liệu, chỉ tính theo số đo thực tế).
2. **Lưu trữ:** `100 MB/s × 86 400 × 7 × RF(3) ≈ 181 TB`, +20–30% dư → ~220–235 TB; chia cho dung lượng đĩa dùng được của mỗi broker để ra số broker tối thiểu theo đĩa.
3. **Mạng:** replication ≈ `100 × (RF−1) = 200 MB/s`; egress consumer = `100 × số group đọc hết` (3 group → 300 MB/s). Tính theo tổng cluster rồi chia cho số broker, so với NIC (10 Gbit/s ≈ 1,25 GB/s lý thuyết) và **dư địa khi mất 1 broker**.
4. **Partition:** `max(t/p, t/c)` — ví dụ đo được produce ≈ 10 MB/s, consume ≈ 5 MB/s mỗi partition → ≥ `100/5 = 20`; làm tròn lên cho chia đều (vd 48–60) và chừa dư địa.
5. **RAM:** để page cache giữ phần "đuôi" log cho consumer bắt kịp; TLS tốn CPU và mất zero-copy.
6. **Giảm chi phí:** tiered storage + `local.retention` ngắn; nén; giảm RF cho topic ít quan trọng (đánh đổi độ bền).
7. **Kiểm chứng:** `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh` trên cấu hình thật.

**Hay hỏi tiếp:** Traffic tăng gấp đôi? (thêm broker + reassign partition — tốn I/O nên làm sớm). Chi phí cross-AZ? (follower fetching cho consumer; replication liên AZ là chi phí cố định). Vì sao không đặt 10 000 partition cho chắc?

**Sai thường gặp:** quên nhân RF; quên egress của nhiều group; không chừa headroom khi mất broker; dùng số lý thuyết thay vì benchmark.

### S9. Thiết kế Disaster Recovery đa region (MirrorMaker 2)

**Cách trả lời:**
1. **Làm rõ RPO/RTO.** MM2 sao chép **bất đồng bộ** → RPO > 0. Cần RPO=0 thì phải stretch cluster và chịu latency cross-region trong `acks=all`.
2. **Active/passive:** region chính ghi; MM2 sao chép topic và offset (checkpoint) sang region phụ; khi failover, consumer chuyển sang cluster phụ — nhớ topic ở đích có **tiền tố tên cluster nguồn**.
3. **Active/active:** hai flow hai chiều; mỗi region ghi topic cục bộ, đọc cả topic cục bộ và topic có tiền tố từ remote; tiền tố giúp tránh vòng lặp. Phải thiết kế để **xung đột/ghi trùng** chấp nhận được (key theo region, last-writer-wins ở tầng ứng dụng).
4. **Offset khi failover:** MM2 ghi **checkpoint** (offset nguồn ↔ offset đích) để dịch offset; offset ở đích khác nguồn vì MM2 ghi lại bằng producer. Luôn để consumer idempotent vì có thể xử lý lại một đoạn.
5. **Diễn tập failover/failback định kỳ** (đo RTO thực), kiểm tra Schema Registry, ACL, quota, config topic ở cluster phụ.
6. **Giám sát:** `replication-latency-ms`, `checkpoint-latency-ms`; cảnh báo khi trễ vượt RPO mục tiêu.

**Hay hỏi tiếp:** MM2 có exactly-once không? (có tuỳ chọn cho dedicated MirrorMaker cluster từ 3.5.0). Thứ tự xuyên region? (chỉ theo partition của từng cluster).

**Sai thường gặp:** "MM2 đồng bộ nên RPO=0"; quên tiền tố topic; chưa từng diễn tập failover; dùng MirrorMaker 1 (đã gỡ ở 4.0).

---

## Cheat-sheet, tóm tắt đêm trước phỏng vấn & nguồn

### Tóm tắt 1 trang

- **Kafka = log phân tán, giữ lại theo retention, consumer tự giữ offset → replay được.** Không phải queue, không phải database.
- **Thứ tự chỉ trong partition.** Cùng key → cùng partition. Tăng partition làm remap key; không giảm được partition.
- **Song song tối đa của consumer group = số partition.**
- **Độ bền:** RF=3, `min.insync.replicas=2`, `acks=all`, `unclean.leader.election.enable=false`, broker rải nhiều AZ. `acks=all` chỉ chờ **ISR hiện tại**, không phải mọi replica, không phải fsync.
- **Mất 1 broker (RF=3, minISR=2): ghi tiếp được. Còn 1 replica: ghi bị từ chối, đọc vẫn được.**
- **Producer:** `acks=all` + idempotence là mặc định; luôn xử lý callback; `linger.ms`/`batch.size` đổi throughput lấy latency.
- **Consumer:** tắt auto-commit, commit **sau** khi xử lý; xử lý > `max.poll.interval.ms` → rebalance; static membership + cooperative/KIP-848 giảm rebalance.
- **Delivery:** at-least-once + idempotent consumer là mặc định thực dụng. **Exactly-once của Kafka chỉ trong Kafka-to-Kafka**; DB/HTTP cần idempotency. Dual-write → outbox + CDC.
- **Retry/DLQ:** phân loại lỗi tạm thời / vĩnh viễn; retry topic mất thứ tự; DLQ phải có alert + redrive.
- **Vận hành:** page theo `UnderMinIsr`, `OfflinePartitions`, controller ≠ 1, lag vượt SLA; chẩn đoán bằng ISR shrink, idle%, request latency.
- **4.x:** bỏ ZooKeeper (KRaft), rebalance mới (`group.protocol=consumer`, opt-in), share groups (4.2, DLQ ở 4.4), `linger.ms` mặc định 5 ms, bỏ MirrorMaker 1.

### Giá trị mặc định đáng nhớ (đối chiếu tài liệu 4.4)

| Nhóm | Config | Mặc định |
|---|---|---|
| Producer | `acks` / `enable.idempotence` | `all` / `true` (từ 3.0) |
| Producer | `linger.ms` / `batch.size` | 5 ms (từ 4.0) / 16 KiB |
| Producer | `delivery.timeout.ms` / `request.timeout.ms` | 120 s / 30 s |
| Producer | `max.in.flight.requests.per.connection` / `buffer.memory` / `max.block.ms` | 5 / 32 MiB / 60 s |
| Producer | `transaction.timeout.ms` | 60 s |
| Consumer | `session.timeout.ms` / `heartbeat.interval.ms` | 45 s / 3 s |
| Consumer | `max.poll.interval.ms` / `max.poll.records` | 5 phút / 500 |
| Consumer | `enable.auto.commit` / `auto.commit.interval.ms` | `true` / 5 s |
| Consumer | `auto.offset.reset` / `isolation.level` | `latest` / `read_uncommitted` |
| Consumer | `group.protocol` | `classic` (`consumer` = KIP-848, opt-in) |
| Broker/Topic | `min.insync.replicas` / `default.replication.factor` | 1 / 1 (**không an toàn cho production**) |
| Broker/Topic | `unclean.leader.election.enable` | `false` |
| Broker/Topic | `replica.lag.time.max.ms` / `broker.session.timeout.ms` | 30 s / 9 s |
| Topic | `retention.ms` / `segment.bytes` / `segment.ms` | 7 ngày / 1 GiB / 7 ngày |
| Topic | `delete.retention.ms` / `min.cleanable.dirty.ratio` | 1 ngày / 0.5 |
| Broker | `offsets.retention.minutes` | 7 ngày |
| Share group | lock / delivery count limit | 30 s / 5 |

> Mặc định **đổi theo phiên bản** — khi làm việc với cluster cũ, tra trang cấu hình đúng phiên bản.

### Gợi ý lab (tự thực hành để hiểu sâu)

1. Dựng cluster KRaft 3 broker bằng docker-compose; tạo topic RF=3, `min.insync.replicas=2`; `kill` một rồi hai broker; quan sát ISR bằng `kafka-topics.sh --describe` và lỗi `NotEnoughReplicas` ở producer `acks=all`.
2. Producer gửi key cố định, kiểm tra cùng key vào cùng partition; tăng số partition rồi xem key bị remap.
3. Consumer xử lý chậm hơn `max.poll.interval.ms` để thấy rebalance; thử static membership và `CooperativeStickyAssignor`.
4. Viết consumer commit trước khi xử lý, crash giữa chừng để thấy mất message; đổi sang commit sau để thấy trùng; thêm bảng dedupe.
5. Thử transaction Kafka→Kafka với `read_committed`; abort giữa chừng để xem consumer không thấy dữ liệu aborted.

### Độ tin cậy & cách đọc tài liệu này

- Nội dung về hành vi/giá trị mặc định của Kafka được **đối chiếu với tài liệu chính thức Apache Kafka 4.4** (đọc ngày 13/12/2026); các link ở danh sách nguồn bên dưới đều trả HTTP 200 khi kiểm tra ngày 14/12/2026. Hành vi phụ thuộc phiên bản được ghi rõ (`từ 4.0`, `từ 4.1`…).
- Các khuyến nghị thiết kế (cách đặt key, kiến trúc retry/DLQ, ước lượng dung lượng, thứ tự xử lý sự cố) là **kinh nghiệm/suy luận của người biên soạn** dựa trên các cơ chế trên — hợp lý nhưng không phải tuyên bố chính thức của Kafka.
- Chưa chạy lab trên cluster thật; chưa có review độc lập. Một số chủ đề (Cruise Control, ksqlDB, vận hành Kerberos, migration ZooKeeper → KRaft chi tiết, so sánh với Pulsar/RabbitMQ/SQS) **chưa được đối chiếu nguồn** nên chỉ nhắc ở mức khái niệm.
- Số liệu trong các ví dụ (MB/s, TB…) là **giả định minh hoạ**, không phải benchmark.

### Nguồn tham khảo

- [Design — thiết kế Kafka (persistence, replication, delivery semantics, quotas)](https://kafka.apache.org/44/design/design/)
- [Producer configs](https://kafka.apache.org/44/configuration/producer-configs/)
- [Consumer configs](https://kafka.apache.org/44/configuration/consumer-configs/)
- [Broker configs](https://kafka.apache.org/44/configuration/broker-configs/)
- [Topic configs](https://kafka.apache.org/44/configuration/topic-configs/)
- [Group configs (share groups)](https://kafka.apache.org/44/configuration/group-configs/)
- [Consumer Rebalance Protocol (KIP-848)](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/)
- [Transaction Protocol](https://kafka.apache.org/44/operations/transaction-protocol/)
- [Tiered Storage](https://kafka.apache.org/44/operations/tiered-storage/)
- [KRaft](https://kafka.apache.org/44/operations/kraft/)
- [Basic Kafka Operations](https://kafka.apache.org/44/operations/basic-kafka-operations/)
- [Monitoring (tên metric)](https://kafka.apache.org/44/operations/monitoring/)
- [Upgrading — 4.0](https://kafka.apache.org/40/getting-started/upgrade/)
- [Upgrading — 4.4](https://kafka.apache.org/44/getting-started/upgrade/)
- [Release 4.2 (share groups)](https://kafka.apache.org/blog/2026/02/17/apache-kafka-4.2.0-release-announcement/)
- [Release 4.4](https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/)
- [Kafka Connect — User Guide](https://kafka.apache.org/44/kafka-connect/user-guide/)
- [Streams — Core Concepts](https://kafka.apache.org/44/streams/core-concepts/)
- [Geo-Replication / MirrorMaker 2](https://kafka.apache.org/44/operations/geo-replication-cross-cluster-data-mirroring/)
- [Security — SASL](https://kafka.apache.org/44/security/authentication-using-sasl/)
- [Security — ACL](https://kafka.apache.org/44/security/authorization-and-acls/)
- [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)
- [KIP-932 (share groups)](https://cwiki.apache.org/confluence/display/KAFKA/KIP-932%3A+Queues+for+Kafka)
- [Debezium — Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)
- [microservices.io — Transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html)
- [Confluent — chọn số partition](https://www.confluent.io/blog/how-choose-number-topics-partitions-kafka-cluster/)
- [Confluent — Schema evolution & compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
