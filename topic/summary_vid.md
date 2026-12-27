# Tổng hợp Chi tiết: 6 Vấn đề Kiến trúc Cốt lõi trong Data Pipeline Giao dịch Ngân hàng Trực tuyến

Tài liệu này tổng hợp và mở rộng chuyên sâu các bài toán kỹ thuật thực tế khi xây dựng đường ống xử lý dữ liệu giao dịch ngân hàng theo thời gian thực (**Real-time Transaction Analysis Pipeline**), phục vụ mục đích thiết kế hệ thống, tài liệu kỹ thuật và ôn tập phỏng vấn Data Engineer.

---

## 1. Kiến trúc & Luồng Xử lý Dữ liệu Tổng quan (End-to-End Flow)

Dữ liệu giao dịch phát sinh từ các máy POS hoặc file CSV được đẩy vào hệ thống theo luồng chuẩn hóa sau:

```mermaid
flowchart LR
    A[POS / CSV Sources] -->|Push| B[Apache Kafka]
    B -->|Micro-batch| C[Spark Streaming]
    D[Exchange Rate API] -->|Scheduled Fetch| E[Apache Airflow]
    E -->|Store| F[(Exchange Rate DB)]
    F -->|Lookup / Broadcast Join| C
    C -->|Write| G[(Hadoop HDFS / Medallion)]
    subgraph Medallion Architecture
        G1[Bronze Layer<br/>Raw Data] --> G2[Silver Layer<br/>Valid & Error Tables]
        G2 --> G3[Gold Layer<br/>Aggregations / KPIs]
    end
    G3 -->|Read when Ready| H[Power BI Dashboard]
    E -.->|Orchestrate & Reconcile| C
    E -.->|Trigger Compact & Check| G
```

* **Ingestion (Thu thập):** Máy POS / hệ thống nguồn gửi sự kiện giao dịch vào **Apache Kafka** (đóng vai trò message broker chịu tải cao, chống mất dữ liệu).
* **Processing (Xử lý):** **Spark Streaming** đọc dữ liệu từ Kafka, làm giàu dữ liệu (quy đổi tỷ giá), khử trùng lặp, phân loại giao dịch hợp lệ/lỗi.
* **Storage (Lưu trữ):** Lưu trữ phân tầng theo **Kiến trúc Medallion** trên nền **Hadoop (HDFS)** (trong thực tế Production thường kết hợp các *Open Table Format* như **Delta Lake**, **Apache Iceberg** hoặc **Apache Hudi** để hỗ trợ ACID/Upsert).
* **Serving & BI (Phục vụ báo cáo):** **Power BI** đọc dữ liệu đã tổng hợp ở tầng Gold để trực quan hóa báo cáo kinh doanh và giám sát gian lận.
* **Orchestration (Điều phối):** **Apache Airflow** quản lý lịch trình gọi API tỷ giá, chạy job nén file nhỏ (compaction), kiểm tra độ sẵn sàng dữ liệu (readiness) và đối soát số liệu (reconciliation).

---

## 2. Phân tích Chi tiết 6 Vấn đề Kiến trúc Cốt lõi & Giải pháp

### ① Xử lý tỷ giá ngoại tệ (Exchange Rate API Integration)

* **Bối cảnh & Vấn đề:**
  * Các giao dịch quốc tế phát sinh bằng nhiều loại tiền tệ khác nhau (USD, EUR, JPY...) và cần quy đổi sang đồng tiền cơ sở (VND) để báo cáo.
  * Nếu để **Spark Streaming** gọi trực tiếp REST API của ngân hàng/bên thứ 3 cho **từng giao dịch** theo thời gian thực:
    * Gây nghẽn cổ chai (bottleneck) nghiêm trọng về I/O và latency.
    * Dễ bị **Rate Limit** từ phía nhà cung cấp API.
    * Khi API bị chậm, timeout hoặc sập, toàn bộ luồng streaming sẽ bị treo hoặc crash (**Single Point of Failure**).
* **Giải pháp Kiến trúc:**
  * **Tách rời quy trình (Decoupling):** Sử dụng **Airflow** định kỳ gọi API tỷ giá (ví dụ: mỗi giờ hoặc đầu ngày) và lưu kết quả vào một cơ sở dữ liệu riêng (**Exchange Rate DB / Reference Table**).
  * **Làm giàu dữ liệu tối ưu:** Spark Streaming chỉ đọc bảng tỷ giá từ DB (hoặc cache vào bộ nhớ executor thông qua kỹ thuật **Broadcast Join**) để quy đổi sang VND với độ trễ cực thấp.
* **Lưu ý nâng cao (Thực tế Production):**
  * **Xử lý dữ liệu trễ (Late-arriving data):** Giao dịch thực hiện hôm qua nhưng hôm nay mới đẩy về Kafka thì không được dùng tỷ giá hôm nay. Cần **Join theo ngày/mốc thời gian giao dịch** (`transaction_date`) với bảng tỷ giá lịch sử tương ứng (hoặc dùng tỷ giá gần nhất trước thời điểm giao dịch - *As-Of Join*).
  * **Xử lý khi API lỗi:** Lưu giữ bản ghi tỷ giá gần nhất hợp lệ và kích hoạt cảnh báo (Alert) thay vì để null hoặc dừng pipeline.

---

### ② Trùng lặp dữ liệu đầu vào (Input Duplicates)

* **Bối cảnh & Vấn đề:**
  * Do kết nối mạng từ máy POS không ổn định (gửi request nhưng không nhận được phản hồi ACK nên máy POS tự động retry).
  * Do Kafka Broker restart hoặc cấu hình producer ở chế độ `at-least-once` dẫn đến một giao dịch bị đẩy vào topic nhiều lần.
  * Hậu quả: Làm sai lệch doanh thu, tổng số lượng giao dịch và cảnh báo sai cho khách hàng.
* **Giải pháp Kiến trúc:**
  * Gán một định danh duy nhất từ nguồn (**Unique Transaction ID** / Idempotency Key) ngay tại máy POS hoặc cổng thanh toán trước khi đẩy vào Kafka.
  * Thực hiện **Deduplication** (khử trùng lặp) dựa trên `transaction_id` ngay tại bước ingestion/processing trong Spark Streaming.
* **Lưu ý nâng cao (Thực tế Production):**
  * Sử dụng `dropDuplicatesWithinWatermark("transaction_id")` kết hợp với **Event-time Watermark** (ví dụ: giữ trạng thái trong cửa sổ 24 giờ) để ngăn bộ nhớ (State Store) của Spark phình to vô hạn theo thời gian.

---

### ③ Trùng lặp dữ liệu ở tầng đích (Sink Duplicates & Idempotency)

* **Bối cảnh & Vấn đề:**
  * Khi ứng dụng Spark Streaming gặp sự cố (crash, OOM, bảo trì/restart), hệ thống phục hồi từ **Checkpoint** và đọc lại một phần các message từ Kafka (ngữ nghĩa **At-least-once processing**).
  * Nếu Spark chỉ dùng thao tác ghi nối thêm đơn thuần (`Append` / `Insert`), các bản ghi đã ghi trước lúc crash sẽ bị chèn trùng vào Hadoop/Database.
* **Giải pháp Kiến trúc:**
  * Thiết kế pipeline có tính **Lũy đẳng (Idempotency)**: Chạy lại cùng một dữ liệu bao nhiêu lần thì kết quả ở tầng đích vẫn không đổi.
  * Duy trì cơ chế quản lý trạng thái (**Stateful Processing** / Spark Checkpoint).
  * Áp dụng tác vụ **Upsert (Merge: Update nếu đã tồn tại ID, Insert nếu chưa tồn tại)** dựa trên khóa chính `transaction_id` thay vì ghi cộng dồn ngây thơ.
* **Lưu ý nâng cao (Thực tế Production):**
  * **Giới hạn của HDFS thuần:** File Parquet/CSV nguyên bản trên HDFS không hỗ trợ tốt thao tác Update/Upsert (do tính bất biến - immutability của HDFS).
  * **Giải pháp chuẩn hiện đại:** Sử dụng thêm lớp **Table Format** như **Delta Lake (`MERGE INTO`)**, **Apache Iceberg**, hoặc **Apache Hudi** đặt trên nền HDFS để hỗ trợ ACID transactions và Upsert tốc độ cao.

---

### ④ Xử lý giao dịch lỗi & Giám sát gian lận (Error & Fraud Handling)

* **Bối cảnh & Vấn đề:**
  * Trong lĩnh vực tài chính - ngân hàng, **tuyệt đối không được phép loại bỏ (drop) hoặc xóa bỏ** các giao dịch bị lỗi format, thiếu trường dữ liệu, sai tỷ giá hoặc có dấu hiệu nghi ngờ gian lận. Mọi bản ghi đều phải lưu vết để phục vụ kiểm toán (Audit), truy vết sự cố và huấn luyện mô hình AI/ML phát hiện gian lận.
* **Giải pháp Kiến trúc (Medallion Architecture):**
  * **🥉 Bronze Layer (Raw / Landing):** Lưu trữ nguyên bản 100% dữ liệu thô đọc từ Kafka (không biến đổi, không xóa bỏ), đảm bảo khả năng **Replay** (chạy lại pipeline từ đầu nếu logic xử lý thay đổi).
  * **🥈 Silver Layer (Cleansed & Segregated):** Làm sạch, chuẩn hóa kiểu dữ liệu, khử trùng lặp và **phân tách rõ thành 2 bảng (hoặc 2 luồng) riêng biệt**:
    * *Valid Transactions Table:* Các giao dịch hợp lệ sẵn sàng tính toán tài chính.
    * *Error / Dead-Letter Queue (DLQ) Table:* Các giao dịch lỗi/bất thường kèm cột lý do lỗi (`error_reason`, `ingestion_time`) để đội kỹ thuật và rủi ro điều tra.
  * **🥇 Gold Layer (Curated / Business):** Tổng hợp các chỉ số kinh doanh (doanh thu theo ngày/chi nhánh/ngành hàng) và các bảng đặc trưng (features) phục vụ Power BI và truy vết gian lận theo Merchant / Thẻ.

---

### ⑤ Vấn đề file nhỏ trên Hadoop (Small Files Problem)

* **Bối cảnh & Vấn đề:**
  * Spark Streaming nhận dữ liệu liên tục. Nếu cứ mỗi giao dịch (hoặc mỗi 1 giây) lại ghi một file nhỏ xuống HDFS, sau vài ngày hệ thống sẽ sinh ra hàng triệu file có kích thước chỉ vài KB.
  * **Hậu quả nghiêm trọng:**
    * **Quá tải NameNode:** Trên Hadoop, mỗi file/block/directory đều tiêu tốn Metadata lưu trực tiếp trên **RAM của NameNode**. Hàng triệu file nhỏ sẽ làm tràn RAM và sập toàn bộ cụm Hadoop.
    * **Giảm hiệu năng đọc:** Spark/Power BI khi truy vấn phải mở và đóng kết nối tới hàng triệu file nhỏ, gây chậm gấp nhiều lần so với đọc vài file lớn.
* **Giải pháp Kiến trúc:**
  * **Gom đệm ở tầng xử lý (Micro-batching):** Tăng chu kỳ trigger của Spark Streaming (ví dụ: gom batch mỗi **30 giây – 1 phút**) để giảm số lượng file tạo ra mỗi phút.
  * **Nén file định kỳ (Compaction):** Thiết lập một Job Spark chạy tự động qua Airflow vào cuối ngày (hoặc mỗi giờ) để đọc các file nhỏ trong từng **Partition (theo ngày/giờ)**, gộp lại (`coalesce` / `OPTIMIZE`) thành các file chuẩn có kích thước tối ưu cho HDFS (thường từ **128MB đến 256MB / file** Parquet), sau đó xóa các file nhỏ cũ.

---

### ⑥ Đảm bảo tính đầy đủ & Đối soát dữ liệu (Data Readiness & Reconciliation)

* **Bối cảnh & Vấn đề:**
  1. **Thiếu dữ liệu khi báo cáo (Race Condition / Data Availability):** Đúng 00:00 Power BI tự động refresh để lấy báo cáo ngày hôm qua, nhưng Spark Streaming vẫn đang xử lý dở các batch cuối ngày (hoặc bị trễ do backlog) dẫn đến số liệu báo cáo bị thiếu/sai lệch.
  2. **Rơi rớt dữ liệu (Silent Data Loss):** Do lỗi logic code, filter nhầm điều kiện hoặc lỗi mapping schema khiến một số giao dịch biến mất âm thầm giữa nguồn và đích.
* **Giải pháp Kiến trúc:**
  * **Kiểm tra độ sẵn sàng (Data Readiness / SLA Gate):**
    * So sánh **High Watermark Offset (Latest Offset)** của Kafka tại mốc cắt ngày với **Committed Offset** mà Spark đã ghi thành công xuống Hadoop.
    * Chỉ khi **`Consumer Lag = 0`** (tức là toàn bộ dữ liệu trước mốc 00:00 đã được xử lý và ghi xong), Airflow mới ghi cờ `READY` (hoặc kích hoạt trigger) cho phép **Power BI** chạy làm mới báo cáo.
  * **Đối soát tự động (Data Reconciliation):**
    * Chạy job kiểm tra định kỳ theo công thức cân bằng kế toán:
      * **Về số lượng (Count):**
        $$\text{Count}(\text{Kafka Source}) = \text{Count}(\text{Valid}) + \text{Count}(\text{Error}) + \text{Count}(\text{Duplicates})$$
      * **Về tổng giá trị tiền (Sum Amount):**
        $$\sum \text{Amount}(\text{Kafka Source}) = \sum \text{Amount}(\text{Valid}) + \sum \text{Amount}(\text{Error}) + \sum \text{Amount}(\text{Duplicates})$$
    * Nếu phát hiện bất kỳ độ lệch nào ($> 0$), hệ thống tự động bắn cảnh báo khẩn cấp qua Slack/Email/PagerDuty cho đội Data Engineering & Vận hành.

---

## 3. Bảng Tóm tắt Nhanh (Quick Reference Cheat Sheet)

| STT | Vấn đề Kiến trúc | Rủi ro chính | Giải pháp Cốt lõi | Từ khóa Kỹ thuật (Interview Keywords) |
| :-: | :--- | :--- | :--- | :--- |
| **1** | **Exchange Rate API** | Nghẽn luồng, Rate Limit, SPOF khi API lỗi | Airflow kéo định kỳ lưu DB riêng; Spark lookup/cache | *Decoupling, Broadcast Join, As-Of Join, Late-arriving data* |
| **2** | **Input Duplicates** | POS retry/Kafka restart làm sai lệch doanh thu | Khử trùng bằng `transaction_id` duy nhất ngay từ nguồn | *Idempotency Key, Deduplication, Watermark* |
| **3** | **Sink Duplicates** | Spark crash đọc lại Kafka gây ghi đè/trùng | Lưu trạng thái Checkpoint + Upsert theo ID thay vì Append | *At-least-once, Idempotency, Upsert/Merge, Delta Lake/Iceberg* |
| **4** | **Error & Fraud Handling** | Mất dấu vết kiểm toán/gian lận khi drop bản ghi lỗi | Kiến trúc Medallion (Bronze thô, Silver tách Hợp lệ/Lỗi) | *Medallion Architecture, Dead-Letter Queue (DLQ), Auditability* |
| **5** | **Small Files Problem** | Quá tải RAM Metadata trên HDFS NameNode, đọc chậm | Micro-batch 30s + Compaction gộp file cuối ngày theo Partition | *NameNode Metadata, Micro-batching, File Compaction, Coalesce* |
| **6** | **Readiness & Reconciliation** | Báo cáo lúc 0h bị thiếu số liệu, rơi rớt dữ liệu ngầm | Kiểm tra Kafka Lag = 0 trước khi BI chạy + Đối soát Count/Sum | *Consumer Lag, High Watermark, Data Reconciliation, SLA Gate* |