# Báo cáo đồ án: Hệ thống xử lý và phân tích giao dịch thẻ tín dụng thời gian thực

## 1. Giới thiệu bài toán

### 1.1. Mô tả bài toán

Một công ty tài chính cần xây dựng hệ thống thu thập và xử lý dữ liệu giao dịch thẻ tín dụng phát sinh từ máy POS tại cửa hàng, nhà hàng hoặc kênh trực tuyến theo thời gian thực. Mỗi giao dịch khi gửi về hệ thống sẽ được kiểm tra gian lận và lỗi nghiệp vụ, chuẩn hóa định dạng ngày giờ, quy đổi số tiền từ USD sang VNĐ theo tỷ giá cập nhật, lưu trữ tập trung trên HDFS và tổng hợp báo cáo định kỳ phục vụ trực quan hóa trên Power BI.

### 1.2. Mục tiêu

- **Giả lập luồng giao dịch:** Dùng Kafka Producer đọc từng dòng dữ liệu CSV và gửi lên Kafka topic theo chu kỳ ngẫu nhiên 1–5 giây.
- **Xử lý thời gian thực:** Dùng Spark Structured Streaming lọc giao dịch gian lận/lỗi, khử trùng lặp, chuẩn hóa thời gian và quy đổi sang VNĐ theo tỷ giá Vietcombank mới nhất.
- **Lưu trữ tập trung:** Tổ chức dữ liệu theo kiến trúc 3 tầng (Bronze – Silver – Gold) trên Hadoop HDFS, kết hợp PostgreSQL cho metadata và trạng thái điều phối.
- **Điều phối tự động:** Dùng Apache Airflow lập lịch cập nhật tỷ giá hằng giờ, đối soát dữ liệu, tổng hợp báo cáo hằng ngày, gộp file nhỏ và cảnh báo lỗi qua Telegram.
- **Trực quan hóa và phân tích:** Kết nối Power BI Desktop với HDFS qua WebHDFS để thống kê doanh thu theo cửa hàng (ngày/tháng/năm) và phân tích hành vi gian lận.

---

## 2. Thiết kế kiến trúc hệ thống

### 2.1. Sơ đồ kiến trúc tổng thể

```mermaid
flowchart TB
    CSV["File CSV giao dịch POS"] --> Producer["Kafka Producer (producer.py)"]
    Producer -->|"JSON + transaction_id, key=User-Card"| Kafka["Apache Kafka (KRaft, topic: credit-card-transactions)"]

    subgraph Spark["Spark Structured Streaming (streaming_job.py)"]
        Q1["Query 1: Bronze (trigger 5s)"]
        Q2["Query 2: Silver (trigger 5s, dedup + quy đổi VNĐ)"]
        RC["RateCache (TTL 60s)"]
    end

    Kafka --> Q1
    Q1 --> Bronze[("HDFS Bronze (/credit_card/bronze - Parquet)")]
    Bronze --> Q2
    Q2 --> Tx[("HDFS Silver: transactions/ (CSV theo process_date)")]
    Q2 --> Rej[("HDFS Silver: rejected/ (CSV theo process_date)")]
    Q2 -->|"max_offset"| PG_Prog[("PostgreSQL: streaming_progress")]

    VCB["Vietcombank (XML API / Web Scraping)"] --> DAG_Rate["Airflow DAG: credit_card_exchange_rate_hourly (mỗi giờ)"]
    DAG_Rate --> PG_Rate[("PostgreSQL: exchange_rate")]
    PG_Rate --> RC
    RC --> Q2

    Admin["Admin (Airflow UI)"] --> DAG_Cfg["Airflow DAG: update_analysis_config (chạy tay)"]
    DAG_Cfg --> PG_Cfg[("PostgreSQL: app_config")]

    subgraph DailyDAG["Airflow DAG: credit_card_daily_pipeline (00:05 GMT+7)"]
        T1["1. check_silver_readiness"]
        T2["2. reconcile_source_and_silver"]
        T3["3. run_daily_report"]
        T4["4. compact_silver"]
        T1 --> T2 --> T3 --> T4
    end

    Kafka -.->|"end offsets"| T1
    PG_Prog -.->|"processed offsets"| T1
    Bronze -.-> T2
    Tx -.-> T2
    Rej -.-> T2
    Tx --> T3
    Rej --> T3
    T3 --> Gold[("HDFS Gold: reports/ (3 bảng merchant, 4 bảng fraud - CSV)")]
    T4 -.->|"gộp ngày đã qua"| Tx
    T4 -.->|"gộp ngày đã qua"| Rej

    DailyDAG -.->|"on_failure_callback"| TG["Telegram Bot Alert"]
    DAG_Rate -.->|"on_failure_callback"| TG

    Gold --> WebHDFS["NameNode WebHDFS (9870) + Nginx Proxy (9864)"]
    Tx --> WebHDFS
    Rej --> WebHDFS
    WebHDFS --> PBI["Power BI Desktop"]
```

### 2.2. Vai trò và cấu hình các thành phần

#### a. Kafka Producer

Đọc từng dòng từ CSV, đóng gói JSON và gửi lên Kafka.

| Thông số                        | Giá trị / Cơ chế                                                                                                                                                                                                       |
| :------------------------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Chu kỳ gửi                      | Ngẫu nhiên 1–5 giây giữa các giao dịch; mặc định dừng khi hết tệp (có thể cấu hình lặp lại)                                                                                                                            |
| Mã giao dịch (`transaction_id`) | SHA-256 của JSON chuẩn hóa 15 cột CSV gốc (`sort_keys=True`)                                                                                                                                                           |
| Message key                     | `User-Card`                                                                                                                                                                                                            |
| Độ tin cậy                      | `acks=all`, `retries=5`, `enable_idempotence=True`                                                                                                                                                                     |
| Lưu trạng thái (Checkpoint)     | Lưu tệp trạng thái JSON gắn với dữ liệu nguồn (ghi nhận topic, mã băm SHA-256 kiểm tra toàn vẹn tệp CSV và vị trí bản ghi tiếp theo), cập nhật an toàn qua tệp tạm để tránh mất hoặc hỏng trạng thái khi dừng đột ngột |

`transaction_id` ổn định giúp tầng Silver khử trùng khi gửi lại, còn checkpoint giúp Producer chạy tiếp đúng vị trí sau khi dừng.

#### b. Kafka Broker

Đóng vai trò hàng đợi trung gian lưu sự kiện theo offset để Spark tiêu thụ độc lập.

| Thông số        | Giá trị                                                                                                                                                      |
| :-------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Chế độ vận hành | KRaft (cơ chế tự quản lý cụm tích hợp sẵn của Kafka) triển khai 1 node đảm nhiệm đồng thời vai trò truyền/lưu message (broker) và điều phối cụm (controller) |
| Topic           | `credit-card-transactions` (1 partition, replication factor = 1)                                                                                             |
| Cổng kết nối    | `29092` (nội bộ Docker), `9092` (host), `9093` (controller)                                                                                                  |
| Lưu trữ         | Docker volume `kafka_data`                                                                                                                                   |

#### c. Spark Structured Streaming

Chạy 2 streaming query song song trong một job với chu kỳ trigger 5 giây, sử dụng `spark.sql.ansi.enabled=false` (để dữ liệu sai kiểu chuyển thành `NULL` và đi vào `rejected/` thay vì làm crash job) và múi giờ `Asia/Ho_Chi_Minh`:

- **Query 1 (Bronze):** Đọc từ Kafka (`startingOffsets=earliest`) và ghi nguyên trạng xuống `/credit_card/bronze/` dạng Parquet kèm metadata (`topic`, `partition`, `offset`, `timestamp`).
- **Query 2 (Silver):** Đọc từ Bronze (chỉ các file đã commit trong `_spark_metadata`), parse JSON, chuẩn hóa ngày (`dd/MM/yyyy`) và giờ (`HH:mm:ss`), khử trùng theo `transaction_id`, tách thành 2 luồng `transactions/` (hợp lệ, có quy đổi VNĐ) và `rejected/` (vi phạm quy tắc), ghi `coalesce(1)` theo partition `process_date=YYYY-MM-DD`, sau đó cập nhật `max_offset` vào bảng `streaming_progress` trên PostgreSQL.
- **Chống ghi trùng khi khởi động lại:** `foreachBatch` chỉ đảm bảo _at-least-once_, nên khi khởi động job nạp toàn bộ `transaction_id` đã có từ cả `transactions/` và `rejected/` vào tập `written_ids` trên driver để lọc `left_anti` trước khi ghi.

#### d. Module tỷ giá

Tách biệt hoàn toàn việc lấy tỷ giá khỏi luồng streaming để tránh gọi mạng cho từng giao dịch.

| Thông số                | Giá trị / Cơ chế                                                                       |
| :---------------------- | :------------------------------------------------------------------------------------- |
| Nguồn chính             | XML API của Vietcombank (ưu tiên tỷ giá chuyển khoản `Transfer`, dự phòng `Sell`)      |
| Nguồn dự phòng          | Web scraping bằng BeautifulSoup (trích xuất dữ liệu JSON tỷ giá nhúng trong trang web) |
| Timeout / Lịch cập nhật | 15 giây / mỗi giờ qua Airflow                                                          |
| Lưu trữ & Cache         | Lưu lịch sử vào PostgreSQL (`exchange_rate`); Spark cache trên driver với TTL 60 giây  |

Lúc khởi động, nếu PostgreSQL chưa có tỷ giá hoặc không kết nối được, Spark dừng ngay để tránh ghi bản ghi thiếu `Amount_VND`. Khi đang chạy mà PostgreSQL gián đoạn, Spark tiếp tục dùng tỷ giá trong cache và ghi cảnh báo (cảnh báo thêm nếu tỷ giá cũ hơn 1 ngày).

#### e. Hadoop HDFS

Lưu trữ toàn bộ 3 tầng dữ liệu và checkpoint của Spark dưới thư mục gốc `/credit_card` với `dfs.replication=1` (phù hợp cụm 1 DataNode). Dữ liệu Silver của các ngày đã qua được gộp còn 1 file CSV/ngày/bảng để hạn chế vấn đề nhiều file nhỏ (_small files_).

#### f. PostgreSQL

Quản lý 2 database độc lập trên cùng container `postgres`:

- `airflow`: Metadata nội bộ của Apache Airflow.
- `credit_card`: Gồm 3 bảng (`exchange_rate`, `app_config`, `streaming_progress`) phục vụ tra cứu tỷ giá, lưu ngưỡng phân tích và theo dõi tiến độ xử lý Silver.

#### g. Apache Airflow

Điều phối toàn bộ tác vụ định kỳ bằng `LocalExecutor` (múi giờ `Asia/Ho_Chi_Minh`). Mọi task đều cấu hình `retries=1`, `retry_delay=2 phút` và `on_failure_callback` gửi cảnh báo (tên DAG, task, run ID, link log) qua Telegram Bot.

| DAG                                | Lịch chạy                  | Nhiệm vụ chính                                                                                                         |
| :--------------------------------- | :------------------------- | :--------------------------------------------------------------------------------------------------------------------- |
| `credit_card_exchange_rate_hourly` | `0 * * * *` (mỗi giờ)      | Gọi `fetch_exchange_rate.py` lấy tỷ giá USD/VND và lưu vào PostgreSQL                                                  |
| `credit_card_daily_pipeline`       | `5 0 * * *` (00:05 GMT+7)  | Chuỗi 4 task tuần tự: `check_silver_readiness` → `reconcile_source_and_silver` → `run_daily_report` → `compact_silver` |
| `update_analysis_config`           | Chạy tay (`schedule=None`) | Nhận tham số từ form Trigger DAG, kiểm tra hợp lệ và cập nhật bảng `app_config`                                        |

Chi tiết 4 task trong `credit_card_daily_pipeline`:

1. **`check_silver_readiness` (`PythonSensor`, `mode=reschedule`, `poke_interval=15s`, `timeout=30 phút`):** Chụp `end_offsets` hiện tại của Kafka vào XCom và đợi `streaming_progress` trên PostgreSQL đạt tới mốc đó.
2. **`reconcile_source_and_silver` (`reconcile.py`):** Đối soát Bronze (tới đúng mốc offset đã chụp) với Silver (`transactions` + `rejected`) về số dòng, tập `transaction_id`, tổng `Amount_USD` và số bản ghi `Amount_USD` không hợp lệ. Nếu lệch sẽ fail và chặn tạo báo cáo.
3. **`run_daily_report` (`daily_report.py`):** Tạo 3 bảng doanh thu Merchant và 4 bảng thống kê gian lận; ghi ra thư mục tạm ẩn rồi mới đổi tên thay thế để đảm bảo an toàn khi Power BI đang đọc.
4. **`compact_silver` (`compact_silver.py`):** Gộp các partition `process_date < hôm nay` có từ 2 file CSV trở lên thành 1 file/bảng/ngày, kiểm tra khớp số dòng, số `transaction_id` duy nhất và thứ tự cột trước khi thay thế.

#### h. Power BI Desktop, WebHDFS và Nginx Proxy

Power BI Desktop đọc trực tiếp file CSV từ HDFS qua WebHDFS (`http://localhost:9870`, xác thực `Anonymous`, bấm **Refresh** để cập nhật). Khi NameNode chuyển hướng yêu cầu tải block dữ liệu sang `datanode:9864`, container `datanode-proxy` (Nginx trên cổng `9864`) làm reverse proxy chuyển tiếp vào DataNode trong mạng Docker để máy host truy cập được mà không cần cấu hình file `hosts`.

---

## 3. Thiết kế dữ liệu và lưu trữ

### 3.1. Cấu trúc thư mục HDFS

```text
/credit_card/
├── _checkpoints/
│   ├── bronze/                       # Checkpoint streaming Query 1
│   └── silver/                       # Checkpoint streaming Query 2
├── bronze/
│   ├── _spark_metadata/              # Nhật ký commit của Spark file sink
│   └── part-*.snappy.parquet         # Dữ liệu Kafka nguyên trạng (100%)
├── transactions/
│   └── process_date=YYYY-MM-DD/      # Giao dịch hợp lệ (CSV)
│       ├── _SUCCESS
│       └── part-*.csv
├── rejected/
│   └── process_date=YYYY-MM-DD/      # Giao dịch bị loại (CSV)
│       ├── _SUCCESS
│       └── part-*.csv
└── reports/                          # Tầng Gold (mỗi thư mục 1 file CSV)
    ├── merchant_daily/
    ├── merchant_monthly/
    ├── merchant_yearly/
    ├── fraud_by_merchant/
    ├── fraud_by_city/
    ├── fraud_by_hour/
    └── fraud_by_card/
```

| Đường dẫn                     | Định dạng                       | Phân vùng                            | Nội dung                                                                        |
| :---------------------------- | :------------------------------ | :----------------------------------- | :------------------------------------------------------------------------------ |
| `/credit_card/bronze`         | Parquet                         | Không phân vùng                      | 100% payload JSON gốc từ Kafka kèm `topic`, `partition`, `offset`, `timestamp`  |
| `/credit_card/transactions`   | CSV (`header=True, escape='"'`) | Hive-style `process_date=YYYY-MM-DD` | Giao dịch hợp lệ đã chuẩn hóa thời gian, phân loại mua/hoàn tiền và quy đổi VNĐ |
| `/credit_card/rejected`       | CSV (`header=True, escape='"'`) | Hive-style `process_date=YYYY-MM-DD` | Giao dịch gian lận, lỗi POS hoặc sai định dạng kèm lý do loại và JSON gốc       |
| `/credit_card/reports/*`      | CSV (`header=True, escape='"'`) | Không phân vùng (1 file/bảng)        | 3 bảng thống kê doanh thu cửa hàng và 4 bảng thống kê tỷ lệ gian lận            |
| `/credit_card/_checkpoints/*` | Metadata Spark                  | Không phân vùng                      | Offset và trạng thái micro-batch phục vụ khôi phục 2 luồng streaming            |

### 3.2. Thiết kế lược đồ dữ liệu

#### 3.2.1. Dữ liệu đầu vào (CSV) và tầng Bronze

File CSV đầu vào gồm 15 cột chuỗi:

| Nhóm trường   | Tên cột CSV                                                      | Mô tả                                                                                                                |
| :------------ | :--------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------- |
| Định danh thẻ | `User`, `Card`                                                   | Mã người dùng và số thứ tự thẻ của người dùng đó                                                                     |
| Thời gian     | `Year`, `Month`, `Day`, `Time`                                   | Ngày giao dịch và giờ định dạng `HH:MM`                                                                              |
| Giao dịch     | `Amount`, `Use Chip`                                             | Số tiền USD có ký tự `$` (số âm là hoàn tiền) và phương thức (`Swipe`, `Chip`, `Online`)                             |
| Cửa hàng      | `Merchant Name`, `Merchant City`, `Merchant State`, `Zip`, `MCC` | Mã cửa hàng (chuỗi số nguyên có dấu đến 19 chữ số), địa điểm (`ONLINE` được phép trống `State`/`Zip`), mã ngành hàng |
| Trạng thái    | `Errors?`, `Is Fraud?`                                           | Thông báo lỗi POS (ví dụ `Insufficient Balance`) và cờ gian lận (`Yes`/`No`)                                         |

Producer bổ sung trường `transaction_id` trước khi đẩy lên Kafka. Tầng **Bronze** lưu nguyên trạng mỗi message gồm 5 cột: `value` (STRING – chuỗi JSON gồm 15 trường CSV + `transaction_id`), `topic` (STRING), `partition` (INT), `offset` (BIGINT), `timestamp` (TIMESTAMP).

#### 3.2.2. Dữ liệu tầng Silver (`transactions` và `rejected`)

Các bản ghi từ Bronze được lọc trùng theo `transaction_id` (ưu tiên message có `partition`, `offset` nhỏ hơn; nếu thiếu ID hoặc JSON hỏng sẽ băm SHA-256 của `raw_value` hoặc `topic-partition-offset`), sau đó phân loại theo thứ tự ưu tiên:

1. **`FRAUD`**: `Is Fraud?` = `Yes` (không phân biệt hoa thường).
2. **`ERROR`**: Cột `Errors?` khác rỗng.
3. **`INVALID`**: `Transaction_Date`, `Transaction_Time`, `Amount_USD` bị `NULL` hoặc trống bất kỳ trường bắt buộc nào trong `{User, Card, Merchant_Name, Merchant_City, MCC}`.

Cả hai bảng `transactions` (27 cột) và `rejected` (24 cột) dùng chung **19 cột cơ sở** và **3 cột mở rộng cuối bảng** (`transaction_id`, `Zip`, `Transaction_Type`):

| Nhóm cột                              | Tên cột và kiểu dữ liệu                                                                                                                                                                                                                                                                                                                                                 | Ý nghĩa                                                                                                                               |
| :------------------------------------ | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------ |
| **19 cột cơ sở** (chung)              | `User`, `Card`, `Merchant_Name`, `Merchant_City`, `Merchant_State`, `Use_Chip`, `MCC`, `Errors`, `Is_Fraud` (`STRING`); `Transaction_Date` (`STRING`, `dd/MM/yyyy`); `Transaction_Time` (`STRING`, `HH:mm:ss`); `Amount_USD` (`DECIMAL(18,2)`); `Year`, `Month`, `Day`, `Hour` (`INT`); `Day_Of_Week` (`STRING`); `Is_Weekend` (`BOOLEAN`); `Received_At` (`TIMESTAMP`) | Thông tin giao dịch đã chuẩn hóa, tách trường thời gian phục vụ phân tích và giữ `Merchant_Name` dạng chuỗi để tránh mất độ chính xác |
| **5 cột tỷ giá** (chỉ `transactions`) | `Exchange_Rate` (`DOUBLE`), `Amount_VND` (`DOUBLE`), `Rate_Date` (`STRING`, `YYYY-MM-DD`), `Rate_Source` (`STRING`: `API`/`WEB_SCRAPING`), `Processed_At` (`TIMESTAMP`)                                                                                                                                                                                                 | Quy đổi VNĐ theo công thức `round(Amount_USD * Exchange_Rate, 0)` và ghi nhận nguồn/thời điểm xử lý                                   |
| **1 cột lý do** (chỉ `rejected`)      | `Reject_Reason` (`STRING`)                                                                                                                                                                                                                                                                                                                                              | Nhận một trong 3 giá trị: `FRAUD`, `ERROR`, `INVALID`                                                                                 |
| **3 cột mở rộng** (chung)             | `transaction_id` (`STRING`), `Zip` (`STRING`), `Transaction_Type` (`STRING`)                                                                                                                                                                                                                                                                                            | Mã định danh duy nhất, mã bưu chính gốc, loại giao dịch (`PURCHASE` nếu `Amount_USD >= 0`, `RETURN` nếu `< 0`, `NULL` nếu lỗi)        |
| **1 cột JSON gốc** (chỉ `rejected`)   | `Raw_Value` (`STRING`)                                                                                                                                                                                                                                                                                                                                                  | Chuỗi JSON gốc từ Kafka (đã escape `\r`, `\n` để đảm bảo 1 bản ghi = 1 dòng CSV)                                                      |

#### 3.2.3. Dữ liệu tầng Gold (`reports`)

Tầng Gold đọc toàn bộ dữ liệu Silver đã khử trùng để tạo 2 nhóm báo cáo CSV:

- **Nhóm doanh thu cửa hàng** (đọc từ `transactions/`):
  - `merchant_daily` – khóa nhóm `(Year, Month, Day, Merchant_Name)`
  - `merchant_monthly` – khóa nhóm `(Year, Month, Merchant_Name)`
  - `merchant_yearly` – khóa nhóm `(Year, Merchant_Name)`
  - Các chỉ số tính toán (với hoàn tiền là `Transaction_Type = 'RETURN'`):
    - Doanh thu ròng: `Net_VND = Total_VND = round(sum(Amount_VND), 0)`, `Net_USD = Total_USD = round(sum(Amount_USD), 2)` *(giữ cặp `Total_*` để tương thích dashboard)*.
    - Doanh thu gộp (chỉ giao dịch mua): `Gross_VND`, `Gross_USD`.
    - Giá trị hoàn tiền: `Return_VND`, `Return_USD` (giá trị âm hoặc `0`).
    - Số lượng giao dịch: `Transaction_Count` (`BIGINT`), `Purchase_Count` (`BIGINT`), `Return_Count` (`BIGINT`).

- **Nhóm thống kê gian lận** (hợp nhất `transactions/` và `rejected/`):
  - `fraud_by_merchant` (theo `Merchant_Name`), `fraud_by_city` (theo `Merchant_City`), `fraud_by_hour` (theo `Hour`), `fraud_by_card` (theo `User`, `Card`).
  - Các chỉ số chung: `Total_Transactions` (`BIGINT` – tổng cả hợp lệ và bị loại), `Fraud_Count` (`BIGINT` – số dòng có `Reject_Reason = 'FRAUD'`), `Fraud_Rate` (`DOUBLE` = `round(Fraud_Count / Total_Transactions, 6)`).

#### 3.2.4. Cơ sở dữ liệu PostgreSQL (`credit_card`)

```mermaid
erDiagram
    exchange_rate {
        TIMESTAMPTZ fetched_at PK
        DATE rate_date
        NUMERIC usd_vnd
        VARCHAR source
        TEXT published_at
    }
    app_config {
        VARCHAR config_key PK
        NUMERIC config_value
        TEXT description
        TIMESTAMPTZ updated_at
        VARCHAR updated_by
    }
    streaming_progress {
        TEXT topic PK
        INT kafka_partition PK
        BIGINT max_offset
        BIGINT silver_batch_id
        TIMESTAMPTZ updated_at
    }
```

- `app_config` được khởi tạo sẵn 3 ngưỡng mặc định: `burst_window_minutes = 10`, `burst_min_transactions = 3`, `large_amount_percentile = 0.95`.
- `streaming_progress` được tự động tạo khi `streaming_job.py` khởi động và cập nhật bằng hàm `GREATEST` để offset không bao giờ bị ghi lùi khi batch chạy lại.

---

## 4. Cài đặt và triển khai

### 4.1. Môi trường và phiên bản

#### Yêu cầu trên máy trạm (Host)

| Phần mềm         | Vai trò                                                                                |
| :--------------- | :------------------------------------------------------------------------------------- |
| Docker Desktop   | Chạy toàn bộ cụm dịch vụ backend trong container (Windows cần bật WSL2)                |
| Power BI Desktop | Đọc dữ liệu CSV qua WebHDFS (`localhost:9870`, `localhost:9864`) và hiển thị dashboard |
| Trình duyệt web  | Truy cập Airflow UI (`localhost:8080`) và HDFS NameNode UI (`localhost:9870`)          |

#### Các dịch vụ Docker (`docker-compose.yml`)

| Service             | Thành phần                                                              | Image                                             | Cổng                                         | Volume / Mount                     |
| :------------------ | :---------------------------------------------------------------------- | :------------------------------------------------ | :------------------------------------------- | :--------------------------------- |
| `kafka`             | Apache Kafka (KRaft)                                                    | `apache/kafka:3.9.0`                              | `9092:9092` (host); `29092`, `9093` (nội bộ) | `kafka_data`                       |
| `namenode`          | HDFS NameNode                                                           | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | `9870:9870`, `9000:9000`                     | `hadoop_namenode`                  |
| `datanode`          | HDFS DataNode                                                           | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | `9864` (nội bộ)                              | `hadoop_datanode`                  |
| `datanode-proxy`    | Nginx Reverse Proxy                                                     | `nginx:alpine`                                    | `9864:9864`                                  | `./datanode-proxy.conf`            |
| `postgres`          | PostgreSQL 16                                                           | `postgres:16-alpine`                              | `5432:5432` (qua `POSTGRES_PORT`)            | `postgres_data`, `./postgres/init` |
| `airflow-init`      | Migrate DB & tạo user admin                                             | Build từ `apache/airflow:2.10.5-python3.12`       | Không mở cổng                                | `./airflow/dags`, `./`             |
| `airflow-webserver` | Airflow UI & môi trường chạy Spark/Producer (`container_name: airflow`) | Build từ `apache/airflow:2.10.5-python3.12`       | `8080:8080`                                  | `./airflow/dags`, `./`             |
| `airflow-scheduler` | Bộ lập lịch & thực thi DAG (`LocalExecutor`)                            | Build từ `apache/airflow:2.10.5-python3.12`       | Không mở cổng                                | `./airflow/dags`, `./`             |

#### Runtime và thư viện chính (`Dockerfile`, `requirements.txt`)

| Thành phần                              | Phiên bản       | Mục đích                                                              |
| :-------------------------------------- | :-------------- | :-------------------------------------------------------------------- |
| Python (container Airflow/Spark)        | 3.12            | Chạy Producer, Airflow DAG và các Spark job                           |
| OpenJDK (Airflow/Spark) / Java (Hadoop) | 17 / 8          | JVM bắt buộc cho PySpark 4.3.0 và Hadoop 3.2.1                        |
| `pyspark` & `spark-sql-kafka-0-10_2.13` | 4.3.0           | Spark Structured Streaming, batch tổng hợp, đối soát, compaction      |
| `py4j`                                  | 0.10.9.9        | Cầu nối Python – Spark JVM                                            |
| `kafka-python`                          | 2.2.15          | Kafka Producer và kiểm tra end-offset trong Airflow Sensor            |
| `psycopg2-binary`                       | 2.9.10          | Kết nối PostgreSQL từ Airflow và Spark jobs                           |
| `requests` / `beautifulsoup4`           | 2.32.5 / 4.13.5 | Gọi XML API, web scraping tỷ giá Vietcombank và gửi cảnh báo Telegram |

### 4.2. Quy trình vận hành và kiểm thử

1. **Khởi động cụm dịch vụ:** `docker compose up -d` (đợi ~20–30 giây để NameNode thoát SafeMode và Airflow sẵn sàng).
2. **Tạo Kafka topic (chạy 1 lần):**
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic credit-card-transactions --partitions 1 --replication-factor 1
   ```
3. **Lấy tỷ giá ban đầu:** Truy cập Airflow UI (`http://localhost:8080`, `admin`/`admin`), bật và trigger DAG `credit_card_exchange_rate_hourly` (hoặc chạy `python spark_jobs/fetch_exchange_rate.py` trong container `airflow`).
4. **Chạy luồng real-time:** Mở 2 terminal trong container `airflow`, khởi chạy `python spark_jobs/streaming_job.py` trước ~15 giây rồi chạy `python kafka/producer.py`.
5. **Tổng hợp báo cáo & trực quan hóa:** Bật (hoặc trigger tay) DAG `credit_card_daily_pipeline`, sau đó mở file `.pbix` trên Power BI Desktop và bấm **Refresh**.
6. **Kiểm thử tự động:** Dự án có 8 bộ unit test trong `spark_jobs/tests/` kiểm tra logic streaming, đối soát, báo cáo, compaction, cấu hình ngưỡng, tiến độ offset và cảnh báo Telegram:
   ```bash
   docker exec airflow bash -c "cd /opt/airflow/project/spark_jobs && python -m unittest discover -s tests -v"
   ```

---

## 5. Phân tích dữ liệu

_(Phần này tổng hợp biểu đồ và nhận xét từ Power BI Desktop nhằm trả lời 10 câu hỏi phân tích trong đề bài)_:

1. **Phân bố giao dịch theo khung giờ:** Thời điểm nào trong ngày có nhiều giao dịch nhất và các khung giờ bất thường.
2. **Doanh thu theo thành phố:** Thành phố có tổng giá trị giao dịch cao nhất và mối liên hệ với quy mô dân số/vị trí địa lý.
3. **Hiệu suất theo cửa hàng (Merchant):** Các merchant dẫn đầu về số lượng và tổng giá trị giao dịch.
4. **Điểm nóng gian lận theo địa bàn và cửa hàng:** Thành phố/merchant có tỷ lệ fraud cao bất thường.
5. **Giao dịch liên tiếp trong thời gian ngắn (Burst):** Người dùng phát sinh nhiều giao dịch trong cửa sổ thời gian ngắn (tham chiếu ngưỡng `burst_window_minutes`, `burst_min_transactions` từ `app_config`).
6. **Giao dịch giá trị lớn:** Thời điểm và địa điểm thường xuất hiện giao dịch vượt phân vị `large_amount_percentile`.
7. **Xu hướng gian lận:** Đặc trưng của các giao dịch bị gắn cờ fraud theo giờ, merchant, thành phố và loại thẻ.
8. **So sánh ngày thường và cuối tuần:** Sự khác biệt về tần suất và giá trị giao dịch giữa `Is_Weekend = true/false`.
9. **Người dùng rủi ro cao:** Các tài khoản có số lần gặp lỗi POS hoặc bị gắn cờ fraud vượt mức trung bình.
10. **Đề xuất cải tiến:** Biện pháp giảm tỷ lệ gian lận và tối ưu vận hành hệ thống dựa trên kết quả phân tích.

---

## 6. Kết luận

### 6.1. Kết quả đạt được

Hệ thống đã hoàn thiện pipeline đầu cuối **CSV → Kafka → Spark Structured Streaming → HDFS → Airflow → Power BI** đóng gói hoàn chỉnh bằng Docker Compose, đáp ứng đầy đủ yêu cầu xử lý thời gian thực và tổng hợp định kỳ. Các cơ chế đảm bảo độ tin cậy dữ liệu như lưu thô tầng Bronze, khử trùng theo `transaction_id`, đối soát Bronze–Silver theo mốc Kafka offset, ghi báo cáo qua staging và gộp file nhỏ cuối ngày đã được triển khai và kiểm chứng bằng unit test.

### 6.2. Hạn chế

- **Khả năng mở rộng cụm:** Cụm hiện chạy 1 Kafka broker (1 partition) và 1 HDFS DataNode (`replication=1`), phù hợp phạm vi đồ án nhưng chưa chịu lỗi ở mức phần cứng.
- **Bộ nhớ khử trùng:** Tập `written_ids` được giữ trong RAM của Spark driver nên sẽ tốn bộ nhớ khi lượng giao dịch lịch sử tăng lớn theo năm.
- **Cập nhật Dashboard:** Power BI Desktop đọc CSV qua WebHDFS và cần bấm **Refresh** thủ công, chưa hỗ trợ cập nhật tự động theo từng giây (_DirectQuery/Push_).

### 6.3. Hướng phát triển

- Mở rộng cụm Kafka (nhiều broker, nhiều partition theo key `User-Card`) và HDFS (nhiều DataNode với `replication=3`).
- Ghi song song dữ liệu Silver sang cơ sở dữ liệu phân tích/quan hệ (PostgreSQL hoặc ClickHouse) để Power BI dùng chế độ DirectQuery theo thời gian thực và thay thế việc giữ toàn bộ `written_ids` trên RAM driver.
- Tích hợp mô hình học máy (Machine Learning) phát hiện gian lận và cảnh báo giao dịch bất thường (burst, giá trị lớn) trực tiếp trong luồng Spark Streaming.

### 6.4. Tài liệu tham khảo

- Apache Kafka Documentation: https://kafka.apache.org/documentation/
- Apache Spark Structured Streaming Programming Guide: https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- Apache Hadoop HDFS & WebHDFS Documentation: https://hadoop.apache.org/docs/stable/
- Apache Airflow Documentation: https://airflow.apache.org/docs/
- Microsoft Power BI Documentation: https://learn.microsoft.com/en-us/power-bi/
