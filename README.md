# lab-odap — Credit Card Real-time & Batch Data Pipeline

Pipeline thu thập, xử lý giao dịch thẻ tín dụng theo thời gian thực và tổng hợp báo cáo định kỳ:
**CSV → Kafka → PySpark Structured Streaming → HDFS → Airflow → Power BI**.

```text
CSV -> producer.py -> Kafka
                        |  streaming_job.py (query 1: lưu nguyên trạng)
                        v
                 /credit_card/bronze/ (Parquet, dữ liệu thô 100%)
                        |  streaming_job.py (query 2: lọc trùng, tách lỗi, đổi VND)
                        |-- /credit_card/transactions/process_date=YYYY-MM-DD/ (hợp lệ, có VND)
                        |-- /credit_card/rejected/process_date=YYYY-MM-DD/     (FRAUD / ERROR / INVALID, kèm giá trị gốc)
                        +-- PostgreSQL (bảng streaming_progress: max Kafka offset đã xử lý)

Vietcombank -> Airflow (mỗi giờ) -> PostgreSQL (bảng exchange_rate) -> streaming_job.py
transactions + rejected -> daily_report.py -> /credit_card/reports/
                                                merchant_{daily,monthly,yearly}/
                                                fraud_by_{merchant,city,hour,card}/
                                     |
        Power BI <-- WebHDFS (9870) + Nginx Proxy (9864)
```


---

## 1. Cài đặt & Khởi động (làm 1 lần)

Toàn bộ cụm dịch vụ (`kafka`, `namenode`, `datanode`, `datanode-proxy`, `postgres`, `airflow`) đã được cấu hình sẵn trong `docker-compose.yml` với hostname cố định. Các thành viên **không cần** cài tay Java, Hadoop/`winutils.exe`, Python `venv` trên máy host hay sửa file `hosts` của Windows.

- **Phần mềm cần có:** **Docker Desktop** (đã bật WSL2/Ubuntu) và **Power BI Desktop**.
- **Khởi động hệ thống:** Mở terminal tại thư mục dự án và chạy:

```bash
docker compose up -d
```

*(Đợi khoảng **20–30 giây** để HDFS NameNode thoát chế độ SafeMode và Airflow khởi động xong).*

---

## 2. Hướng dẫn chạy Pipeline từ đầu

### Bước 1: Lấy tỷ giá USD/VND qua Airflow
1. Truy cập Airflow UI tại [http://localhost:8080](http://localhost:8080) (tài khoản mặc định: `admin` / `admin`).
2. Bật công tắc (Unpause) ở cả hai DAG. **`credit_card_exchange_rate_hourly`** cập nhật tỷ giá mỗi giờ theo múi giờ `Asia/Ho_Chi_Minh`; lần chạy đầu, bấm **Trigger DAG (`▶`)** để lấy tỷ giá ngay. Tỷ giá được lưu vào PostgreSQL (bảng `exchange_rate`).
3. **`credit_card_daily_pipeline`** chạy báo cáo độc lập lúc **00:05 giờ Việt Nam**. Lỗi lấy tỷ giá không chặn báo cáo.
4. Ở lần chạy đầu, tạo topic Kafka (Spark không khởi động được nếu topic chưa tồn tại):
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic credit-card-transactions --partitions 1 --replication-factor 1
   ```

### Bước 2: Chạy Spark Streaming và Kafka Producer
- **Terminal 1** — Bật Spark Streaming và **đợi khoảng 15–20 giây** cho Spark khởi động xong:
  ```bash
  docker exec -it airflow bash -c "cd /opt/airflow/project && python spark_jobs/streaming_job.py"
  ```
- **Terminal 2** — Giữ nguyên Terminal 1 đang chạy, mở terminal thứ 2 để đẩy giao dịch từ CSV vào Kafka (delay 1–5s/dòng):
  ```bash
  docker exec -it airflow bash -c "cd /opt/airflow/project && python kafka/producer.py"
  ```
- Producer thêm `transaction_id` SHA-256 ổn định từ nội dung mỗi dòng và dùng `User-Card` làm Kafka key. Sau khi Kafka xác nhận một dòng, Producer lưu tiến độ vào `User0_credit_card_transactions.csv.producer-state.json`.
- Nếu dừng Producer bằng `Ctrl + C`, lần chạy sau tiếp tục từ dòng kế tiếp chưa gửi. Khi đã gửi hết file, chạy lại sẽ không gửi lại dữ liệu; muốn phát lại, cần xóa checkpoint Producer và reset topic/output theo mục 4.
- Khi đã nạp đủ dữ liệu, nhấn `Ctrl + C` ở cả 2 terminal để dừng. Spark tiếp tục từ checkpoint trên HDFS khi được khởi động lại; batch bị chạy lại không ghi trùng vì Silver lọc theo `transaction_id`.
- **Chạy nhanh không delay (tùy chọn):**
  ```bash
  docker exec -it -e MIN_DELAY_SECONDS=0 -e MAX_DELAY_SECONDS=0 airflow bash -c "cd /opt/airflow/project && python kafka/producer.py"
  ```

### Bước 3: Tổng hợp báo cáo trên Airflow
1. Quay lại [http://localhost:8080](http://localhost:8080), mở DAG **`credit_card_daily_pipeline`**.
2. DAG chạy tự động lúc 00:05 giờ Việt Nam. Đầu tiên, readiness chụp end-offset Kafka một lần rồi chờ Silver xử lý tới đúng mốc đó (tối đa 30 phút, sensor dùng `reschedule`). Nếu hết thời gian hoặc offset không đạt, DAG fail và không chạy báo cáo.
3. Job đối soát chỉ xét Bronze tới mốc offset đã chụp, so `transaction_id`, số dòng, số tiền USD và số Amount không parse được với Silver. Đối soát lệch sẽ fail và chặn báo cáo.
4. Sau khi đối soát thành công, DAG tạo báo cáo Merchant/fraud, rồi compact các partition Silver `process_date` đã qua thành một CSV mỗi bảng/ngày. Không compact ngày hiện tại, Bronze hoặc checkpoint.
5. Muốn chạy lại thủ công, bấm **Trigger DAG (`▶`)**. Bật Streaming trước; nếu Spark chưa chạy tới mốc Kafka thì readiness sẽ đợi rồi timeout.

Compaction chỉ xử lý thư mục `process_date=YYYY-MM-DD` có từ hai file dữ liệu trở lên; thư mục staging/backup bắt đầu bằng `_`, và job xác minh số dòng, số ID khác nhau cùng thứ tự cột trước khi thay dữ liệu. Dữ liệu Silver cũ nằm trực tiếp ở `transactions/` hoặc `rejected/` (không có partition ngày) được giữ nguyên; muốn chuyển toàn bộ sang layout mới thì cần reset/replay sau khi nhóm đồng ý, không tự xóa dữ liệu cũ.

### Cập nhật ngưỡng phân tích (Admin)
1. Trong Airflow UI, mở DAG **`update_analysis_config`** và bấm **Trigger DAG (`▶`)**.
2. Điền `burst_window_minutes` (số nguyên >= 1), `burst_min_transactions` (số nguyên >= 2), và `large_amount_percentile` (số từ 0 đến dưới 1) trong form.
3. Task ghi nguyên bộ giá trị vào PostgreSQL `app_config`. Giá trị mặc định là `10`, `3`, `0.95`; cập nhật không cần sửa code.

### Cảnh báo Telegram (E14)
Thêm `TELEGRAM_BOT_TOKEN` và `TELEGRAM_CHAT_ID` vào file `.env` ở thư mục gốc. Không commit file `.env`. DAG task thất bại sẽ gửi tên DAG/task, run ID và link log; nếu thiếu cấu hình hoặc Telegram từ chối yêu cầu, callback báo lỗi trong log Airflow.
Sau khi cập nhật `.env`, áp dụng lại biến môi trường cho Airflow:
```bash
docker compose up -d --force-recreate airflow-webserver airflow-scheduler
```

### Bước 4: Xem Dashboard trên Power BI Desktop
1. Mở file `.pbix` trong thư mục dự án bằng **Power BI Desktop**.
2. Bấm nút **Refresh** trên tab **Home** để tải số liệu mới nhất từ HDFS.
   *(Nếu Power BI hỏi xác thực cho `http://localhost:9870` hoặc `http://localhost:9864`, chọn **Anonymous** → **Connect**).*

---

## 3. Kịch bản Demo lúc thuyết trình

- **Cách 1 — Xem nhanh Dashboard có sẵn:** Mở trực tiếp file `.pbix` bằng Power BI Desktop (đã lưu sẵn ~310 giao dịch mẫu, đủ số liệu cho cả 3 trang *Overview*, *Fraud & Anomaly Detection* và *Merchant Summary* mà không cần bật Docker).
- **Cách 2 — Demo Real-time trực tiếp (20 giây):**
  1. Mở sẵn file `.pbix` và ghi nhớ con số **Total Transactions**.
  2. Chạy song song 2 lệnh ở **Bước 2** (`streaming_job.py` chạy trước ~15s, sau đó bật `producer.py` thêm ~15s rồi bấm `Ctrl + C`).
  3. Bấm **Refresh** trên Power BI để quan sát số lượng giao dịch và các biểu đồ tự động tăng lên.
- **Cách 3 — Demo Batch Orchestration trên Airflow:**
  1. Vào [http://localhost:8080](http://localhost:8080) → mở DAG `credit_card_daily_pipeline`.
  2. Bấm **Trigger DAG (`▶`)**, chờ task `run_daily_report` chuyển sang màu xanh lá (`success`).
  3. Bấm **Refresh** trên Power BI để cập nhật các bảng tổng hợp Merchant và fraud.

---

## 4. Kiểm tra dữ liệu & Reset để chạy lại từ đầu

### Kiểm tra file trên HDFS
```bash
docker exec namenode hdfs dfs -ls -R /credit_card
docker exec namenode bash -c 'hdfs dfs -cat /credit_card/transactions/process_date=*/part-*.csv 2>/dev/null | head -n 5'
docker exec namenode bash -c 'hdfs dfs -cat /credit_card/rejected/process_date=*/part-*.csv 2>/dev/null | head -n 5'
```

Ý nghĩa cột `Reject_Reason` trong `/credit_card/rejected/`:

| Giá trị | Điều kiện phân loại |
| :--- | :--- |
| `FRAUD` | Cột `Is Fraud? = Yes` |
| `ERROR` | Cột `Errors?` có giá trị (`Insufficient Balance`, `Bad PIN`, ...) |
| `INVALID` | Ngày/giờ/số tiền sai định dạng, hoặc trống `User`, `Card`, `Merchant Name`, `Merchant City`, `MCC` *(giao dịch `ONLINE` được phép trống `Merchant State` / `Zip`)* |

Các cột được thêm ở cuối bảng Silver:

| Cột | Bảng | Ý nghĩa |
| :--- | :--- | :--- |
| `transaction_id` | cả hai | ID do producer tạo; message thiếu ID hoặc JSON hỏng thì lấy SHA-256 của chuỗi gốc |
| `Zip` | cả hai | Mã bưu chính gốc |
| `Transaction_Type` | cả hai | `RETURN` nếu số tiền < 0, ngược lại `PURCHASE`; trống nếu không đọc được số tiền |
| `Raw_Value` | `rejected/` | Chuỗi JSON gốc từ Kafka, ký tự xuống dòng được đổi thành `\n` |

Báo cáo Merchant có `Gross_*`, `Return_*`, `Net_*` (VND, USD), `Purchase_Count`, `Return_Count`. `Total_*` bằng `Net_*`, giữ lại cho dashboard cũ.

Các báo cáo fraud được ghi tại `/credit_card/reports/fraud_by_{merchant,city,hour,card}/`. Mỗi bảng có `Total_Transactions`, `Fraud_Count`, `Fraud_Rate`; mẫu số là tổng số dòng trong cả `transactions/` và `rejected/`. Theo thẻ, khóa nhóm là cả `User` và `Card`. Fraud được xác định bằng `Reject_Reason = FRAUD`.

Báo cáo được ghi vào thư mục staging trên HDFS trước. Chỉ sau khi Spark ghi xong, thư mục báo cáo cũ mới được thay thế; nếu bước ghi staging thất bại, báo cáo cũ được giữ lại. Task báo cáo cũng fail rõ ràng nếu chưa có dữ liệu `transactions/`.

### Chạy test

Trong container Airflow:
```bash
docker exec airflow bash -c "cd /opt/airflow/project/spark_jobs && python -m unittest discover -s tests -v"
```

### Xóa dữ liệu cũ để test lại từ đầu
Dừng Streaming (`Ctrl + C`) trước, sau đó chạy các lệnh dưới đây để xóa topic Kafka và dữ liệu đầu ra trên HDFS (tỷ giá nằm trong PostgreSQL nên không bị ảnh hưởng). **Luôn xóa `bronze` cùng lúc với `_checkpoints`**: nếu chỉ xóa checkpoint, Spark có thể bỏ sót dữ liệu mới ở Bronze.

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic credit-card-transactions
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic credit-card-transactions --partitions 1 --replication-factor 1
docker exec namenode hdfs dfs -rm -r -f /credit_card/_checkpoints /credit_card/bronze /credit_card/transactions /credit_card/rejected /credit_card/reports
docker exec postgres psql -U odap -d credit_card -c "DROP TABLE IF EXISTS streaming_progress;"
docker exec airflow rm -f /opt/airflow/project/User0_credit_card_transactions.csv.producer-state.json
```

`streaming_progress` phải được xóa cùng checkpoint và topic khi reset toàn bộ; nếu giữ lại, offset cũ có thể khiến readiness tưởng dữ liệu của lần chạy mới đã được xử lý. `streaming_job.py` sẽ tạo lại bảng khi khởi động. Nếu `.env` dùng `POSTGRES_USER` khác `odap`, thay tên user trong lệnh `psql`.

---

## 5. Biến môi trường & Lỗi thường gặp

### Biến môi trường (tùy chọn)

| Biến | Mặc định (trong Docker) | Dùng ở |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | `producer.py`, `streaming_job.py` |
| `KAFKA_TOPIC` | `credit-card-transactions` | `producer.py`, `streaming_job.py` |
| `STREAM_TRIGGER_SECONDS` | `5` | `streaming_job.py` (chu kỳ của cả hai query) |
| `POSTGRES_HOST` / `POSTGRES_PORT` | `postgres` / `5432` | `fetch_exchange_rate.py`, `streaming_job.py` |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | *(không đặt)* | Airflow callback gửi cảnh báo task thất bại |
| `HDFS_URL` | `hdfs://namenode:9000` | Toàn bộ Spark jobs |
| `CSV_PATH` | `User0_credit_card_transactions.csv` | `producer.py` |
| `PRODUCER_STATE_PATH` | `<CSV_PATH>.producer-state.json` | `producer.py` checkpoint vị trí gửi |
| `MIN_DELAY_SECONDS` / `MAX_DELAY_SECONDS` | `1` / `5` | `producer.py` |
| `LOOP` | `false` | `producer.py` (`true` = lặp lại file liên tục) |

### Xử lý lỗi thường gặp

| Lỗi | Cách xử lý nhanh |
| :--- | :--- |
| Spark không nhận được dữ liệu từ Kafka | Kiểm tra topic đã được tạo (Bước 1) và `streaming_job.py` còn chạy. Thứ tự bật không quan trọng: lần đầu Spark đọc từ message cũ nhất |
| `[ERROR] Chưa có tỷ giá trong PostgreSQL` | Chạy DAG `credit_card_exchange_rate_hourly`, hoặc `python spark_jobs/fetch_exchange_rate.py` trong container `airflow` |
| `[WARN] Tỷ giá ... đã cũ` | Kiểm tra log task `fetch_exchange_rate` trong DAG `credit_card_exchange_rate_hourly` |
| `UnknownTopicOrPartitionException` | Topic chưa được tạo, xem Bước 1 |
| `... chứa dữ liệu cũ không có transaction_id` | Reset dữ liệu theo mục 4 |
| Báo cáo Merchant/fraud chưa cập nhật | Mở DAG `credit_card_daily_pipeline`, bấm **Trigger DAG (`▶`)**, rồi refresh Power BI sau khi task thành công |
| Readiness timeout | Kiểm tra Streaming còn chạy, Kafka topic đúng, và PostgreSQL có dòng `streaming_progress` cho các partition cần thiết |
| Không nhận được Telegram alert | Kiểm tra `TELEGRAM_BOT_TOKEN`/`TELEGRAM_CHAT_ID` trong `.env`, rồi recreate Airflow webserver và scheduler |
| `UnresolvedAddressException` / `400 Bad Request` | Chạy `docker compose ps` kiểm tra `datanode-proxy` đang chạy; chọn quyền **Anonymous** trên Power BI |
| Dữ liệu bị trùng dòng | Bronze giữ mọi message kể cả bản trùng là đúng thiết kế; Silver không được trùng `transaction_id` |
