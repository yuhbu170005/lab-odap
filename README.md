# lab-odap

Pipeline xử lý giao dịch thẻ tín dụng theo thời gian thực:
Kafka → PySpark Structured Streaming → HDFS (→ Power BI, Airflow: chưa làm).

```
CSV -> kafka/producer.py -> Kafka -> spark_jobs/streaming_job.py -+-> HDFS /credit_card/transactions/  (hợp lệ, có VND)
                                            ^                     +-> HDFS /credit_card/rejected/      (FRAUD / ERROR / INVALID)
                                            | tỷ giá mới nhất
Vietcombank (API, lỗi thì Web Scraping) -> spark_jobs/fetch_exchange_rate.py -> HDFS /credit_card/exchange_rate/
HDFS transactions -> spark_jobs/daily_report.py -> HDFS /credit_card/reports/merchant_{daily,monthly,yearly}/
```

## 1. Cài đặt (làm 1 lần)

### 1.1 Phần mềm cần có

| Phần mềm                   | Ghi chú                                           |
| -------------------------- | ------------------------------------------------- |
| Python 3.10+               | Nhóm đang dùng 3.13                               |
| Java 17                    | Bắt buộc cho PySpark 4. Kiểm tra: `java -version` |
| Docker                     | Dùng để chạy Kafka và Hadoop (HDFS)               |
| winutils.exe (chỉ Windows) | Xem mục 1.3                                       |

### 1.2 Kafka và Hadoop (HDFS) bằng Docker

Mỗi người tự cài Kafka và Hadoop bằng Docker (image / docker-compose nào cũng được).
Code chỉ cần:

- **Kafka** mở cổng `localhost:9092`.
- **HDFS** namenode mở cổng `9000` (`hdfs://localhost:9000`), datanode truy cập được từ máy host.

Nếu cấu hình khác mặc định thì đổi bằng biến môi trường (mục 4).

> Lưu ý: nếu Spark báo lỗi khi ghi file lên HDFS (không kết nối được datanode) thì
> datanode cần có hostname cố định, và file `hosts` của máy phải trỏ hostname đó về
> `127.0.0.1` (Windows: `C:\Windows\System32\drivers\etc\hosts`).

### 1.3 winutils (chỉ Windows)

Spark trên Windows cần `winutils.exe`, thiếu sẽ báo lỗi
`HADOOP_HOME and hadoop.home.dir are unset`.

1. Tạo thư mục `C:\hadoop\bin`, bỏ `winutils.exe` vào (tải từ repo
   https://github.com/cdarlint/winutils, thư mục `hadoop-3.3.6/bin`).
2. Mở **Edit environment variables for your account**, ở mục **User variables**:
   - Tạo biến `HADOOP_HOME` = `C:\hadoop` (không có `\bin`).
   - Sửa biến `Path`, thêm dòng `C:\hadoop\bin`.
3. Đóng hết VS Code / terminal rồi mở lại. Kiểm tra:
   ```powershell
   echo $env:HADOOP_HOME   # C:\hadoop
   where.exe winutils      # C:\hadoop\bin\winutils.exe
   ```

`hadoop.dll` không bắt buộc (job ghi ra HDFS, không ghi ổ đĩa Windows).

### 1.4 Môi trường Python

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

### 1.5 Tạo topic Kafka

```powershell
docker exec <ten_container_kafka> /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic credit-card-transactions --partitions 1 --replication-factor 1
```

(Đường dẫn `kafka-topics.sh` tùy image; nếu Kafka tự tạo topic thì bỏ qua bước này.)

## 2. Chạy

Mỗi terminal đều kích hoạt venv trước: `.\venv\Scripts\Activate.ps1`.

```powershell
python spark_jobs\fetch_exchange_rate.py   # 1. lấy tỷ giá -> HDFS (chạy trước, mỗi ngày 1 lần)
python spark_jobs\streaming_job.py         # 2. terminal 1, chạy liên tục (lần đầu tải Kafka connector từ Maven)
python kafka\producer.py                   # 3. terminal 2, gửi từng dòng CSV, delay 1-5s
python spark_jobs\daily_report.py          # 4. thống kê theo merchant, khi đã có dữ liệu
```

- Khi producer gửi xong, streaming **đứng chờ message mới** (không in thêm batch). Đây là bình thường.
  Dừng bằng `Ctrl+C`. Chạy lại sẽ đọc tiếp từ chỗ cũ nhờ checkpoint.
- Test nhanh: tạo file CSV nhỏ (giữ dòng header) và bỏ delay:
  ```powershell
  $env:CSV_PATH="test_small.csv"; $env:MIN_DELAY_SECONDS="0"; $env:MAX_DELAY_SECONDS="0"
  python kafka\producer.py
  ```

## 3. Kiểm tra kết quả

```powershell
docker exec <ten_container_namenode> hdfs dfs -ls -R /credit_card
docker exec <ten_container_namenode> hdfs dfs -cat "/credit_card/rejected/*.csv"
```

Cột `Reject_Reason` trong `rejected/`:

| Giá trị   | Khi nào                                                                                            |
| --------- | -------------------------------------------------------------------------------------------------- |
| `FRAUD`   | `Is Fraud? = Yes`                                                                                  |
| `ERROR`   | Cột `Errors?` có giá trị (Insufficient Balance, Bad PIN, ...)                                      |
| `INVALID` | Ngày/giờ/số tiền sai định dạng, hoặc trống `User`, `Card`, `Merchant Name`, `Merchant City`, `MCC` |

`Merchant State` / `Zip` được phép trống (giao dịch ONLINE).

### Làm sạch để test lại từ đầu

Kafka giữ lại mọi message đã gửi. Mỗi lần chạy producer là gửi lại các dòng đó,
nên nếu chỉ xóa checkpoint thì streaming sẽ đọc lại **tất cả** message cũ, gây trùng dữ liệu.
Muốn test lại sạch thì dừng streaming, rồi xóa cả topic lẫn output:

```powershell
docker exec <ten_container_kafka> /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic credit-card-transactions
docker exec <ten_container_kafka> /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic credit-card-transactions --partitions 1 --replication-factor 1
docker exec <ten_container_namenode> hdfs dfs -rm -r -f /credit_card/_checkpoints/streaming_job /credit_card/transactions /credit_card/rejected /credit_card/reports
```

(Giữ lại `/credit_card/exchange_rate`.) Sau đó chạy lại streaming, rồi producer **1 lần**.

## 4. Biến môi trường (tùy chọn)

| Biến                                      | Mặc định                             | Dùng ở                                    |
| ----------------------------------------- | ------------------------------------ | ----------------------------------------- |
| `KAFKA_BOOTSTRAP_SERVERS`                 | `localhost:9092`                     | producer, streaming                       |
| `KAFKA_TOPIC`                             | `credit-card-transactions`           | producer, streaming                       |
| `HDFS_URL`                                | `hdfs://localhost:9000`              | các Spark job                             |
| `CSV_PATH`                                | `User0_credit_card_transactions.csv` | producer                                  |
| `MIN_DELAY_SECONDS` / `MAX_DELAY_SECONDS` | `1` / `5`                            | producer                                  |
| `LOOP`                                    | `false`                              | producer (`true` = gửi lại file liên tục) |

Ví dụ: `$env:HDFS_URL="hdfs://localhost:8020"; python spark_jobs\streaming_job.py`

## 5. Lỗi thường gặp

| Lỗi                                         | Cách xử lý                                                        |
| ------------------------------------------- | ----------------------------------------------------------------- |
| `HADOOP_HOME and hadoop.home.dir are unset` | Cài winutils (mục 1.3), mở lại terminal                           |
| `Python worker failed to connect`           | Chạy bằng python trong venv (đã kích hoạt venv chưa)              |
| Ghi HDFS bị lỗi kết nối datanode            | Xem lưu ý mục 1.2 (hostname datanode + file `hosts`)              |
| `[WARN] Chưa có tỷ giá ...`                 | Chạy `fetch_exchange_rate.py` trước; khi đó `Amount_VND` sẽ trống |
| Kết quả bị trùng dòng                       | Producer đã chạy nhiều lần; làm sạch theo mục 3                   |
