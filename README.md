# lab-odap

## Cau 1 - Kafka producer

Producer mo phong giao dich POS bang cach doc tung dong trong file CSV va gui JSON
len Kafka topic `credit-card-transactions` voi khoang delay ngau nhien tu 1 den 5 giay.

### Chuan bi

```powershell
python -m pip install -r requirements.txt
```

Kafka can dang chay tren `localhost:9092`. Tao topic neu cluster khong tu dong tao topic:

```powershell
kafka-topics.bat --bootstrap-server localhost:9092 --create --topic credit-card-transactions --partitions 1 --replication-factor 1
```

### Chay producer

```powershell
python kafka\producer.py
```

Producer chi gui du lieu tho (15 cot cua CSV), dung vai tro may POS.
Ty gia USD/VND duoc tach thanh job rieng `spark_jobs/fetch_exchange_rate.py`
(tai su dung `kafka/exchange_rate.py`: uu tien API Vietcombank, loi thi fallback
Web Scraping), Spark Streaming doc ty gia moi nhat tu HDFS de quy doi VND.

Co the tuy chinh:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
$env:KAFKA_TOPIC="credit-card-transactions"
$env:CSV_PATH="User0_credit_card_transactions.csv"
$env:MIN_DELAY_SECONDS="1"
$env:MAX_DELAY_SECONDS="5"
$env:LOOP="false"
python kafka\producer.py
```

## Cau 2, 3 - PySpark Structured Streaming + HDFS

Chi tiet thiet ke xem `guide.md`. Yeu cau: Java 17, `pyspark` (dung ban trong
`requirements.txt`), HDFS chay trong Docker voi namenode mo cong `9000`, datanode
mo cong `9864`, `9866` va `hostname: datanode`; file `hosts` cua Windows co
`127.0.0.1 namenode` va `127.0.0.1 datanode`.

| File | Vai tro |
| --- | --- |
| `spark_jobs/common.py` | SparkSession + duong dan HDFS dung chung |
| `spark_jobs/fetch_exchange_rate.py` | Batch 1 lan/ngay: ty gia USD/VND (API, loi thi Web Scraping) -> `/credit_card/exchange_rate` |
| `spark_jobs/streaming_job.py` | Kafka -> loc fraud, doi dd/MM/yyyy + HH:mm:ss, quy doi VND -> `/credit_card/transactions`, `/credit_card/rejected` |
| `spark_jobs/daily_report.py` | Batch cuoi ngay: tong VND + so giao dich theo merchant x ngay/thang/nam -> `/credit_card/reports/merchant_{daily,monthly,yearly}` |

```powershell
python spark_jobs\fetch_exchange_rate.py   # chay truoc 1 lan
python spark_jobs\streaming_job.py         # terminal 1, chay lien tuc
python kafka\producer.py                   # terminal 2
python spark_jobs\daily_report.py          # khi da co du lieu
docker exec namenode hdfs dfs -ls -R /credit_card
```
