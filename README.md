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
