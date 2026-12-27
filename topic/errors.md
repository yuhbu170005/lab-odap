# Các vấn đề cần fix (đối chiếu với note seminar)

- **Chuẩn đối chiếu:** 6 vấn đề trong `summary_vid.md` yêu cầu trong file đề `Kafka-PySpark_Streaming-Hadoop-Power_BI-Air_Flow.md`, và giải đáp của giảng viên trong `question.md`.
- **Phạm vi:** đọc source code hiện tại và phân tích file CSV. **Chưa chạy pipeline** để tái hiện lỗi.
- **Mức độ:** 🔴 sai/mất số liệu hoặc thiếu hẳn phần giảng viên/đề bài yêu cầu · 🟡 nên sửa · ⚪ ghi nhận giới hạn là đủ.

## Tổng quan

| # | Vấn đề giảng viên nêu | Hiện trạng | Lỗi cần fix |
|---|---|---|---|
| 1 | Tỷ giá | 🟡 Đạt phần lớn | E1, E2, E3, E4 |
| 2 | Trùng dữ liệu đầu vào | 🔴 Chưa có | E5 |
| 3 | Trùng dữ liệu ở đích | 🔴 Chưa có | E6 |
| 4 | Giữ giao dịch lỗi/fraud, Medallion | 🟡 Một phần | E7, E8, E9 |
| 5 | File nhỏ trên HDFS | 🟡 Một phần | E10, E11 |
| 6 | Readiness & đối soát | 🔴 Chưa có | E12, E13, E14 |
| – | Phát hiện thêm: hạ tầng, số liệu, tài liệu | 🟡 | E15 → E18 |
| – | Thiếu so với đề bài | 🔴 | E19 → E22 |
| – | Phát hiện thêm: độ ổn định của code | 🟡 | E23 → E30 |
| – | Yêu cầu mới từ giải đáp của giảng viên | 🔴 | E31, E32 |

**Đối chiếu với yêu cầu tối thiểu của đề:**

| Yêu cầu | Trạng thái | Lỗi liên quan |
|---|---|---|
| 1. Kafka gửi từng dòng CSV, nghỉ 1–5s | ✅ Đạt | E25, E26 |
| 2. Spark Streaming: lọc, biến đổi, tỷ giá API + scraping | ✅ Đạt chức năng chính | E1, E5, E6 |
| 3. Lưu Hadoop | ✅ Đạt chức năng chính | E7, E8, E11 |
| Thống kê merchant theo ngày/tháng/năm | ✅ Đạt | E17, E24 |
| 4. Power BI, cập nhật real-time theo giây | 🔴 Chưa đạt: phải Refresh tay, thiếu file | E19, E31 |
| 5. Airflow cập nhật Power BI mỗi ngày | 🔴 Một phần | E20, E22 |
| 10 câu phân tích (\*) | 🔴 Chưa thấy trong repo | E21, E32 |

**Phần đã làm đúng, giữ nguyên:**
- Spark không gọi API tỷ giá; Airflow lấy riêng, có scraping dự phòng. API lỗi thì streaming vẫn dùng tỷ giá gần nhất.
- Giao dịch fraud/lỗi không bị xóa mà vào `rejected/` kèm `Reject_Reason`.
- Có checkpoint; mỗi batch ghi tối đa 1 file cho mỗi bảng.
- `daily_report.py` ghi đè toàn bộ nên chạy lại không bị cộng dồn.

---

## 0. Hướng thiết kế đã chọn

**Giải đáp của giảng viên (`question.md`) và ảnh hưởng:**

| Câu | Giảng viên trả lời | Ảnh hưởng |
|---|---|---|
| 1 | Dashboard **real-time, tính bằng giây**, nhanh nhất có thể | Không chờ Airflow mỗi ngày: E10, E20, E31 |
| 2 | Tối thiểu đủ thành phần của đề, được bổ sung để cải tiến | Thêm Postgres là hợp lệ, vẫn giữ Hadoop |
| 3 | Số âm là **return** | E17 |
| 4 | Tỷ giá **real-time, hiện tại**; ngày giao dịch trong data chỉ là ví dụ | E3, E4, E22 |
| 5 | Nhóm tự tạo thêm data | CSV hiện có 5 user, đủ để phân tích theo người dùng |
| 6 | Ngưỡng tùy nhóm, nhưng **Admin phải cấu hình được** thời gian | E32 |
| 7 | Ngưỡng giao dịch lớn do nhóm đề xuất | E32 |

**Hadoop lưu trữ, Postgres phục vụ dashboard.** Postgres bổ sung chứ không thay Hadoop. Có 2 luồng:

```text
LUỒNG REAL-TIME (tính bằng giây)
CSV ─► Kafka ─► Spark ─► HDFS Bronze ─► Spark ─┬─► HDFS Silver (lưu trữ)
                                       ▲       └─► Postgres: transactions, rejected ─► view ─► Power BI
                                       │ tỷ giá mới nhất                                (DirectQuery, tự refresh)
Vietcombank ─► Airflow (mỗi giờ) ─► Postgres: exchange_rate

LUỒNG CUỐI NGÀY (Airflow)
HDFS Silver ─► readiness ─► đối soát ─► HDFS Gold (CSV) ─► Postgres: báo cáo merchant đã chốt ─► Power BI
```

| Tầng | Nội dung | Lưu ở đâu |
|---|---|---|
| Bronze | Dữ liệu thô 100% từ Kafka, không sửa, không lọc | HDFS |
| Silver | Từng giao dịch đã chuẩn hóa, lọc trùng, đổi VNĐ, tách `transactions/` và `rejected/` | HDFS + bản sao trong Postgres |
| Gold | Số liệu tổng hợp: merchant theo ngày/tháng/năm, fraud, theo giờ, thành phố... | HDFS (chốt cuối ngày) + Postgres (view real-time và bản sao đã chốt) |
| Tham chiếu | Tỷ giá, cấu hình ngưỡng của Admin | Postgres |

**Các quyết định đi kèm:**

| Điểm | Quyết định |
|---|---|
| E3: chọn tỷ giá | Tỷ giá mới nhất tại lúc xử lý, theo giải đáp câu 4 |
| E4: nơi lưu tỷ giá | Postgres |
| E17: số tiền âm | Là return; báo cáo tách `Gross`, `Return`, `Net` |
| E20, E31: Power BI | Spark ghi thẳng Postgres mỗi micro-batch, Power BI dùng DirectQuery + Automatic page refresh. Airflow chốt báo cáo cuối ngày |
| E21: 10 câu phân tích | Tạo view Postgres cho từng nhóm câu hỏi |
| E32: ngưỡng phân tích | Lưu trong bảng `app_config`, Admin sửa qua Airflow |

**Lưu ý:**
- Power BI không cần đọc bảng tỷ giá, vì Silver/Gold đã có sẵn số tiền VNĐ.
- Giữ ít nhất một bảng Power BI đọc CSV từ Hadoop để khớp yêu cầu 4 của đề.
- Hướng Power BI mới kiểm tra qua tài liệu Microsoft, cần thử trên máy nhóm trước khi đổi toàn bộ `.pbix`.

---

## 1. Tỷ giá

### E1 🔴 Chưa có tỷ giá thì `Amount_VND` trống vĩnh viễn
- **Ở đâu:** `spark_jobs/streaming_job.py:97-100`
- **Vấn đề:** khi chưa có dữ liệu tỷ giá, giao dịch vẫn được ghi vào `transactions/` với `Amount_VND = NULL`, `Rate_Source = MISSING`, và không có bước tính bù.
- **Hậu quả:** báo cáo vẫn đếm giao dịch nhưng không cộng tiền, nên `Total_VND` thiếu mà không báo lỗi.
- **Cách fix:** kiểm tra tỷ giá lúc khởi động; chưa có thì dừng với thông báo rõ ràng, chưa xử lý batch nào.

### E2 🟡 Lấy tỷ giá lỗi thì báo cáo cũng không chạy
- **Ở đâu:** `airflow/dags/credit_card_batch_dag.py:35` (`fetch_rate >> run_report`)
- **Vấn đề:** Airflow mặc định chỉ chạy task sau khi task trước thành công. Vietcombank lỗi thì `run_daily_report` bị bỏ qua, dù báo cáo không cần tỷ giá mới.
- **Cách fix:** tách hai nhánh độc lập, hoặc đặt `trigger_rule="all_done"` cho task ngay sau `fetch_rate`. Vẫn phải cảnh báo khi tỷ giá lỗi (E14).

### E3 ✅ Chọn tỷ giá theo ngày giao dịch (As-Of Join): không cần làm
- **Ở đâu:** `spark_jobs/streaming_job.py:35-36`, luôn lấy dòng có `fetched_at` mới nhất.
- **Kết luận:** giảng viên xác nhận dùng tỷ giá **hiện tại**, ngày 2002–2020 trong data chỉ là ví dụ. Cách làm hiện tại đúng hướng, chỉ cần cập nhật tỷ giá thường xuyên hơn (E4, E22).

### E4 🟡 Tỷ giá lưu CSV trên HDFS, chưa có DB riêng
- **Ở đâu:** `spark_jobs/fetch_exchange_rate.py:27`
- **Vấn đề:** note yêu cầu "Exchange Rate DB / Reference Table". Nhóm đã tách bảng tham chiếu riêng nhưng chưa dùng database.
- **Quyết định:** chuyển sang Postgres. Bảng nhỏ, cần tra cứu nhanh nên không hợp với HDFS.
- **Cách fix:**
  1. Thêm service `postgres` có volume vào `docker-compose.yml`.
  2. `fetch_exchange_rate.py` thêm một dòng vào bảng `exchange_rate` mỗi lần lấy (khóa chính `fetched_at`), giữ lịch sử trong ngày. Job này không còn cần Spark.
  3. `RateCache` đọc tỷ giá mới nhất từ Postgres, giảm cache từ 10 phút xuống 1 phút. Postgres lỗi thì dùng tiếp giá trị đang cache.
  4. Mật khẩu để trong `.env`, không commit.

---

## 2. Trùng dữ liệu đầu vào

### E5 🔴 Không có `transaction_id`, không lọc trùng
- **Ở đâu:** `kafka/producer.py:69` (gửi nguyên dòng CSV); `streaming_job.py` không có bước lọc trùng.
- **Vấn đề:** `enable_idempotence=True` chỉ chặn trùng khi thư viện Kafka tự gửi lại. POS gửi lại, chạy lại producer, hoặc `LOOP=true` đều tạo bản ghi trùng.
- **Hậu quả:** doanh thu và số giao dịch bị nhân lên.
- **Cách fix:**
  1. Producer thêm `transaction_id` = SHA-256 của nội dung dòng. Dùng được vì 21.063 dòng CSV không có dòng nào trùng hoàn toàn.
  2. Thêm trường này vào `FIELDS`/`transform` trong `streaming_job.py`.
  3. Lọc trùng như E6.
- **Lưu ý:**
  - Nếu dùng `dropDuplicatesWithinWatermark` như note, đặt watermark theo **thời điểm Kafka nhận**, không theo ngày giao dịch (2002–2020, không theo thứ tự).
  - Sau khi fix, gửi lại cùng CSV sẽ không làm số liệu tăng. Cần reset dữ liệu trước khi demo.

---

## 3. Trùng dữ liệu ở đích

### E6 🔴 Ghi `append`, Spark crash có thể ghi trùng
- **Ở đâu:** `spark_jobs/streaming_job.py:130`, `:132`; comment sai ở `:141` ("restart không mất/trùng dữ liệu")
- **Vấn đề:** `foreachBatch` chỉ đảm bảo at-least-once. Nếu Spark chết sau khi ghi CSV nhưng trước khi checkpoint hoàn tất, batch được chạy lại và ghi lần hai. `transactions/` và `rejected/` cũng là hai lần ghi riêng.
- **Cách fix (giữ CSV cho Power BI):** trong mỗi batch, `dropDuplicates(["transaction_id"])`, rồi `left_anti` join với ID đã có ở **cả hai** bảng trước khi ghi. Sửa lại comment.
- **Ghi Postgres (E31):** `INSERT ... ON CONFLICT (transaction_id) DO NOTHING`. Phải ghi từ batch **trước** bước `left_anti`; nếu không, khi crash giữa hai lần ghi, dòng đã có trên HDFS sẽ không bao giờ vào Postgres.
- **Phương án khác:** Delta Lake `MERGE INTO` đúng chuẩn Upsert hơn, nhưng Power BI đang đọc CSV nên phải thêm bước xuất CSV.
- **Giới hạn:** `left_anti` đọc lại ID cũ ở mỗi batch, ổn với khoảng 21 nghìn dòng nhưng không hợp với dữ liệu lớn.

---

## 4. Giao dịch lỗi, fraud và Medallion

### E7 🔴 Chưa có tầng Bronze
- **Ở đâu:** `streaming_job.py` (`process_batch`); `common.py` chưa có đường dẫn bronze.
- **Vấn đề:** dữ liệu thô chỉ nằm trong Kafka. Khi topic bị xóa hoặc hết hạn lưu thì không chạy lại được từ đầu.
- **Cách fix (theo hướng ELT của nhóm):** tách 2 query, mỗi query một checkpoint:
  - Kafka → `/credit_card/bronze/`: giữ nguyên chuỗi `value`, kèm `topic`, `partition`, `offset`, `timestamp`.
  - Bronze → Silver: parse, lọc trùng, tách lỗi, đổi VNĐ.

### E8 🔴 Bản ghi `INVALID` bị mất giá trị gốc
- **Ở đâu:** `spark_jobs/streaming_job.py:53-80`
- **Vấn đề:** `transform` thay cột gốc bằng cột đã ép kiểu trước khi tách lỗi. Ví dụ `Amount = "$12abc"` thành `NULL`, và `rejected/` chỉ còn `NULL`. Ngày, giờ sai cũng tương tự; JSON hỏng thì mọi trường nghiệp vụ đều trống. Ngoài ra cột `Zip` không được lưu ở bảng nào.
- **Hậu quả:** không kiểm toán được vì không biết giá trị sai ban đầu.
- **Cách fix:** thêm cột `Raw_Value` (chuỗi JSON gốc) vào `rejected/`; giữ lại `Zip`.

### E9 🟡 Gold chưa có bảng fraud
- **Ở đâu:** `spark_jobs/daily_report.py:9-13` chỉ có merchant theo ngày/tháng/năm, chỉ đọc `transactions/`.
- **Cách fix:** thêm bảng fraud theo merchant, thành phố, giờ và thẻ, gồm cả **tỷ lệ** fraud (fraud / tổng giao dịch). Phần này cũng phục vụ câu phân tích 4, 7, 9 của đề. Bảng theo tuần là tùy chọn, đề chỉ yêu cầu ngày/tháng/năm. CSV có 851 giao dịch fraud.

---

## 5. File nhỏ trên HDFS

### E10 🟡 Trigger 5 giây sinh quá nhiều file
- **Ở đâu:** `spark_jobs/streaming_job.py:142`
- **Ước tính:** gửi hết 21.063 dòng với trung bình 3s/dòng mất khoảng 17,5 giờ, tương đương tối đa khoảng 12.600 batch. Mỗi batch có thể sinh 1–2 file, mỗi file chỉ vài dòng. Trigger 30 giây giảm còn khoảng 2.100 batch.
- **Quyết định:** **giữ trigger ngắn (khoảng 5 giây)** vì giảng viên yêu cầu dashboard tính bằng giây. Xử lý file nhỏ bằng compaction (E11) thay vì tăng trigger.
- **Cách fix:** đưa trigger ra biến môi trường để đo và chỉnh.

### E11 🔴 Chưa partition, chưa gộp file cuối ngày
- **Ở đâu:** `streaming_job.py:130`, `:132`; DAG chưa có task compaction.
- **Cách fix:** partition theo **ngày xử lý**, rồi thêm task Airflow gộp file của các ngày đã qua.
- **Lưu ý:**
  - Không partition theo ngày giao dịch: CSV có 6.198 ngày khác nhau, trung bình khoảng 3 dòng/ngày, sẽ làm vấn đề file nhỏ nặng hơn.
  - Quan trọng hơn trước, vì E10 giữ trigger ngắn nên số file vẫn nhiều.
  - Chỉ gộp Silver. Bronze đang là nguồn đọc của query Bronze → Silver, gộp tại chỗ có thể khiến dữ liệu bị đọc lại.
  - Chỉ gộp partition mà streaming không còn ghi; ghi ra thư mục tạm rồi mới thay thế.
  - Mốc 128–256 MB/file không đạt được vì cả CSV chỉ khoảng 2 MB; mục tiêu là 1 file/ngày.
  - Thư mục con `ngày=...` có thể làm Power Query hiện tại không đọc được, cần kiểm tra lại `.pbix`.

---

## 6. Readiness và đối soát

### E12 🔴 Báo cáo chạy mà không biết Spark đã xử lý xong chưa
- **Ở đâu:** `airflow/dags/credit_card_batch_dag.py:35`
- **Cách fix:** thêm sensor trước `run_daily_report`: lấy latest offset của Kafka **một lần làm mốc**, rồi chờ đến khi Spark commit tới mốc đó. Không chờ lag = 0 liên tục, vì producer vẫn gửi nên có thể không bao giờ đạt.
- **Lưu ý:**
  - Nếu tách Bronze (E7) thì phải kiểm tra cả 2 chặng.
  - Compose không cấu hình executor, nên Airflow nhiều khả năng chạy tuần tự từng task. Sensor cần `mode="reschedule"` và `timeout`.

### E13 🔴 Không có đối soát nguồn – đích
- **Vấn đề:** không có job nào chứng minh dữ liệu không bị rơi. Thêm vào đó, `failOnDataLoss=false` (`streaming_job.py:115`) khiến Spark chạy tiếp khi mất offset Kafka thay vì dừng lại.
- **Cách fix:** tạo `spark_jobs/reconcile.py`, so trên cùng một mốc offset:
  - `Count(Bronze) = Count(Valid) + Count(Error) + Count(Duplicates)`
  - `Sum(Amount)` theo cùng công thức; dòng có số tiền không parse được thì đếm riêng.
  - `left_anti` theo `transaction_id` để chỉ ra giao dịch bị thiếu.
  - Lệch thì task fail và chặn báo cáo.
- **Số để kiểm tra** (gửi hết CSV một lần, theo điều kiện lọc trong code): 21.063 = 19.323 hợp lệ + 1.740 bị loại (851 `FRAUD` + 889 `ERROR` + 0 `INVALID`).

### E14 🔴 Không có cảnh báo khi lỗi
- **Ở đâu:** `credit_card_batch_dag.py:7-12` chỉ có `retries: 1`.
- **Cách fix:** thêm `on_failure_callback` gửi Slack/Email/Telegram. Không lưu token trong repo.

---

## 7. Phát hiện thêm: hạ tầng, số liệu, tài liệu

### E15 🟡 Kafka không có volume, checkpoint lại nằm trên HDFS
- **Ở đâu:** `docker-compose.yml:2` (service `kafka`), `:92` (chỉ khai báo volume cho Hadoop)
- **Vấn đề:** sau `docker compose down`, topic mất nhưng checkpoint còn. Offset mới bắt đầu lại từ 0, lệch với checkpoint, nên có nguy cơ bỏ sót dữ liệu.
- **Cách fix:** thêm volume cho thư mục log của Kafka. Khi reset thì xóa cả topic lẫn checkpoint.

### E16 🟡 Streaming phải chạy tay
- **Ở đâu:** `docker-compose.yml` chưa có service cho `streaming_job.py`.
- **Cách fix:** thêm service riêng với `restart: always`. Làm **sau E5–E6**, vì tự restart khi chưa chống trùng sẽ tăng khả năng ghi lặp.

### E17 🟡 Giao dịch return (số âm) chưa được tách riêng
- **Giải đáp:** giảng viên xác nhận số âm là **return**.
- **Hiện tại:** code không có xử lý riêng. `streaming_job.py:67` chỉ bỏ `$` và `,` nên giữ dấu âm; giao dịch vào `transactions/` như bình thường. `daily_report.py:27-29` cộng thẳng nên tổng tiền tự trừ return.
- **Đã đúng:** tổng tiền là giá trị ròng (`Net`).
- **Chưa đúng:** `Transaction_Count` đếm cả return như một lượt mua, và báo cáo không cho biết đã return bao nhiêu.
- **Số để kiểm tra:** 650 giao dịch âm = 642 hợp lệ + 8 bị loại (6 `ERROR`, 2 `FRAUD`). Phần hợp lệ: `Gross` 1.795.800,99 USD, `Return` −87.433,00 USD, `Net` 1.708.367,99 USD.
- **Cách fix:**
  1. Silver thêm cột `Transaction_Type` = `RETURN` nếu số tiền < 0, ngược lại `PURCHASE`.
  2. Báo cáo tách `Gross`, `Return`, `Net`, `Purchase_Count`, `Return_Count`.
  3. Phân tích giao dịch lớn (E32) chỉ tính `PURCHASE`.

### E18 🟡 Tài liệu và file nộp chưa khớp
- `README.md:115` ghi `kafka:9092`, trong khi compose dùng `kafka:29092`.
- `README.md:126` nói phải bật streaming trước producer. Không đúng: job dùng `startingOffsets=earliest` nên lần chạy đầu vẫn đọc được message gửi trước đó.
- `explain.md` và `CLAUDE.md` nói checkpoint giúp không trùng / exactly-once, sai như E6. `CLAUDE.md` còn ghi Airflow chưa làm.
- `convert_usd_to_vnd` (`kafka/exchange_rate.py:114`) không còn nơi nào dùng, nên xóa.

---

## 8. Thiếu so với đề bài

### E19 🔴 Không có file Power BI trong repo
- **Vấn đề:** README hướng dẫn mở `.pbix` và nhắc 3 trang dashboard, nhưng repo không có file này. Người khác clone về không chạy được yêu cầu 4.
- **Cách fix:** commit file `.pbix`, kèm ảnh chụp từng trang để dự phòng khi demo.

### E20 🔴 Airflow chưa cập nhật dữ liệu cho Power BI
- **Ở đâu:** `airflow/dags/credit_card_batch_dag.py` chỉ có 2 task tỷ giá và báo cáo; README yêu cầu bấm Refresh tay.
- **Vai trò mới của Airflow:** phần real-time do Spark đảm nhận (E31). Airflow vẫn cần để lấy tỷ giá, đối soát và **chốt** báo cáo mỗi ngày, đúng yêu cầu 5 của đề.
- **Cách fix:** thêm task `load_gold_to_postgres` sau `run_daily_report`. Không cần Power BI Service hay Gateway.

### E21 🔴 Chưa có phần trả lời 10 câu phân tích (\*)
- **Vấn đề:** repo không có job, bảng Gold hay tài liệu nào trả lời 10 câu này. Dashboard có thể đã có một phần nhưng chưa kiểm tra được (E19).
- **Quyết định:** tạo view trong Postgres cho từng nhóm câu hỏi để kết quả cập nhật real-time, không phụ thuộc dashboard cũ.
- **Còn thiếu dữ liệu tổng hợp cho:**
  - Câu 1, 6, 8: theo giờ, ngày thường/cuối tuần, giao dịch giá trị lớn.
  - Câu 2: theo thành phố; muốn so với dân số thì cần thêm nguồn dữ liệu ngoài.
  - Câu 4, 7, 9: fraud và lỗi theo merchant, thành phố, giờ, người dùng (E9).
  - Câu 5: giao dịch liên tiếp trong thời gian ngắn. Cần window function theo `User`, sắp theo ngày giờ giao dịch; dữ liệu chỉ chính xác đến phút. Ngưỡng do Admin cấu hình (E32).
  - Câu 9: theo `User`; CSV hiện có 5 user nên so sánh với mức trung bình được.
  - Câu 10: phần đề xuất cải tiến, có thể lấy từ chính file này.
- **Lưu ý:** README nói dashboard đang lưu khoảng 310 giao dịch mẫu. Nên nạp toàn bộ CSV trước khi rút ra kết luận.

### E22 🟡 Báo cáo không chạy vào cuối ngày
- **Ở đâu:** `credit_card_batch_dag.py:18` (`@daily`), `:19` (`start_date` không có múi giờ); compose không cấu hình timezone.
- **Vấn đề:** Airflow mặc định dùng UTC, nên DAG chạy lúc 00:00 UTC = **07:00 sáng giờ Việt Nam**. Tỷ giá và báo cáo lại chung một lịch, trong khi tỷ giá cần có đầu ngày còn báo cáo cần chạy cuối ngày. Từ 00:00 đến 07:00, giao dịch vẫn dùng tỷ giá hôm trước.
- **Cách fix:** đặt timezone `Asia/Ho_Chi_Minh`, tách 2 DAG: tỷ giá **mỗi giờ** (giảng viên yêu cầu tỷ giá hiện tại), báo cáo ngay sau nửa đêm. Tách như vậy cũng giải quyết luôn E2.

---

## 9. Phát hiện thêm: độ ổn định của code

### E23 🟡 Các lượt DAG có thể chạy chồng nhau
- **Ở đâu:** `credit_card_batch_dag.py:21`, dòng `max_active_runs=1` đang bị comment.
- **Vấn đề:** vừa trigger tay vừa có lịch thì hai lượt có thể cùng ghi đè một thư mục báo cáo.
- **Cách fix:** bỏ comment dòng này.

### E24 🟡 Báo cáo ghi đè không an toàn
- **Ở đâu:** `spark_jobs/daily_report.py:20`, `:35`
- **Vấn đề:** `overwrite` xóa báo cáo cũ trước khi ghi bản mới. Job chết giữa chừng thì mất báo cáo; Power BI refresh đúng lúc đó có thể lỗi. Ngoài ra, job sẽ crash nếu `transactions/` chưa tồn tại.
- **Cách fix:** trên HDFS, ghi ra thư mục tạm, thành công rồi mới đổi tên. Khi nạp Postgres, xóa và ghi trong **cùng một transaction** để Power BI luôn thấy số liệu đầy đủ. Kiểm tra đầu vào và báo lỗi rõ ràng.

### E25 🟡 Producer luôn gửi lại từ dòng đầu
- **Ở đâu:** `kafka/producer.py:53-85`
- **Vấn đề:** producer không lưu vị trí đã gửi. Dừng bằng `Ctrl+C` hoặc lỗi Kafka rồi chạy lại thì gửi lại từ dòng 1. Kịch bản demo trong README (bật producer 15s rồi dừng, lặp lại) vì vậy làm **số giao dịch tăng do dữ liệu trùng**.
- **Cách fix:** lưu số dòng đã gửi vào file, hoặc thêm biến `START_ROW`. Sau khi có E5–E6, thiếu bước này thì demo sẽ không thấy số liệu tăng.

### E26 ⚪ Key Kafka chưa định danh đúng thẻ
- **Ở đâu:** `kafka/producer.py:68`
- **Vấn đề:** `Card` chỉ là số thứ tự 0–4 trong từng người dùng, nên thẻ của nhiều người dùng chung key. CSV thực tế có 21 cặp `User` + `Card`. Topic đang có 1 partition nên chưa ảnh hưởng.
- **Cách fix:** dùng key `User-Card`. Báo cáo theo thẻ cũng phải nhóm theo cả hai cột.

### E27 🟡 Container Airflow chưa bền
- **Ở đâu:** `docker-compose.yml:69-90`
- **Vấn đề:**
  - Không có volume cho metadata: tạo lại container là mất lịch sử chạy và trạng thái bật/tắt DAG.
  - Scheduler chạy nền: nếu nó chết, webserver vẫn sống nên `restart: always` không có tác dụng.
  - `depends_on` không chờ HDFS sẵn sàng, nên task có thể lỗi khi NameNode còn SafeMode.
  - Tài khoản `admin/admin`: chấp nhận được khi demo ở máy cá nhân, không dùng khi mở ra mạng.
- **Cách fix:** lưu metadata vào Postgres (database riêng, chung service với E4), tách scheduler thành service riêng, thêm `healthcheck`.

### E28 🟡 Lỗi API tỷ giá và tỷ giá cũ không được báo
- **Ở đâu:** `kafka/exchange_rate.py:98-100`; `spark_jobs/streaming_job.py:25-42`
- **Vấn đề:** API lỗi nhưng scraping thành công thì lỗi API không được in ra. Streaming cũng không cảnh báo khi tỷ giá đang dùng đã cũ nhiều ngày.
- **Cách fix:** log lỗi API; cảnh báo khi `rate_date` cũ hơn 1–2 ngày.

### E29 🟡 Không có test, phiên bản thư viện không đồng nhất
- **Vấn đề:** chưa có test cho `transform`/`split_batch`. `Dockerfile` chỉ cố định phiên bản `pyspark`, còn `requests`, `beautifulsoup4`, `kafka-python` cài bản mới nhất, khác `requirements.txt`. File `requirements.txt` lại lưu UTF-16, dễ gây lỗi với một số công cụ.
- **Cách fix:** viết test nhỏ cho 2 hàm trên; đổi `requirements.txt` sang UTF-8 và ghi cùng phiên bản trong `Dockerfile`.

### E30 ⚪ Giới hạn của môi trường lab
- 1 Kafka broker, 1 DataNode, `replication=1`: hỏng máy là mất dữ liệu.
- Spark chạy `local[*]` trong container Airflow, chưa phân tán trên nhiều máy.
- Không cần fix, chỉ cần nêu rõ khi báo cáo.

---

## 10. Yêu cầu mới từ giải đáp của giảng viên

### E31 🔴 Dashboard chưa real-time
- **Yêu cầu:** cập nhật tính bằng giây, nhanh nhất có thể trong giới hạn công nghệ.
- **Hiện tại:** Power BI đọc CSV qua WebHDFS và phải bấm Refresh; báo cáo merchant chỉ mới sau khi Airflow chạy.
- **Cách fix:**
  1. Trong `process_batch`, ghi thêm `transactions` và `rejected` vào Postgres (cách ghi ở E6).
  2. Tạo view tổng hợp trên hai bảng này.
  3. Power BI nối các view bằng **DirectQuery**, bật **Automatic page refresh** (thử 5 giây). Chế độ Import không có tính năng này.
- **Mục tiêu độ trễ (ước tính, phải đo lại):** dưới 20 giây từ lúc Kafka nhận đến lúc hiện trên dashboard = chờ Bronze tối đa 5s + chờ Silver tối đa 5s + chờ refresh tối đa 5s + thời gian xử lý.
- **Đo:** thêm cột `Loaded_At` trong Postgres, theo dõi `Loaded_At - Received_At`. Nếu quá chậm, giảm trigger hoặc gộp hai query làm một.
- **Lưu ý:**
  - Biểu đồ real-time (giao dịch mỗi phút, giao dịch mới nhất) dùng `Received_At`, vì `Transaction_Date` là 2002–2020. Biểu đồ theo giờ, ngày thường/cuối tuần vẫn dùng ngày giờ trong data.
  - Automatic page refresh chỉ hoạt động khi báo cáo đang mở.

### E32 🔴 Chưa có ngưỡng phân tích cho Admin cấu hình
- **Yêu cầu:** Admin đổi được khoảng thời gian xác định "giao dịch liên tiếp trong thời gian ngắn".
- **Cách fix:**
  1. Tạo bảng `app_config` trong Postgres; các view đọc ngưỡng từ bảng này nên đổi xong là dashboard cập nhật ở lần refresh kế tiếp, không cần sửa code.
  2. Tạo DAG `update_analysis_config` chạy tay, có form nhập tham số trên giao diện Airflow và kiểm tra giá trị hợp lệ. Không cần viết thêm trang Admin riêng.
- **Giá trị mặc định đề xuất:**

| Cấu hình | Mặc định | Cơ sở (tính từ CSV) |
|---|---|---|
| `burst_window_minutes` | 10 | Xem bảng dưới |
| `burst_min_transactions` | 3 | Xem bảng dưới |
| `large_amount_percentile` | 0,95 | 5% giao dịch mua hợp lệ lớn nhất, tương đương từ 223 USD trở lên (935 giao dịch) |

Số giao dịch là giao dịch thứ 3 trở đi trong cửa sổ thời gian, tính trên toàn bộ CSV:

| Cửa sổ | User 0 | User 1 | User 2 | User 3 | User 4 | Tổng |
|---|---|---|---|---|---|---|
| 5 phút | 0 | 197 | 0 | 167 | 0 | 364 |
| **10 phút** | 2 | 326 | 3 | 286 | 2 | 619 |
| 30 phút | 15 | 363 | 4 | 323 | 7 | 712 |

Mốc 10 phút bắt được phần lớn chuỗi giao dịch dày của User 1 và 3 mà hầu như không gắn nhầm các user còn lại.

---

## Thứ tự fix đề xuất

> **E19 nên làm ngay**, không cần chờ các bước khác: chỉ cần người giữ file `.pbix` commit lên.

| Bước | Việc | Lỗi | Lý do |
|---|---|---|---|
| 1 | `transaction_id`, Bronze, lọc trùng, giữ giá trị gốc | E5, E7, E6, E8 | Nền cho các bước sau |
| 2 | Postgres cho tỷ giá, chặn khi thiếu tỷ giá, volume Kafka, tách lịch DAG, producer gửi tiếp | E4, E1, E15, E2, E22, E23, E25 | Sửa ít, giảm rủi ro sai số liệu |
| 3 | Ghi Postgres real-time, tách return, view phân tích, cấu hình Admin, dashboard mới | E31, E10, E17, E9, E21, E32, E19 | Yêu cầu trực tiếp của giảng viên |
| 4 | Readiness, đối soát, cảnh báo | E12, E13, E14 | Cần Bronze và ID |
| 5 | Báo cáo chốt cuối ngày nạp vào Postgres | E24, E20 | Yêu cầu 5 của đề |
| 6 | Service streaming, partition + compaction, độ ổn định, test, tài liệu | E16, E11, E27, E28, E29, E26, E18 | Làm khi luồng chính đã ổn |
| – | Ghi rõ giới hạn khi báo cáo | E30 | Không cần code |

DAG sau khi fix (giờ Việt Nam):

```text
DAG tỷ giá   (mỗi giờ):       fetch_exchange_rate
DAG báo cáo  (sau nửa đêm):   check_readiness ──► reconcile ──► run_daily_report ──► load_gold_to_postgres
                                                                       │
                                                                       └──► compact Silver các ngày đã qua
DAG cấu hình (chạy tay):      update_analysis_config
```

## Kịch bản kiểm thử sau khi fix

1. **API tỷ giá lỗi:** chặn API → phải chuyển sang scraping. Chặn cả hai → streaming vẫn dùng tỷ giá cũ, có cảnh báo.
2. **POS gửi trùng:** gửi một message 2 lần → Bronze 2 dòng, Silver 1 dòng, đối soát báo 1 bản trùng.
3. **Spark crash:** kill giữa batch rồi chạy lại → không có `transaction_id` nào lặp ở Silver.
4. **Dữ liệu bẩn:** gửi `Amount = "$12abc"` → vào `rejected/` với `INVALID` và còn nguyên giá trị gốc.
5. **Spark đang tắt:** trigger DAG → báo cáo phải chờ, không chạy với dữ liệu thiếu.
6. **Producer chạy lại:** dừng rồi bật lại → gửi tiếp từ dòng kế tiếp, không gửi lại từ đầu.
7. **Dashboard real-time:** mở báo cáo, bật producer → số liệu tự tăng trong vài giây đến dưới 20 giây, không bấm Refresh.
8. **Postgres tắt:** streaming đang chạy vẫn dùng tỷ giá trong cache và có cảnh báo.
9. **Admin đổi ngưỡng:** đổi cửa sổ từ 10 sang 5 phút trên Airflow → số giao dịch liên tiếp trên dashboard giảm theo (nạp đủ CSV: 619 còn 364).
10. **Return:** nạp đủ CSV → `Gross + Return = Net` và khớp số ở E17.
