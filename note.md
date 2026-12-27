## 4. Nhắc người 4 (Airflow, báo cáo, kiểm soát dữ liệu)

**Lưu ý chung**

- Đọc `transactions/` và `rejected/` bằng `read_csv()`, ghi lại bằng `CSV_OPTIONS`, đều có trong `spark_jobs/common.py`. Cột `Raw_Value` có nhiều dấu ngoặc kép, đọc kiểu mặc định dễ bị lệch cột.
- Mọi cột đọc ra là chuỗi, cần ép kiểu trước khi tính. Giữ `Merchant_Name` là chuỗi vì có 19 chữ số.

### E9. Bảng Gold cho fraud và lỗi

Mục tiêu: tính sẵn ở Gold để Power BI chỉ đọc. Tổng hợp theo merchant, thành phố, giờ, thẻ và người dùng.

- **Nguồn:** fraud và lỗi nằm ở `rejected/`, phân biệt bằng `Reject_Reason`.
- **Tỷ lệ fraud** = số `FRAUD` / tổng số dòng của **cả** `transactions/` và `rejected/`. Không lấy tổng từ `bronze/` vì có thể chứa bản trùng.
- **Giao dịch vừa fraud vừa lỗi** chỉ mang nhãn `FRAUD`. Muốn thống kê mọi lỗi thì dùng cột `Errors`, không dùng `Reject_Reason`.
- **Theo thẻ:** nhóm theo cả `User` và `Card`, vì `Card` chỉ là số thứ tự trong từng người dùng.
- **`rejected/` không có `Amount_VND`**, chỉ có `Amount_USD`.
- **Dòng `INVALID`** có thể trống ngày, giờ, merchant.
- **Số để kiểm tra** khi nạp đủ CSV: 851 `FRAUD` / 21.063 giao dịch = 4,04%; 889 `ERROR`; 0 `INVALID`.
- Gold chỉ mới khi Airflow chạy, nên biểu đồ real-time vẫn cần dữ liệu từng giao dịch (E31).

### E11. Gộp file nhỏ cuối ngày

Streaming thêm tối đa 1 file mỗi 5 giây cho mỗi bảng, nên cần một task Airflow gộp lại.

- **Cần thống nhất trước:** hiện các file nằm chung một thư mục, chưa chia theo ngày. Người 2 sẽ sửa `streaming_job.py` để ghi theo thư mục **ngày xử lý**, sau đó người 4 mới viết task gộp. Hỏi người làm Power BI trước, vì đổi cấu trúc thư mục có thể làm dashboard không đọc được.
- **Chỉ gộp `transactions/` và `rejected/`** của các ngày đã qua, không gộp ngày streaming còn đang ghi.
- **Không đụng tới `bronze/` và `_checkpoints/`:** streaming đang đọc từ đó, sửa vào có thể làm mất hoặc đọc lại dữ liệu.
- **Ghi ra thư mục tạm rồi mới thay thế**, đặt tên bắt đầu bằng `_` để Spark bỏ qua. Không khởi động lại streaming khi đang thay thế, vì lúc đó job nạp danh sách ID từ HDFS.
- **Giữ nguyên mọi cột, thứ tự cột và `transaction_id`.** Mất cột này thì streaming không khởi động được.
- **Kiểm tra sau khi gộp:** số dòng và số `transaction_id` khác nhau phải bằng trước khi gộp.
- Mục tiêu là 1 file mỗi ngày cho mỗi bảng.
