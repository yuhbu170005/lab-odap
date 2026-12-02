## **II. Mô tả bài toán**

Một công ty tài chính muốn xây dựng hệ thống quản lý dữ liệu giao dịch thông qua thẻ tín dụng ( <mark>credit card),</mark> dữ liệu được phát sinh từ các <mark>máy POS</mark> đặt tại các cửa hàng mua sắm, nhà hàng, bất cứ nơi nào thanh toán không dùng tiền mặt. Công ty muốn xây dựng hệ thống xử lý dữ liệu theo <mark>thời gian thực,</mark> khi một giao dịch được phát sinh, dữ liệu được gửi <mark>đên hệ thống,</mark> tiến hành kiểm tra dữ liệu có lỗi hay không? <mark>Is Fraud = Yes</mark> xác định lỗi và giao dịch này xem như không thành công, không cần xử lý tiếp. Khi một giao dịch thành công thì tiến hành **<mark>lưu trữ</mark>** các thông tin Credit Card, ngày giao dịch theo định dạng: <mark>dd/mm/yyyy,</mark> thời gian theo định dạng: <mark>hh:mm:ss, Merchant name</mark> (nơi xảy ra giao dịch), <mark>Merchant City</mark> (thành phố nơi giao dịch), <mark>Số tiền chuyển sang VNĐ, theo tỉ giá được cập nhật mỗi ngày</mark> . Cuối ngày, tất cả giao dịch được được thống kê như sau: Cho biết tổng số <mark>lượng giá trị từng merchant name,</mark> đếm số lượng giao dịch mỗi merchant <mark>name,</mark> tất cả thống kê theo ngày, tháng và năm. Tất cả <mark>thông tin thống kê</mark> này được <mark>trực quan hóa qua công cụ hoặc hệ thống chuyên biệt.</mark>

## **III. Các tình huống giả định**

Hãy giả định rằng giao dịch được phát sinh mỗi khi người dùng <mark>dùng credit card quẹt</mark> trên các <mark>máy POS tại các cửa hàng mua sắm, nhà hàng,….</mark> Mỗi giao dịch này được gửi qua hệ thống kafka theo thời gian thực. Sinh viên dùng Kafka để mô phỏng từng giao dịch được phát sinh với các thông tin được cho trước dạng csv. (tập tin sẽ được đính kèm)

Cấu trúc thông tin như sau:

_<mark>User,Card,Year,Month,Day,Time,Amount,Use Chip,Merchant Name,Merchant City,Merchant State,Zip,MCC,Errors?,Is Fraud?</mark>_

Kafka sẽ đọc từng dòng csv và gửi qua topic được định nghĩa trước để giả lập một giao dịch được phát sinh từ máy POS.

[User, Card, Year,Month,Day, Time, Amount,Use chip, Merchant Name,Merchant City, Merchant State, Zip, MCC, Errors?,Is Fraud?<br>Scaessenetanet eee<br>0,0,0,0,0, 0,2002,2002,2002, 9,3, 9,2,17:45,9,3, 13:53,06:23, $86.19,Swipe $104.71,$128.95, SwipeSwipeTransaction,Transaction,Transaction,ransact ion,~7146670748125200898, ~3414527459579106770,5817218446178736267,cies  MontereyenaryLaMontereyVerne, CA,Park,Park,Park, 91750.0,5912, CA, CA, CA, 91754.0, 91754.0,5651, 91755.0,5970, 5411,,No  ,No,No,No<br>0,0,0,0,2002, 2002, 9,4,9,4, 06:09, 05:51,$93.84,$123.50,SwipeSwipeTransaction, -727612092139916043,MontereyTransaction, -727612092139916043,Monterey Park,Park, CA, CA, 91754.0,5411,,No 91754.0,5411,,No<br>0,0,2002,<br>0,0, 2002,9,5,9,5, 09:35,06:14, $57.10,Swipe561.72, Swipe Transaction,Transaction, 4055257078481058705,La~727612092139916043,MontereyVerne, Park,CA, 91750.0,CA, 91754.0, 5411, ,No<br>0,0,2002, 7538, ,No<br>9, 5, 20:18, 576.07, Swipe Transaction, ~4500542936415012428, La Verne, CA, 91750.0, 5814, ,No<br>0,0,2002,9,5,20:41,$53.91,Online Transaction, -9092677072201095172, ONLINE, , ,4900,,No<br>0,0,0,0,2002,0,0, 2002,9,9, 6,7,06:16,$117.05,06:16, 5110.37, SwipeSwipe Transaction,Transaction, -727612092139916043,Monterey2027553650310142703,Mira Loma,Park,CA, 91752.0, CA, 91754.0,5411,,No 5541, ,No<br>0, 0, 2002,2002, 9,7,9, 7, 06:34, 345.30, 09:39, $29.34, SwipeSwipe Transaction,Transaction, 4055257078481058705,-5475680618560174533,LaMontereyVerne, CA,Park,91750.0, CA, 91755.0,5942,,No<br>0, 0, 2002, 9,8, 06:10,$147.45, 7538, ,No<br>0,0,0,0,0,0, 2002, 2002,  9,8, 9,8,  22:01, 0613 : 34 8,$ $22.56,Swipe2776 . 7557 ,Sw Swipeipeipe Transaction, Transaction,Transaction,4060-727~6733168469687845480,Mira-34551508091458520, 6 46732831064559,12092139916043,MontLaLa Verne,V er Loma,ne,ey CA, CA,Park, CA, 91750.0,5912, 91750.0, 91752.0,CA,917 54 11,,No.0,5411,,No7832,,No ,No<br>0,0,0, 0,2002,2002,9,9,9, 9,09:40,$65.50,Swipe 06:54,$37.50,Swipe Transaction,Transaction, 4060646732831064559,-3345936507911876459,LaLa Verne,Verne, CA, CA, 91750.0, 91750.0,5411, ,No<br>0,0, 2002,9,9, 13:19,$56.42,Swipe Transaction, 3189517333335617109, La Verne, CA, 91750.0,7538, Technical Glitch,No<br>0,0, 2002,9, 9,13:31, 52.71, Swipe Transaction, 4060646732831064559, La Verne, CA, 91750.0,5411,5311, ,No ,No<br><!-- End of picture text -->

## **IV. Yêu cầu tối thiểu đồ án**

**<u>Công nghệ:</u>**

1. Sử dụng kafka để đọc dữ liệu csv từng dòng và gửi thông tin này đến topic định nghĩa trước theo chu kì thời gian ngẫu nhiên trong phạm vi từ 1s đến 5s.

2. Sử dụng spark streaming để đọc dữ liệu từ kafka theo thời gian thực, nghĩa là bất cứ thông tin nào từ kafka được xử lý tức thì, các xử lý bao gồm lọc dữ liệu, biến đổi thông tin, tính toán dữ liệu bao gồm lấy tỉ giá mới nhất từ các web site chính thống như vietcombank, dùng Web Scraping và API (trường hợp API lỗi, không ổn định thì có phương án dự phòng là Web Scraping).

3. Sử dụng Hadoop để lưu trữ các thông tin được xử lý từ Spark và là nơi lưu trữ thông tin được xử lý để có thể trực quan hóa dữ liệu và thống kê ở giai đoạn sau.

4. Sử dụng Power BI để đọc dữ liệu từ Hadoop (dạng csv), thống kê dữ liệu theo mô tả bài toán và hiển thị dữ liệu một cách trực quan.

5. Sử dụng Air Flow để lên lịch quá trình đọc và hiển thị dữ liệu từ Power PI sao cho dữ liệu luôn được update mỗi ngày.

## **<u>Phân tích thời gian thực (\*):</u>**

1. Thời điểm nào trong ngày có nhiều giao dịch nhất? Có khung giờ nào giao dịch bất thường không?

2. Thành phố nào có tổng giá trị giao dịch cao nhất? Có liên hệ với dân số hoặc vị trí không?

3. Merchant nào có số lượng hoặc giá trị giao dịch cao nhất?

4. Thành phố hoặc merchant nào có tỷ lệ fraud cao bất thường?

5. Người dùng nào có nhiều giao dịch liên tiếp trong thời gian ngắn?

6. Giao dịch có giá trị lớn thường xảy ra vào thời điểm nào? Ở đâu?

7. Có xu hướng nào trong các giao dịch bị fraud không? (giờ, merchant, city,...)

8. Có sự khác biệt nào giữa giao dịch ngày thường và cuối tuần?

9. Có người dùng nào bị nhiều lỗi hoặc bị gắn cờ fraud nhiều hơn mức trung bình?

10. Từ các phân tích trên, hãy đề xuất cải tiến cho hệ thống để giảm gian lận hoặc tối ưu vận hành.
