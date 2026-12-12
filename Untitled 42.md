# **CHƯƠNG 1. TỔNG QUAN VỀ ĐỀ TÀI**

Chương 1 trình bày bối cảnh hình thành đề tài, lý do lựa chọn, mục tiêu nghiên cứu, phạm vi thực hiện và phương pháp tiếp cận. Nội dung được xây dựng theo định hướng **Big Data Engineering**, tập trung vào quá trình thu thập, truyền tải, xử lý, lưu trữ và trực quan hóa dữ liệu lớn. Đề tài được triển khai với kiến trúc sử dụng là Python Producers, Apache Kafka, Apache Flink, ClickHouse và Grafana.

## **1.1. Đặt vấn đề**

### **1.1.1. Bối cảnh**

Trong những năm gần đây, sự phát triển của Internet, các nền tảng giao dịch trực tuyến, hệ thống tài chính và các dịch vụ số đã tạo ra lượng dữ liệu ngày càng lớn. Dữ liệu được sinh ra liên tục từ nhiều nguồn khác nhau, bao gồm hệ thống giao dịch, nền tảng thương mại điện tử, mạng xã hội, thiết bị IoT và các dịch vụ cung cấp dữ liệu trực tuyến. Đặc điểm của nguồn dữ liệu hiện đại không chỉ nằm ở quy mô lớn mà còn thể hiện ở tốc độ phát sinh nhanh, sự đa dạng về định dạng và yêu cầu xử lý ngày càng phức tạp. Các phương pháp lưu trữ và xử lý dữ liệu truyền thống có thể gặp hạn chế khi phải tiếp nhận liên tục một lượng lớn dữ liệu từ nhiều nguồn, đồng thời đảm bảo khả năng mở rộng và tính ổn định của hệ thống. Trong bối cảnh đó, Big Data Engineering trở thành một lĩnh vực quan trọng, tập trung vào việc xây dựng hạ tầng và quy trình kỹ thuật để thu thập, truyền tải, xử lý, lưu trữ và cung cấp dữ liệu cho các hoạt động phân tích. Thay vì chỉ tập trung vào thuật toán khai phá dữ liệu hoặc xây dựng mô hình học máy, Big Data Engineering chú trọng đến toàn bộ vòng đời dữ liệu, từ khi dữ liệu được tạo ra cho đến khi được lưu trữ và khai thác.

Một hệ thống Big Data hoàn chỉnh thường cần giải quyết các vấn đề sau:

- **Data Ingestion:** Thu thập dữ liệu từ nhiều nguồn khác nhau.
- **Data Integration:** Tích hợp dữ liệu có cấu trúc và định dạng khác nhau.
- **Distributed Messaging:** Truyền tải và phân phối dữ liệu giữa các thành phần.
- **Data Processing:** Xử lý và biến đổi dữ liệu theo yêu cầu nghiệp vụ.
- **Data Storage:** Lưu trữ dữ liệu với khả năng mở rộng và truy vấn hiệu quả.
- **Data Visualization:** Trình bày kết quả và hỗ trợ giám sát hệ thống.

Do đó, việc nghiên cứu và xây dựng một hệ thống xử lý dữ liệu phân tán là một hướng tiếp cận phù hợp để tìm hiểu các nguyên lý và công nghệ cốt lõi của Big Data Engineering.
### **1.1.2. Bài toán đặt ra**

Trong lĩnh vực tài chính, dữ liệu thị trường được tạo ra từ nhiều nguồn như sàn giao dịch, nhà cung cấp dữ liệu kinh tế, tổ chức tài chính và các hệ thống công bố thông tin. Các loại dữ liệu này có những đặc điểm khác nhau:

- Dữ liệu giá và khối lượng giao dịch được cập nhật theo thời gian.
- Dữ liệu tiền mã hóa có thể được phát sinh liên tục trong suốt ngày.
- Dữ liệu ngoại hối phản ánh sự biến động của tỷ giá giữa các đồng tiền.
- Dữ liệu kinh tế vĩ mô thường được công bố theo những chu kỳ nhất định.
- Dữ liệu báo cáo tài chính có cấu trúc và tần suất cập nhật khác với dữ liệu thị trường.

Việc thu thập các loại dữ liệu này từ nhiều nguồn độc lập đặt ra một số thách thức về mặt kỹ thuật.

**Thứ nhất, sự khác biệt về nguồn và định dạng dữ liệu**: Mỗi nhà cung cấp có thể sử dụng API, cấu trúc dữ liệu, tên trường và định dạng thời gian khác nhau. Vì vậy, hệ thống cần có khả năng tiếp nhận và chuẩn hóa dữ liệu trước khi đưa vào các bước xử lý tiếp theo.

**Thứ hai, khả năng tiếp nhận dữ liệu liên tục**: Một số nguồn dữ liệu có tần suất cập nhật cao. Nếu việc thu thập và xử lý được thực hiện theo một quy trình đồng bộ, sự chậm trễ tại một thành phần có thể ảnh hưởng đến toàn bộ hệ thống.

**Thứ ba, khả năng mở rộng và phân phối xử lý**: Khi số lượng nguồn dữ liệu và khối lượng bản ghi tăng lên, một tiến trình xử lý đơn lẻ có thể không đáp ứng được yêu cầu về tài nguyên và hiệu năng. Hệ thống cần có khả năng phân phối công việc trên nhiều thành phần xử lý.

**Thứ tư, đảm bảo tính toàn vẹn của dữ liệu.**: Dữ liệu thu thập có thể chứa giá trị thiếu, bản ghi sai định dạng, dữ liệu trùng lặp hoặc các giá trị không hợp lệ. Nếu không được kiểm tra và xử lý, những vấn đề này có thể ảnh hưởng đến kết quả phân tích.

**Thứ năm, lưu trữ và khai thác dữ liệu hiệu quả.**

Dữ liệu lịch sử cần được tổ chức theo cách phù hợp để hỗ trợ truy vấn tổng hợp, phân tích theo thời gian và trực quan hóa. Việc lựa chọn hệ quản trị cơ sở dữ liệu và mô hình lưu trữ có ảnh hưởng trực tiếp đến hiệu quả khai thác dữ liệu. Từ những vấn đề trên, bài toán của đề tài là xây dựng một hệ thống Big Data có khả năng thu thập dữ liệu tài chính từ nhiều nguồn, truyền tải thông qua hệ thống thông điệp phân tán, xử lý dữ liệu bằng công nghệ Stream Processing, lưu trữ trên hệ quản trị cơ sở dữ liệu phân tích và cung cấp kết quả thông qua giao diện trực quan hóa.

### **1.1.3. Lý do lựa chọn đề tài**

Từ những vấn đề nêu trên, đề tài được lựa chọn nhằm nghiên cứu và vận dụng các công nghệ Big Data vào việc xây dựng một hệ thống xử lý dữ liệu tài chính có kiến trúc phân tán. Việc lựa chọn lĩnh vực dữ liệu tài chính xuất phát từ những đặc điểm phù hợp với bài toán Big Data:

- Dữ liệu được thu thập từ nhiều nhà cung cấp độc lập.
- Dữ liệu có nhiều loại khác nhau, bao gồm dữ liệu giá, giao dịch, tỷ giá, chỉ số kinh tế và báo cáo tài chính.
- Một số nguồn phát sinh dữ liệu liên tục, phù hợp để nghiên cứu Stream Processing.
- Dữ liệu lịch sử có thể được lưu trữ và khai thác thông qua các hệ thống OLAP.
- Kết quả xử lý có thể được trực quan hóa để đánh giá khả năng hoạt động của hệ thống.

Các công nghệ chính được sử dụng bao gồm:

| Công nghệ      | Lý do lựa chọn                                                           |
| -------------- | ------------------------------------------------------------------------ |
| Python         | Xây dựng các chương trình thu thập dữ liệu từ nhiều nguồn                |
| Apache Kafka   | Hỗ trợ truyền tải và phân phối dữ liệu thông qua hệ thống message broker |
| Apache Flink   | Thực hiện xử lý và biến đổi dữ liệu luồng                                |
| ClickHouse     | Lưu trữ dữ liệu dạng cột và hỗ trợ truy vấn phân tích                    |
| Grafana        | Trực quan hóa dữ liệu và giám sát Pipeline                               |
| Docker Compose | Triển khai và quản lý các dịch vụ trong môi trường container             |

Thông qua đề tài, người thực hiện có thể tiếp cận một quy trình Big Data Engineering tương đối hoàn chỉnh, đồng thời nghiên cứu những vấn đề thực tế như phân phối dữ liệu, xử lý lỗi, dữ liệu trùng lặp, cơ chế ghi dữ liệu và khả năng phục hồi của hệ thống.

## **1.2. Mục tiêu của đề tài**

### **1.2.1. Mục tiêu tổng quát**

Mục tiêu tổng quát của đề tài là nghiên cứu, phân tích và triển khai một hệ thống Big Data phục vụ thu thập, truyền tải, xử lý, lưu trữ và trực quan hóa dữ liệu thị trường tài chính từ nhiều nguồn khác nhau. Hệ thống hướng đến việc ứng dụng các công nghệ xử lý dữ liệu phân tán và xử lý dữ liệu luồng để xây dựng một Data Pipeline có khả năng tiếp nhận dữ liệu liên tục, chuẩn hóa dữ liệu đầu vào, lưu trữ tập trung và hỗ trợ khai thác thông tin phục vụ phân tích. Thông qua quá trình triển khai, đề tài tập trung làm rõ vai trò của từng công nghệ, cách thức các thành phần phối hợp với nhau và những vấn đề kỹ thuật phát sinh trong quá trình vận hành một hệ thống Big Data.

### **1.2.2. Mục tiêu cụ thể**

Để đạt được mục tiêu tổng quát, đề tài xác định các mục tiêu cụ thể như sau:

**Mục tiêu 1: Nghiên cứu cơ sở lý thuyết về Big Data Engineering.**

- Tìm hiểu khái niệm và đặc trưng của Big Data.
- Nghiên cứu kiến trúc hệ thống xử lý dữ liệu phân tán.
- Phân biệt Batch Processing và Stream Processing.
- Tìm hiểu các mô hình Data Pipeline, ETL và ELT.
- Nghiên cứu các vấn đề về khả năng mở rộng, tính chịu lỗi và tính nhất quán dữ liệu.

**Mục tiêu 2: Xây dựng hệ thống thu thập dữ liệu đa nguồn.**

- Tìm hiểu cách kết nối với các nhà cung cấp dữ liệu.
- Xây dựng các chương trình thu thập dữ liệu bằng Python.
- Tổ chức dữ liệu theo từng nhóm nghiệp vụ.
- Chuyển dữ liệu thành các thông điệp có cấu trúc.
- Gửi dữ liệu vào hệ thống Kafka.

**Mục tiêu 3: Xây dựng tầng truyền tải dữ liệu phân tán.**

- Triển khai Apache Kafka bằng Docker.
- Tổ chức dữ liệu thành các Topic.
- Cấu hình Partition và Replication.
- Nghiên cứu cơ chế lưu giữ dữ liệu.
- Tìm hiểu khả năng phân phối và tiếp nhận dữ liệu của Kafka.

**Mục tiêu 4: Xây dựng tầng xử lý dữ liệu.**

- Triển khai Apache Flink thông qua PyFlink.
- Kết nối Flink với Kafka.
- Thực hiện Parsing và Validation.
- Chuyển đổi dữ liệu về cấu trúc phù hợp.
- Xử lý các bản ghi không hợp lệ.
- Tổ chức quá trình ghi dữ liệu vào ClickHouse.

**Mục tiêu 5: Xây dựng tầng lưu trữ và phân tích.**

- Thiết kế cơ sở dữ liệu ClickHouse.
- Lựa chọn Storage Engine phù hợp.
- Tổ chức dữ liệu theo các bảng nghiệp vụ.
- Xử lý dữ liệu trùng lặp.
- Xây dựng các View phục vụ phân tích.
- Tìm hiểu và thực hiện các truy vấn tổng hợp dữ liệu.

**Mục tiêu 6: Xây dựng tầng trực quan hóa và giám sát.**

- Kết nối Grafana với ClickHouse.
- Xây dựng Dashboard phân tích dữ liệu thị trường.
- Xây dựng Dashboard theo dõi trạng thái Pipeline.
- Trực quan hóa các chỉ số và dữ liệu theo thời gian.

**Mục tiêu 7: Đánh giá hệ thống.**

- Kiểm tra khả năng hoạt động của toàn bộ Pipeline.
- Kiểm tra tính liên tục của quá trình truyền tải và xử lý.
- Đánh giá khả năng xử lý dữ liệu lỗi.
- Kiểm tra cơ chế Replay và Deduplication.
- Phân tích các hạn chế trong kiến trúc hiện tại.
- Đề xuất những hướng cải tiến phù hợp.

### **1.2.3. Các câu hỏi nghiên cứu**

Để định hướng quá trình nghiên cứu và đánh giá kết quả, đề tài tập trung giải quyết các câu hỏi sau:

| Mã  | Câu hỏi nghiên cứu                                                                                             |
| --- | -------------------------------------------------------------------------------------------------------------- |
| RQ1 | Làm thế nào để thu thập và tích hợp dữ liệu tài chính từ nhiều nguồn có cấu trúc khác nhau?                    |
| RQ2 | Apache Kafka hỗ trợ truyền tải và phân phối dữ liệu như thế nào trong kiến trúc Big Data?                      |
| RQ3 | Apache Flink thực hiện việc tiếp nhận, kiểm tra và biến đổi dữ liệu luồng như thế nào?                         |
| RQ4 | Làm thế nào để đảm bảo dữ liệu không bị mất khi xảy ra lỗi trong quá trình xử lý và ghi dữ liệu?               |
| RQ5 | ClickHouse tổ chức và lưu trữ dữ liệu như thế nào để hỗ trợ các truy vấn phân tích?                            |
| RQ6 | Làm thế nào để theo dõi trạng thái và đánh giá hoạt động của một Data Pipeline?                                |
| RQ7 | Những hạn chế nào còn tồn tại trong kiến trúc và cần được cải tiến để hướng đến môi trường triển khai thực tế? |

Các câu hỏi trên không chỉ tập trung vào việc triển khai công nghệ mà còn hướng đến việc hiểu rõ cơ chế vận hành và đánh giá tính phù hợp của từng thành phần trong hệ thống.

## **1.3. Đối tượng và phạm vi nghiên cứu**

### **1.3.1. Đối tượng nghiên cứu**

Đối tượng nghiên cứu của đề tài là hệ thống xử lý dữ liệu lớn theo kiến trúc Data Pipeline, trong đó tập trung vào các công nghệ và kỹ thuật thuộc lĩnh vực Big Data Engineering. Các đối tượng cụ thể bao gồm:

**a. Dữ liệu tài chính đa nguồn**: Nghiên cứu các loại dữ liệu được thu thập từ những nhà cung cấp khác nhau, bao gồm dữ liệu thị trường chứng khoán, tiền mã hóa, ngoại hối, kinh tế vĩ mô và thông tin tài chính doanh nghiệp.
**b. Hệ thống truyền tải dữ liệu**: Nghiên cứu Apache Kafka, tập trung vào cơ chế Topic, Partition, Broker, Replication, Consumer và các phương thức đảm bảo khả năng truyền tải dữ liệu.
**c. Hệ thống xử lý dữ liệu**: Nghiên cứu Apache Flink và PyFlink, tập trung vào DataStream Processing, Parsing, Transformation, Validation, Error Handling và cơ chế ghi dữ liệu.
**d. Hệ thống lưu trữ dữ liệu**: Nghiên cứu ClickHouse, tập trung vào Column-oriented Storage, MergeTree, ReplacingMergeTree, Data Part, SQL View và các kỹ thuật tối ưu truy vấn phân tích.
**e. Hệ thống trực quan hóa**: Nghiên cứu Grafana trong việc kết nối với cơ sở dữ liệu, xây dựng Dashboard và theo dõi hoạt động của Data Pipeline.

### **1.3.2. Phạm vi dữ liệu**

Đề tài tập trung vào dữ liệu tài chính và kinh tế được thu thập từ các nguồn trực tuyến. Các nguồn dữ liệu được sử dụng gồm:

| Nguồn dữ liệu     | Loại dữ liệu         | Nội dung                                                      |
| ----------------- | -------------------- | ------------------------------------------------------------- |
| Yahoo Finance     | Chứng khoán          | Giá cổ phiếu, chỉ số, hàng hóa và dữ liệu cơ bản doanh nghiệp |
| Binance           | Tiền mã hóa          | Giao dịch, dữ liệu giá và OHLCV                               |
| CoinGecko         | Tiền mã hóa          | Dữ liệu thị trường và thông tin tài sản                       |
| Frankfurter (ECB) | Ngoại hối            | Tỷ giá giữa các đồng tiền                                     |
| BLS               | Kinh tế vĩ mô        | Các chuỗi chỉ số kinh tế                                      |
| US Treasury       | Tài chính vĩ mô      | Dữ liệu lợi suất trái phiếu                                   |
| SEC EDGAR         | Báo cáo doanh nghiệp | Hồ sơ và báo cáo công bố của doanh nghiệp                     |

Phạm vi dữ liệu được chia thành các nhóm nghiệp vụ chính:
1. Dữ liệu giá chứng khoán và chỉ số thị trường.   
2. Dữ liệu giao dịch tiền mã hóa.
3. Dữ liệu OHLCV.
4. Dữ liệu thị trường tiền mã hóa.
5. Dữ liệu tỷ giá ngoại hối.
6. Dữ liệu chỉ số kinh tế vĩ mô.
7. Dữ liệu báo cáo tài chính và hồ sơ doanh nghiệp.
8. Dữ liệu sự kiện doanh nghiệp.
9. Dữ liệu giao dịch nội bộ của doanh nghiệp.

Việc lựa chọn nhiều nhóm dữ liệu giúp hệ thống thể hiện khả năng tiếp nhận và xử lý các nguồn dữ liệu có đặc điểm khác nhau.

### **1.3.3. Phạm vi công nghệ**

Đề tài tập trung nghiên cứu và triển khai các thành phần công nghệ sau:

| Tầng hệ thống     | Công nghệ              | Phạm vi nghiên cứu                               |
| ----------------- | ---------------------- | ------------------------------------------------ |
| Data Ingestion    | Python                 | Thu thập dữ liệu và gửi thông điệp               |
| Message Broker    | Apache Kafka           | Phân phối dữ liệu, Topic, Partition, Replication |
| Stream Processing | Apache Flink / PyFlink | Parsing, Transformation, Validation              |
| Data Storage      | ClickHouse             | Lưu trữ dạng cột và truy vấn OLAP                |
| Visualization     | Grafana                | Dashboard và giám sát                            |
| Infrastructure    | Docker Compose         | Triển khai và quản lý dịch vụ                    |

Phạm vi nghiên cứu tập trung vào quá trình phối hợp giữa các thành phần, thay vì nghiên cứu sâu thuật toán nội bộ của từng nền tảng.

### **1.3.4. Phạm vi triển khai**

Hệ thống được triển khai trong môi trường Docker Compose, hướng đến mục đích học tập, nghiên cứu và thử nghiệm cục bộ. Theo cấu hình được mô tả trong repository, hệ thống có các thông số chính:

| Thành phần        | Cấu hình được mô tả            |
| ----------------- | ------------------------------ |
| Data Producers    | 13 tiến trình thu thập dữ liệu |
| Kafka Broker      | 3 Broker                       |
| Kafka Topic       | 10 Topic                       |
| Partition         | 3 Partition cho mỗi Topic      |
| Kafka Replication | RF3                            |
| Flink             | PyFlink Job                    |
| Storage           | Một ClickHouse Instance        |
| Visualization     | 2 Grafana Dashboard            |

## **1.4. Phương pháp nghiên cứu**

### **1.4.1. Phương pháp nghiên cứu tài liệu**

Đề tài tiến hành thu thập và nghiên cứu các tài liệu học thuật, tài liệu kỹ thuật và tài liệu chính thức liên quan đến Big Data Engineering. Các nguồn tài liệu bao gồm:

- Các bài báo khoa học về kiến trúc Big Data và hệ thống xử lý phân tán.
- Tài liệu chính thức của Apache Kafka.
- Tài liệu chính thức của Apache Flink.
- Tài liệu chính thức của ClickHouse.
- Tài liệu chính thức của Grafana.

Phương pháp này được sử dụng để xây dựng cơ sở lý thuyết, tìm hiểu nguyên lý hoạt động của các công nghệ và làm căn cứ giải thích những quyết định thiết kế hệ thống.

### **1.4.2. Phương pháp thực nghiệm**

Phương pháp thực nghiệm được sử dụng để kiểm tra khả năng hoạt động của các thành phần và toàn bộ Data Pipeline.

Các bước thực hiện bao gồm:

1. Chuẩn bị môi trường Docker và các biến cấu hình.
2. Khởi chạy các dịch vụ trong hệ thống.
3. Khởi tạo Kafka Topic và ClickHouse Schema.
4. Khởi chạy các Producer để thu thập dữ liệu.
5. Kiểm tra quá trình truyền tải thông điệp vào Kafka.
6. Khởi chạy Flink Job và theo dõi quá trình xử lý.
7. Kiểm tra dữ liệu được ghi vào ClickHouse.
8. Thực hiện các truy vấn phân tích.
9. Kiểm tra kết quả hiển thị trên Grafana.

Quá trình kiểm thử được thực hiện thông qua các công cụ và lệnh được cung cấp trong repository, đặc biệt là `make smoke`, `make check-data`, `make test` và `make test-topics`.

### **1.4.3. Phương pháp đánh giá**

Đề tài sử dụng phương pháp đánh giá định tính và định lượng để phân tích hoạt động của hệ thống.

**Đánh giá định tính:**

- Kiểm tra khả năng tích hợp giữa các thành phần.
- Đánh giá tính hợp lý của kiến trúc Data Pipeline.
- Phân tích khả năng xử lý dữ liệu không hợp lệ.
- Đánh giá cơ chế Replay và Deduplication.
- Xác định các điểm yếu trong kiến trúc hiện tại.

**Đánh giá định lượng:**

Các chỉ số sử dụng trong quá trình thực nghiệm bao gồm:

| Chỉ số            | Ý nghĩa                                                                         |
| ----------------- | ------------------------------------------------------------------------------- |
| Throughput        | Số lượng bản ghi được xử lý trong một đơn vị thời gian                          |
| Latency           | Thời gian từ khi dữ liệu được phát sinh đến khi có thể truy vấn ở hệ thống đích |
| Processing Rate   | Tốc độ xử lý dữ liệu của Flink                                                  |
| Error Rate        | Tỷ lệ bản ghi gặp lỗi                                                           |
| Data Completeness | Mức độ đầy đủ của dữ liệu đầu ra so với dữ liệu đầu vào                         |
| Storage Size      | Dung lượng dữ liệu được lưu trữ                                                 |
| Recovery Time     | Thời gian cần thiết để hệ thống hoạt động trở lại sau sự cố                     |

Các chỉ số trên là tiêu chí đánh giá đề xuất. Giá trị thực nghiệm chỉ được đưa vào báo cáo sau khi tiến hành đo đạc và ghi nhận kết quả thực tế.


## **1.5. Bố cục báo cáo**

Báo cáo được tổ chức thành sáu chương, trình bày từ cơ sở lý thuyết đến phân tích, thiết kế, triển khai và đánh giá hệ thống.

|Chương|Tên chương|Nội dung chính|
|---|---|---|
|1|Tổng quan về đề tài|Trình bày bối cảnh, lý do lựa chọn, mục tiêu, phạm vi và phương pháp nghiên cứu|
|2|Cơ sở lý thuyết|Trình bày kiến thức Big Data Engineering và nguyên lý hoạt động của các công nghệ sử dụng|
|3|Phân tích và thiết kế hệ thống|Phân tích yêu cầu, thiết kế kiến trúc tổng thể, luồng dữ liệu và thiết kế các thành phần|
|4|Triển khai hệ thống|Trình bày môi trường triển khai, cấu hình dịch vụ, xây dựng Producer, Kafka, Flink và ClickHouse|
|5|Thực nghiệm và đánh giá|Trình bày kịch bản kiểm thử, kết quả thực nghiệm, đánh giá hiệu năng và các hạn chế|
|6|Kết luận và hướng phát triển|Tổng kết kết quả, đánh giá mức độ hoàn thành và đề xuất hướng phát triển|

### **Nội dung cụ thể của từng chương**

**Chương 1 – Tổng quan về đề tài**: Giới thiệu bài toán, bối cảnh nghiên cứu và mục tiêu xây dựng hệ thống Big Data. Chương này xác định phạm vi thực hiện và phương pháp tiếp cận của đề tài.

**Chương 2 – Cơ sở lý thuyết**: Trình bày các kiến thức nền tảng về Big Data, kiến trúc xử lý dữ liệu phân tán, Data Pipeline, Stream Processing và các công nghệ Apache Kafka, Apache Flink, ClickHouse và Grafana.

**Chương 3 – Phân tích và thiết kế hệ thống**: Phân tích yêu cầu chức năng và phi chức năng, xác định các thành phần trong kiến trúc hệ thống, thiết kế luồng dữ liệu, cấu trúc Topic, mô hình lưu trữ và phương thức giao tiếp giữa các dịch vụ.

**Chương 4 – Triển khai hệ thống**: Trình bày quá trình triển khai các thành phần theo kiến trúc đã thiết kế, bao gồm cấu hình môi trường Docker Compose, xây dựng chương trình thu thập dữ liệu, cấu hình Kafka, phát triển Flink Job, thiết lập ClickHouse và tích hợp Grafana.

**Chương 5 – Thực nghiệm và đánh giá**: Trình bày các kịch bản kiểm thử, phương pháp thu thập số liệu, kết quả vận hành hệ thống và đánh giá các chỉ số hiệu năng. Đồng thời phân tích các vấn đề phát sinh trong thực nghiệm và những hạn chế còn tồn tại.

**Chương 6 – Kết luận và hướng phát triển**: Tổng kết kết quả nghiên cứu và triển khai, đánh giá mức độ hoàn thành mục tiêu, trình bày những hạn chế của hệ thống và đề xuất các hướng cải tiến.

# **CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VỀ BIG DATA VÀ CÁC CÔNG NGHỆ XỬ LÝ DỮ LIỆU PHÂN TÁN**

## **2.1. Tổng quan về Big Data**

### **2.1.1. Khái niệm Big Data**

Trong bối cảnh chuyển đổi số và sự phát triển của các hệ thống thông tin hiện đại, dữ liệu được tạo ra liên tục từ nhiều nguồn khác nhau như ứng dụng trực tuyến, thiết bị IoT, hệ thống giao dịch, mạng xã hội và các nền tảng cung cấp dịch vụ dữ liệu. Sự gia tăng nhanh chóng về khối lượng, tốc độ phát sinh và mức độ đa dạng của dữ liệu đã đặt ra những thách thức đáng kể đối với các hệ quản trị cơ sở dữ liệu và phương pháp xử lý dữ liệu truyền thống.

**Big Data (dữ liệu lớn)** là thuật ngữ dùng để mô tả những tập dữ liệu có quy mô, tốc độ phát sinh hoặc mức độ phức tạp vượt quá khả năng xử lý hiệu quả của các công cụ và phương pháp quản lý dữ liệu truyền thống. Big Data không chỉ đề cập đến kích thước dữ liệu mà còn bao hàm những yêu cầu về thu thập, truyền tải, lưu trữ, xử lý và phân tích dữ liệu trong môi trường phân tán.

Khác với hệ thống xử lý dữ liệu truyền thống thường tập trung vào một cơ sở dữ liệu hoặc một máy chủ, kiến trúc Big Data thường sử dụng nhiều thành phần phân tán để thực hiện các nhiệm vụ khác nhau. Dữ liệu có thể được thu thập từ nhiều nguồn, truyền tải thông qua hệ thống thông điệp, xử lý bởi các công cụ tính toán phân tán và lưu trữ trong những hệ quản trị được tối ưu cho từng mục đích sử dụng.

Trong phạm vi đề tài, Big Data được tiếp cận theo hướng **Big Data Engineering**, tập trung vào việc thiết kế và triển khai một quy trình xử lý dữ liệu hoàn chỉnh. Hệ thống sử dụng dữ liệu thị trường tài chính làm đối tượng ứng dụng, trong khi trọng tâm kỹ thuật nằm ở khả năng tích hợp dữ liệu đa nguồn, truyền tải dữ liệu phân tán, xử lý dữ liệu luồng, lưu trữ phân tích và trực quan hóa kết quả.

### **2.1.2. Đặc trưng của Big Data – Mô hình 5V**

Big Data thường được mô tả thông qua mô hình 5V, bao gồm Volume, Velocity, Variety, Veracity và Value. Đây là mô hình giúp phân tích những đặc điểm cơ bản của dữ liệu lớn cũng như xác định các yêu cầu kỹ thuật đối với hệ thống xử lý dữ liệu.

#### **a. Volume – Khối lượng dữ liệu**

Volume thể hiện tổng lượng dữ liệu được tạo ra, thu thập và lưu trữ trong hệ thống. Khối lượng dữ liệu có thể tăng nhanh theo thời gian do sự hoạt động liên tục của các nguồn dữ liệu. Đối với hệ thống truyền thống, việc xử lý một tập dữ liệu có kích thước lớn có thể gây ra tình trạng thiếu tài nguyên bộ nhớ, tăng thời gian truy vấn và làm giảm hiệu năng xử lý. Trong kiến trúc Big Data, vấn đề này thường được giải quyết thông qua:

- Phân chia dữ liệu thành nhiều phần (Partitioning).
- Lưu trữ dữ liệu phân tán.
- Xử lý song song trên nhiều tiến trình hoặc nút tính toán.
- Sử dụng các hệ quản trị cơ sở dữ liệu tối ưu cho từng loại truy vấn.

Trong dự án này hệ thống thu thập dữ liệu từ nhiều nhà cung cấp tài chính, bao gồm dữ liệu cổ phiếu, tiền mã hóa, ngoại hối và các chỉ số kinh tế. Dữ liệu được đưa vào Kafka, xử lý thông qua Flink và lưu trữ trong ClickHouse. Khi lượng dữ liệu tăng lên, kiến trúc cần có khả năng tiếp nhận và xử lý nhiều sự kiện mà không phụ thuộc hoàn toàn vào năng lực của một tiến trình đơn lẻ.

#### **b. Velocity – Tốc độ phát sinh và xử lý dữ liệu**

Velocity mô tả tốc độ dữ liệu được tạo ra, truyền tải và xử lý trong hệ thống. Đối với các hệ thống dữ liệu truyền thống, dữ liệu thường được thu thập theo từng khoảng thời gian và xử lý theo lô. Tuy nhiên, trong những trường hợp yêu cầu thông tin được cập nhật liên tục, việc chờ đến khi kết thúc một chu kỳ xử lý có thể làm giảm giá trị của dữ liệu. Stream Processing cho phép hệ thống tiếp nhận và xử lý các sự kiện ngay khi chúng được tạo ra hoặc nhận được.

Các chỉ số thường được sử dụng để đánh giá đặc trưng Velocity bao gồm:

- Throughput: số lượng sự kiện được xử lý trong một đơn vị thời gian.
- Latency: khoảng thời gian cần thiết để một sự kiện đi qua một hoặc nhiều giai đoạn xử lý.
- Ingestion Rate: tốc độ tiếp nhận dữ liệu đầu vào.
- Processing Rate: tốc độ xử lý dữ liệu của hệ thống.

Trong dự án Apache Kafka đảm nhiệm việc tiếp nhận và phân phối sự kiện dữ liệu, trong khi Apache Flink thực hiện xử lý dữ liệu luồng. Sự kết hợp này cho phép xây dựng quy trình xử lý dữ liệu liên tục thay vì phải chờ tập hợp toàn bộ dữ liệu trước khi thực hiện phân tích.

#### **c. Variety – Sự đa dạng của dữ liệu**

Variety thể hiện sự khác biệt về cấu trúc, định dạng và nguồn gốc dữ liệu. Trong thực tế, dữ liệu có thể tồn tại dưới nhiều hình thức:

| Loại dữ liệu         | Đặc điểm                                  | Ví dụ                       |
| -------------------- | ----------------------------------------- | --------------------------- |
| Structured Data      | Có cấu trúc rõ ràng, tuân theo Schema     | Bảng giá cổ phiếu, tỷ giá   |
| Semi-structured Data | Có cấu trúc nhưng không cố định hoàn toàn | JSON, XML                   |
| Unstructured Data    | Không tuân theo cấu trúc bảng cố định     | Văn bản, hình ảnh, âm thanh |

Việc tích hợp dữ liệu từ nhiều nguồn đòi hỏi hệ thống phải có khả năng chuyển đổi và chuẩn hóa dữ liệu trước khi đưa vào lưu trữ hoặc phân tích. Trong dự án sử dụng dữ liệu từ nhiều nhà cung cấp dữ liệu tài chính và mỗi nguồn sử dụng những cấu trúc JSON khác nhau, tên trường khác nhau và cách biểu diễn thời gian khác nhau. Vì vậy, hệ thống cần chuẩn hóa dữ liệu đầu vào nhằm đảm bảo khả năng xử lý thống nhất ở các giai đoạn tiếp theo.

#### **d. Veracity – Độ tin cậy của dữ liệu**

Veracity phản ánh mức độ chính xác, nhất quán và đáng tin cậy của dữ liệu. Dữ liệu thu thập từ các hệ thống bên ngoài có thể gặp nhiều vấn đề như:

- Giá trị bị thiếu.
- Dữ liệu sai định dạng.
- Bản ghi trùng lặp.
- Timestamp không hợp lệ.
- Giá trị nằm ngoài phạm vi hợp lý.
- Sự không đồng nhất giữa các nguồn dữ liệu.

Do đó, hệ thống Big Data cần có những cơ chế kiểm tra, xác thực và xử lý dữ liệu không hợp lệ. Trong quy trình xử lý của hệ thống, dữ liệu được tiếp nhận từ Kafka và xử lý thông qua Flink. Các bước phân tích, chuyển đổi và xử lý lỗi giúp hạn chế việc dữ liệu không hợp lệ được ghi trực tiếp vào hệ thống lưu trữ. Cơ chế xử lý bản ghi lỗi và Dead Letter Queue cũng góp phần hỗ trợ kiểm soát chất lượng dữ liệu.

#### **e. Value – Giá trị dữ liệu**

Value thể hiện khả năng khai thác thông tin hữu ích từ dữ liệu. Một hệ thống Big Data không chỉ cần thu thập và lưu trữ lượng dữ liệu lớn mà còn phải cung cấp khả năng biến dữ liệu thành thông tin có ý nghĩa phục vụ quá trình phân tích và ra quyết định. Trong lĩnh vực tài chính, dữ liệu sau khi được xử lý có thể được sử dụng để:

- Theo dõi biến động giá tài sản.
- Phân tích xu hướng thị trường.
- Tính toán các chỉ báo kỹ thuật.
- Đánh giá mức độ biến động.
- Hỗ trợ quan sát các chỉ số kinh tế.

Trong hệ thống ClickHouse cung cấp khả năng truy vấn phân tích dữ liệu, trong khi Grafana hỗ trợ trực quan hóa các chỉ số tài chính và trạng thái hoạt động của hệ thống.
#### **Tổng hợp mô hình 5V**

| Đặc trưng | Ý nghĩa                    | Thành phần liên quan trong đề tài |
| --------- | -------------------------- | --------------------------------- |
| Volume    | Khối lượng dữ liệu lớn     | Kafka, ClickHouse                 |
| Velocity  | Tốc độ phát sinh và xử lý  | Kafka, Flink                      |
| Variety   | Đa dạng nguồn và định dạng | Data Producers, Flink             |
| Veracity  | Độ chính xác và tin cậy    | Flink, xử lý lỗi, Deduplication   |
| Value     | Khai thác giá trị dữ liệu  | ClickHouse, Grafana               |

Mô hình 5V cho thấy một hệ thống Big Data cần được thiết kế như một quy trình xử lý tổng thể. Mỗi thành phần đảm nhiệm một vai trò riêng nhưng phải phối hợp với những thành phần còn lại để đáp ứng các yêu cầu về thu thập, xử lý, lưu trữ và khai thác dữ liệu.

### **2.1.3. Kiến trúc hệ thống Big Data**

Để đáp ứng các yêu cầu về khối lượng, tốc độ và sự đa dạng của dữ liệu, hệ thống Big Data thường được tổ chức thành nhiều lớp chức năng. Mỗi lớp đảm nhiệm một giai đoạn trong vòng đời dữ liệu, từ thu thập đến khai thác thông tin. Một kiến trúc Big Data điển hình có thể bao gồm các lớp sau:

**a. Data Source Layer**

Đây là lớp cung cấp dữ liệu đầu vào cho hệ thống. Nguồn dữ liệu có thể đến từ cơ sở dữ liệu, API, thiết bị IoT, hệ thống giao dịch hoặc các nền tảng trực tuyến. Đặc điểm của lớp này là dữ liệu có thể được tạo ra từ nhiều hệ thống độc lập, có định dạng và tần suất phát sinh khác nhau.

**b. Data Ingestion Layer**

Lớp này chịu trách nhiệm tiếp nhận dữ liệu từ các nguồn bên ngoài và đưa vào hệ thống xử lý tập trung. Các nhiệm vụ chính bao gồm:

- Kết nối với các nguồn dữ liệu.
- Thu thập dữ liệu theo lịch trình hoặc liên tục.
- Kiểm tra dữ liệu đầu vào.
- Đóng gói dữ liệu theo định dạng phù hợp.
- Chuyển dữ liệu đến hệ thống truyền tải.
    

**c. Data Storage and Messaging Layer**

Lớp này đảm nhiệm việc tiếp nhận, lưu giữ tạm thời và phân phối dữ liệu giữa các thành phần trong hệ thống. Một hệ thống truyền tải thông điệp phân tán như Apache Kafka có thể đảm nhiệm vai trò này. Thay vì yêu cầu các thành phần sản xuất dữ liệu kết nối trực tiếp với thành phần xử lý, Kafka đóng vai trò trung gian, giúp giảm sự phụ thuộc giữa Producer và Consumer.

**d. Data Processing Layer**

Đây là lớp thực hiện các phép biến đổi và tính toán trên dữ liệu đã thu thập. Các hoạt động phổ biến bao gồm:

- Làm sạch dữ liệu.
- Chuẩn hóa cấu trúc dữ liệu.
- Lọc dữ liệu.
- Kết hợp dữ liệu từ nhiều nguồn.
- Tính toán các chỉ số tổng hợp.
- Xử lý dữ liệu theo cửa sổ thời gian.

Trong hệ thống xử lý dữ liệu luồng, Apache Flink có thể thực hiện những nhiệm vụ này theo mô hình xử lý phân tán.

**e. Data Storage Layer**

Sau khi được xử lý, dữ liệu cần được lưu trữ để phục vụ truy vấn, phân tích và khai thác. Việc lựa chọn công nghệ lưu trữ phụ thuộc vào mục đích sử dụng. Ví dụ:

- Hệ quản trị quan hệ phù hợp với các giao dịch có cấu trúc.
- Hệ thống lưu trữ phân tán phù hợp với dữ liệu có quy mô lớn.
- Cơ sở dữ liệu dạng cột phù hợp với các truy vấn phân tích trên nhiều bản ghi.

Trong đề tài, ClickHouse đảm nhiệm vai trò lưu trữ dữ liệu phục vụ phân tích.

**f. Data Analytics and Visualization Layer**

Lớp cuối cùng cung cấp khả năng truy vấn, tổng hợp và biểu diễn dữ liệu dưới dạng thông tin dễ tiếp cận. Các công cụ trực quan hóa cho phép người dùng quan sát sự biến động của dữ liệu, theo dõi các chỉ số và giám sát hoạt động của hệ thống. Trong đề tài, Grafana được sử dụng để kết nối với ClickHouse và xây dựng các Dashboard.

### **2.1.4. Xử lý dữ liệu phân tán**

Xử lý dữ liệu phân tán là phương pháp chia nhỏ công việc xử lý và phân phối chúng đến nhiều tiến trình hoặc nút tính toán khác nhau. Thay vì yêu cầu một máy tính thực hiện toàn bộ quá trình, hệ thống sử dụng nhiều tài nguyên tính toán để xử lý các phần dữ liệu song song. Giả sử một tập dữ liệu \(D\) được chia thành \(n\) phần:

\[ D = D_1 \cup D_2 \cup \cdots \cup D_n \]

Trong đó, mỗi \(D_i\) là một phần dữ liệu được giao cho một tiến trình xử lý. Kết quả tổng hợp được biểu diễn:

\[ R = F(D_1) \oplus F(D_2) \oplus \cdots \oplus F(D_n) \]

Trong đó:

- \(F\) là hàm xử lý được thực hiện trên từng phần dữ liệu.
- \(\oplus\) là phép kết hợp kết quả của các tiến trình.

Cách tiếp cận này có thể giúp tăng thông lượng xử lý khi bài toán có thể phân chia và kết hợp kết quả phù hợp.

Tuy nhiên, xử lý phân tán cũng phát sinh một số vấn đề:

- Chi phí truyền dữ liệu giữa các nút.
- Đồng bộ hóa trạng thái.
- Phân phối công việc không đồng đều.
- Xử lý lỗi khi một tiến trình hoặc nút tính toán gặp sự cố.
- Đảm bảo tính nhất quán của kết quả.
 
Một số khái niệm quan trọng trong xử lý phân tán:

| Khái niệm       | Ý nghĩa                                    |
| --------------- | ------------------------------------------ |
| Parallelism     | Khả năng thực hiện nhiều tác vụ đồng thời  |
| Partitioning    | Chia dữ liệu thành các phần độc lập        |
| Replication     | Tạo bản sao dữ liệu trên nhiều nút         |
| Fault Tolerance | Khả năng tiếp tục hoạt động khi xảy ra lỗi |
| Scalability     | Khả năng đáp ứng khi quy mô công việc tăng |
| Load Balancing  | Phân phối công việc giữa các tài nguyên    |

Trong đề tài Kafka sử dụng Partition để phân chia luồng dữ liệu; Flink sử dụng các Task và Subtask để thực hiện xử lý song song; ClickHouse tổ chức dữ liệu thành các phần lưu trữ và sử dụng cơ chế hợp nhất dữ liệu ở tầng lưu trữ. Như vậy, tính phân tán được thể hiện ở nhiều giai đoạn khác nhau chứ không chỉ nằm trong một công nghệ riêng lẻ.

## **2.2. Các mô hình xử lý dữ liệu trong Big Data**

Trong hệ thống Big Data, cách tổ chức xử lý dữ liệu ảnh hưởng trực tiếp đến độ trễ, thông lượng, khả năng mở rộng và độ phức tạp của kiến trúc. Hai mô hình cơ bản là Batch Processing và Stream Processing.

### **2.2.1. Xử lý dữ liệu theo lô (Batch Processing)**

Batch Processing là phương pháp thu thập dữ liệu trong một khoảng thời gian hoặc một tập dữ liệu xác định, sau đó thực hiện xử lý toàn bộ tập dữ liệu đó như một đơn vị công việc.

Quy trình cơ bản:

1. Thu thập dữ liệu.
2. Lưu trữ dữ liệu vào hệ thống.
3. Tập hợp dữ liệu thành một tập dữ liệu hữu hạn.
4. Thực hiện các phép biến đổi và tính toán.
5. Lưu kết quả vào hệ thống đích.
    

Ví dụ, một hệ thống tài chính có thể thu thập dữ liệu giao dịch trong một ngày và thực hiện tính toán tổng khối lượng giao dịch vào cuối ngày.

Một đặc điểm của Batch Processing là quá trình xử lý thường được kích hoạt theo lịch trình hoặc khi tập dữ liệu đạt đến một điều kiện xác định.

**Ưu điểm:**

- Phù hợp với việc xử lý khối lượng dữ liệu lịch sử lớn.
- Dễ tổ chức các công việc tính toán theo từng giai đoạn.
- Có thể tối ưu hiệu năng khi xử lý dữ liệu theo lô lớn.
- Thuận lợi cho các phép tính tổng hợp và phân tích lịch sử.
    

**Hạn chế:**

- Kết quả không được cập nhật liên tục.
- Thời gian chờ phụ thuộc vào chu kỳ thu thập dữ liệu.
- Không phù hợp với những ứng dụng yêu cầu phản hồi nhanh.
- Có thể gây ra độ trễ lớn nếu dữ liệu chỉ được xử lý vào cuối chu kỳ.
    

### **2.2.2. Xử lý dữ liệu luồng (Stream Processing)**

Stream Processing là phương pháp xử lý dữ liệu liên tục khi các sự kiện được tạo ra hoặc tiếp nhận từ nguồn dữ liệu Thay vì chờ tập hợp toàn bộ dữ liệu, hệ thống xử lý từng sự kiện hoặc một nhóm sự kiện nhỏ ngay khi chúng sẵn sàng.

Quy trình cơ bản:

1. Nguồn dữ liệu tạo ra sự kiện.
2. Sự kiện được truyền vào hệ thống xử lý.
3. Hệ thống kiểm tra và biến đổi dữ liệu.
4. Kết quả được cập nhật vào hệ thống lưu trữ hoặc hệ thống đầu ra.
5. Quy trình tiếp tục khi có sự kiện mới.

Ví dụ, khi một giao dịch tiền mã hóa phát sinh, hệ thống có thể tiếp nhận sự kiện, kiểm tra thông tin giao dịch và đưa dữ liệu vào hệ thống phân tích mà không cần chờ đến cuối ngày.

**Ưu điểm:**

- Giảm thời gian chờ trước khi xử lý dữ liệu.
- Hỗ trợ phân tích dữ liệu gần thời gian thực.
- Phù hợp với các hệ thống có dữ liệu phát sinh liên tục.
- Cho phép phát hiện sự kiện và biến động ngay trong quá trình vận hành.
    
**Hạn chế:**

- Phức tạp trong việc quản lý trạng thái xử lý.
- Phải xử lý dữ liệu đến muộn hoặc không đúng thứ tự.
- Cần cơ chế phục hồi khi tiến trình gặp lỗi.
- Việc đảm bảo tính chính xác khi xử lý dữ liệu phân tán đòi hỏi thiết kế cẩn thận.

### **2.2.3. So sánh Batch Processing và Stream Processing**

| Tiêu chí              | Batch Processing     | Stream Processing                  |
| --------------------- | -------------------- | ---------------------------------- |
| Đầu vào               | Tập dữ liệu hữu hạn  | Luồng dữ liệu liên tục             |
| Cách xử lý            | Theo từng lô         | Liên tục                           |
| Độ trễ                | Thường cao hơn       | Có thể thấp                        |
| Khả năng cập nhật     | Theo chu kỳ          | Liên tục                           |
| Quản lý trạng thái    | Thường đơn giản hơn  | Phức tạp hơn                       |
| Xử lý dữ liệu lịch sử | Phù hợp              | Có thể thực hiện                   |
| Ứng dụng              | Báo cáo định kỳ, ETL | Giám sát, phân tích thời gian thực |

Cần lưu ý rằng Stream Processing không đồng nghĩa với việc mỗi bản ghi luôn được xử lý ngay lập tức. Độ trễ thực tế còn phụ thuộc vào cấu hình hệ thống, tốc độ nguồn dữ liệu, cơ chế gom nhóm, tài nguyên tính toán và hệ thống lưu trữ.

### **2.2.4. Lambda Architecture**

Lambda Architecture là mô hình kiến trúc dữ liệu lớn kết hợp xử lý theo lô và xử lý luồng nhằm đáp ứng đồng thời nhu cầu phân tích dữ liệu lịch sử và dữ liệu mới phát sinh.

Kiến trúc này thường gồm ba lớp:

**a. Batch Layer**
	Lưu trữ dữ liệu lịch sử và thực hiện các phép tính trên tập dữ liệu lớn. Kết quả thường có độ chính xác cao nhưng cần thời gian xử lý.
**b. Speed Layer**
	Xử lý dữ liệu mới phát sinh liên tục nhằm cung cấp kết quả với độ trễ thấp.
**c. Serving Layer**
	Tiếp nhận kết quả từ Batch Layer và Speed Layer, sau đó cung cấp dữ liệu cho các ứng dụng truy vấn và phân tích.

![Lambda Architecture | element61](https://images.openai.com/static-rsc-4/JFrTpQ8IoxE60lNznfSEuCEzVnTnax5uzeZ6-8nVnB_4RtJ-NvR1PgoDyR_itBaPPKJLUNhqDp3gaevx4zpc8OMHFx_UAee1gRO97QHdQ_SM9lP1aX9QsARdTDETsBlnG5X9_zsXPjYcvzJhLRsZiSCSKK2yug7XbwV84nyVExo?purpose=inline)



Ưu điểm của Lambda Architecture là có thể kết hợp khả năng phân tích lịch sử với khả năng cập nhật nhanh. Tuy nhiên, kiến trúc này có nhược điểm là phải duy trì hai quy trình xử lý riêng biệt. Logic nghiệp vụ có thể phải được triển khai ở cả Batch Layer và Speed Layer, làm tăng độ phức tạp trong phát triển và bảo trì.

### **2.2.5. Kappa Architecture**

Kappa Architecture là một mô hình kiến trúc tập trung vào xử lý dữ liệu luồng. Thay vì duy trì hai quy trình xử lý riêng biệt như Lambda Architecture, Kappa sử dụng một pipeline xử lý luồng làm trung tâm. Dữ liệu được lưu giữ trong một hệ thống log phân tán. Khi cần xử lý lại dữ liệu lịch sử, hệ thống có thể đọc lại các sự kiện từ vị trí thích hợp trong log và thực hiện lại quá trình xử lý.

![Exploring Kappa Architecture with Pathway](https://images.openai.com/static-rsc-4/JINxhipABYxCKmnDUPUOUm9rIJ8Jwyk5d0hqiApnfNG1YJDWyqPs69boMof-A2odvLzXHgpPxWg1niIjhHIYheodpcOZZwCk7rEObtEqbnVuinFdrUUVvmbU7ZZHO1pbwpWuTiQNA0-YB3yy_hUaKchqKEDhuuQq1E968OBZbuE?purpose=inline)


Ưu điểm:

- Giảm sự trùng lặp logic giữa Batch và Speed Layer.
- Kiến trúc tập trung vào xử lý luồng.
- Hỗ trợ Replay dữ liệu.
- Phù hợp với các ứng dụng có nguồn dữ liệu phát sinh liên tục.
    

Hạn chế:

- Phụ thuộc vào khả năng lưu giữ và Replay dữ liệu.
- Việc xử lý lại dữ liệu lịch sử có thể tiêu tốn nhiều tài nguyên.
- Cần thiết kế cẩn thận về trạng thái và khả năng phục hồi.
    

### **2.2.6. Mô hình xử lý được áp dụng trong đề tài**

Đề tài sử dụng kiến trúc xử lý dữ liệu luồng với Apache Kafka đóng vai trò trung gian truyền tải và Apache Flink thực hiện xử lý dữ liệu.

Luồng xử lý tổng quát:

```
Nguồn dữ liệu
      |
      v
Data Producers
      |
      v
Apache Kafka
      |
      v
Apache Flink
      |
      v
ClickHouse
      |
      v
Grafana
```

Cách tổ chức này có một số đặc điểm gần với tư tưởng của Kappa Architecture:

- Dữ liệu được tiếp nhận và lưu giữ trong Kafka.
- Flink thực hiện xử lý dữ liệu liên tục.
- Kafka hỗ trợ đọc lại dữ liệu theo Offset trong thời gian lưu giữ.
- ClickHouse cung cấp dữ liệu đã xử lý cho hoạt động phân tích.
    

Tuy nhiên, không nên khẳng định hệ thống triển khai đầy đủ Kappa Architecture chỉ dựa trên sơ đồ này. Để đạt được khả năng Replay và tái xử lý lịch sử hoàn chỉnh, cần xem xét thêm chiến lược quản lý Offset, thời gian lưu giữ dữ liệu, trạng thái Flink và tính nhất quán khi ghi dữ liệu đầu ra. 

Nghiên cứu của Carbone và cộng sự (2015) trình bày cách Apache Flink thống nhất xử lý dữ liệu luồng và dữ liệu theo lô trên một mô hình thực thi chung. Đây là cơ sở lý thuyết phù hợp để giải thích việc lựa chọn Flink cho hệ thống.


## **2.3. Thu thập và tích hợp dữ liệu trong Big Data**

### **2.3.1. Khái niệm Data Ingestion**

Data Ingestion là quá trình thu thập dữ liệu từ các nguồn khác nhau và đưa dữ liệu vào một hệ thống lưu trữ hoặc xử lý tập trung. Trong kiến trúc Big Data, Data Ingestion là bước đầu tiên của Data Pipeline. Chất lượng và hiệu quả của quá trình này ảnh hưởng trực tiếp đến những giai đoạn tiếp theo.

Các nguồn dữ liệu thường gặp:

- API từ các dịch vụ bên ngoài.
- Cơ sở dữ liệu quan hệ.
- Cơ sở dữ liệu NoSQL.
- Hệ thống giao dịch.
- Thiết bị IoT.
- Tệp dữ liệu và hệ thống lưu trữ.

Có hai phương thức thu thập dữ liệu phổ biến:

**a. Batch Ingestion**

Dữ liệu được thu thập theo từng đợt hoặc theo lịch trình.

Ví dụ: hệ thống lấy dữ liệu tỷ giá mỗi 30 phút và gửi vào hệ thống xử lý.

**b. Streaming Ingestion**

Dữ liệu được tiếp nhận liên tục khi có sự kiện mới.

Ví dụ: hệ thống nhận các sự kiện giao dịch từ Binance thông qua WebSocket và chuyển chúng đến Kafka.

Trong dự án, các Producer được tổ chức thành những nhóm theo lĩnh vực dữ liệu: `equities`, `crypto`, `forex` và `macro`. 

### **2.3.2. Data Pipeline**

Data Pipeline là chuỗi các bước xử lý dữ liệu được tổ chức nhằm chuyển dữ liệu từ nguồn ban đầu thành dữ liệu có thể sử dụng ở hệ thống đích.

Một Data Pipeline cơ bản có thể được mô tả như sau:

\[ Source \rightarrow Ingestion \rightarrow Processing \rightarrow Storage \rightarrow Analytics \]

Trong đó:

|Giai đoạn|Chức năng|
|---|---|
|Source|Tạo hoặc cung cấp dữ liệu|
|Ingestion|Tiếp nhận dữ liệu|
|Processing|Làm sạch và biến đổi|
|Storage|Lưu trữ dữ liệu|
|Analytics|Truy vấn và khai thác thông tin|

Một Data Pipeline cần đảm bảo các yêu cầu:

- Tính liên tục của luồng dữ liệu.
- Khả năng xử lý lỗi.
- Khả năng mở rộng.
- Tính nhất quán của dữ liệu.
- Khả năng giám sát và kiểm tra.

Trong đề tài, Data Pipeline được triển khai bằng cách kết hợp Python Producers, Kafka, Flink, ClickHouse và Grafana.

### **2.3.3. ETL và ELT**

ETL và ELT là hai phương pháp phổ biến trong quá trình tích hợp và xử lý dữ liệu.

**a. ETL – Extract, Transform, Load**

ETL gồm ba bước:

1. Extract: trích xuất dữ liệu từ nguồn.
2. Transform: làm sạch, chuẩn hóa và biến đổi dữ liệu.
3. Load: ghi dữ liệu vào hệ thống đích.
    

![Understanding Data Pipelines: From Ingestion to Consumption](https://images.openai.com/static-rsc-4/p7jR2u0TZMrUTsPRgIbLm9mbrPmj3aIyLXCXIDpUhGVXeUsV8WlybpF9ZhjVI6pudyNw2M4sA7puQYh0A7cDxaBclwHEkwnMPtzEv0pawnXlHcdFPfkAzIdjVhxeeenQOzX8u_JuFKHnCkBqG_jTYHCgOmq7VLSytBGD5aNG5EI?purpose=inline)


Ví dụ, dữ liệu giá cổ phiếu được thu thập từ API, chuyển đổi timestamp, chuẩn hóa tên trường và kiểm tra giá trị trước khi ghi vào cơ sở dữ liệu.

**b. ELT – Extract, Load, Transform**

ELT thay đổi thứ tự giữa hai bước Transform và Load:

1. Extract: thu thập dữ liệu.
2. Load: đưa dữ liệu vào hệ thống lưu trữ.
3. Transform: thực hiện biến đổi trong hệ thống đích.
    

![ETL vs ELT: Which One Should You Use and Why? - DEV Community](https://images.openai.com/static-rsc-4/gHlJy8e_1P6k3SyDyyDa31oNCRNPRhmY0MNkVYdYZCEJGSZ634EYXOo62AaaljgGRH4htIwx6YoYQOMz4gaGjLjdLuwgajq_2_nnRHCyTe0WhfnB1k_7mKEDnBhtUZ9ot1M8nQZkNdiSkQccwzrsfA2ckTDNJS3G4FNoTCWaqsc?purpose=inline)



ELT thường phù hợp với các nền tảng lưu trữ có khả năng tính toán và truy vấn phân tích mạnh.

### **2.3.4. So sánh ETL và ELT**

| Tiêu chí              | ETL                                     | ELT                                 |
| --------------------- | --------------------------------------- | ----------------------------------- |
| Thứ tự                | Extract – Transform – Load              | Extract – Load – Transform          |
| Nơi biến đổi          | Trước khi lưu trữ                       | Sau khi lưu trữ                     |
| Dữ liệu đầu vào       | Thường được chuẩn hóa trước             | Có thể giữ gần với dữ liệu gốc      |
| Yêu cầu hệ thống đích | Tập trung lưu trữ                       | Có khả năng xử lý và biến đổi       |
| Phù hợp               | Quy trình tích hợp dữ liệu truyền thống | Nền tảng phân tích dữ liệu hiện đại |

Trong hệ thống được nghiên cứu, quá trình xử lý không hoàn toàn tương ứng với một quy trình ETL hoặc ELT truyền thống. Dữ liệu được biến đổi một phần trong Flink trước khi ghi vào ClickHouse; sau đó các View trong ClickHouse tiếp tục thực hiện những phép biến đổi và tính toán phục vụ phân tích. Do đó, có thể mô tả đây là một **pipeline xử lý kết hợp giữa biến đổi trong luồng và biến đổi tại tầng lưu trữ**.

### **2.3.5. Data Serialization**

Serialization là quá trình chuyển đổi dữ liệu hoặc đối tượng trong bộ nhớ thành một định dạng có thể truyền tải hoặc lưu trữ.

Trong các hệ thống phân tán, Serialization đóng vai trò quan trọng vì dữ liệu phải được truyền giữa những thành phần có thể được viết bằng các ngôn ngữ lập trình hoặc chạy trên những môi trường khác nhau.

Các định dạng thường gặp:

|Định dạng|Đặc điểm|
|---|---|
|JSON|Dễ đọc, linh hoạt, phổ biến trong API|
|XML|Có cấu trúc phân cấp, hỗ trợ Schema|
|Avro|Hỗ trợ Schema và Serialization nhị phân|
|Protocol Buffers|Định dạng nhị phân gọn, có Schema|
|Parquet|Định dạng lưu trữ dạng cột, phù hợp phân tích|

Trong dự án, dữ liệu được các Producer gửi đến Kafka và được Flink phân tích, chuyển đổi. Các nhà cung cấp sử dụng nhiều nguồn dữ liệu khác nhau, vì vậy việc chuẩn hóa cấu trúc dữ liệu là một nhiệm vụ quan trọng của hệ thống.

## **2.4. Hệ thống truyền tải thông điệp phân tán – Apache Kafka**

### **2.4.1. Tổng quan về Apache Kafka**

Apache Kafka là một nền tảng truyền tải sự kiện phân tán (Distributed Event Streaming Platform), được thiết kế để thu thập, lưu trữ và phân phối lượng lớn sự kiện với khả năng mở rộng cao. Kafka ban đầu được phát triển tại LinkedIn nhằm giải quyết nhu cầu thu thập và xử lý dữ liệu log có thông lượng cao và độ trễ thấp. Trong nghiên cứu _Kafka: A Distributed Messaging System for Log Processing_, Kreps, Narkhede và Rao (2011) trình bày kiến trúc Kafka dựa trên mô hình log phân tán, trong đó dữ liệu được ghi tuần tự và có thể được tiêu thụ bởi nhiều ứng dụng khác nhau.


Trong hệ thống Big Data, Kafka đóng vai trò trung gian giữa các thành phần sản xuất dữ liệu và các thành phần xử lý dữ liệu.

Thay vì kết nối trực tiếp từng Producer với từng Consumer, Kafka cung cấp một hệ thống trung gian giúp:

- Tách biệt quá trình thu thập và xử lý dữ liệu.
- Tiếp nhận dữ liệu từ nhiều Producer.
- Phân phối dữ liệu đến nhiều Consumer.
- Lưu giữ dữ liệu theo chính sách Retention.
- Hỗ trợ đọc lại dữ liệu.
- Phân phối tải thông qua Partition.

### **2.4.2. Kiến trúc tổng quan của Kafka**

![All things Kafka - DEV Community](https://images.openai.com/static-rsc-4/DqEEx-xDjrg5xHA14DxSX52W9GJHkrUypD-yPUoFpY9KkD5eA8pCHjWW8I54BlPfiagvxaX8lEElYTxs50EEeem53qqfevYzhlpkp6boL7E9CPD5rkGHcNHDkgfd-AKMLzUnihPTo3CSJ-X1XPWUaQAlBORYa1hIhbB9zzW5SZY?purpose=inline)


Kiến trúc Kafka gồm các thành phần chính:
**a. Producer**

Producer là thành phần tạo và gửi sự kiện đến Kafka Broker. Một Producer có thể gửi dữ liệu đến một hoặc nhiều Topic. Khi gửi sự kiện, Producer có thể chỉ định Key để xác định Partition nhận dữ liệu hoặc sử dụng cơ chế phân phối mặc định. Trong đề tài, các chương trình Python trong thư mục `producers/src/` đảm nhiệm vai trò thu thập dữ liệu từ các nhà cung cấp tài chính và gửi sự kiện đến Kafka.

**b. Broker**

Broker là một máy chủ Kafka có nhiệm vụ tiếp nhận, lưu trữ và phân phối các sự kiện. Một Kafka Cluster có thể bao gồm nhiều Broker. Dữ liệu của một Topic có thể được phân chia thành nhiều Partition và phân phối trên các Broker khác nhau. Việc sử dụng nhiều Broker giúp tăng khả năng phân phối tải và hỗ trợ cơ chế sao chép dữ liệu.

**c. Topic**

Topic là đơn vị logic dùng để phân loại sự kiện. Ví dụ:

- `equities.prices`: dữ liệu giá cổ phiếu.
- `crypto.trades`: dữ liệu giao dịch tiền mã hóa.
- `forex.rates`: dữ liệu tỷ giá ngoại hối.
- `macro.indicators`: dữ liệu chỉ số kinh tế.
    

Một Topic có thể nhận dữ liệu từ nhiều Producer và được tiêu thụ bởi nhiều Consumer.

**d. Consumer**

Consumer là thành phần đọc và xử lý dữ liệu từ Kafka. Consumer có thể đăng ký một hoặc nhiều Topic để nhận các sự kiện được gửi đến.

**e. Consumer Group**

Consumer Group là nhóm các Consumer cùng phối hợp đọc dữ liệu từ một hoặc nhiều Topic. Kafka phân phối các Partition cho những Consumer thuộc cùng một Group. Thông thường, trong một Consumer Group, một Partition chỉ được gán cho tối đa một Consumer tại một thời điểm. Cơ chế này cho phép xử lý song song dữ liệu và phân phối tải giữa các Consumer.

### **2.4.3. Topic và Partition**

Topic là đơn vị phân loại dữ liệu, trong khi Partition là đơn vị phân chia vật lý và logic của luồng dữ liệu trong Topic. Mỗi Partition là một log có thứ tự, trong đó các sự kiện được ghi nối tiếp.

![Medium](https://images.openai.com/static-rsc-4/R6Qo9qKXEYSPJdatwNne2eGeedwyD9RiAwSSoNVK2JAETTAs-wkdKaUoojWDm0qjDnDW_sJv7smcW54wasYMxCk9McNbZ8280I8CohRRTMNU9YeBkywGFNfTuusAwCCD3_dsZCAMUGMKAY8hWr61bF-XVnQHpWRy-OTp5W8DHVk?purpose=inline)



Mỗi sự kiện trong Partition được gán một giá trị Offset. Offset là vị trí của sự kiện trong Partition và được sử dụng để xác định vị trí đọc dữ liệu. Ví dụ:

| Partition   | Các Offset    |
| ----------- | ------------- |
| Partition 0 | 0, 1, 2, 3, 4 |
| Partition 1 | 0, 1, 2, 3, 4 |
| Partition 2 | 0, 1, 2, 3, 4 |

Offset chỉ có ý nghĩa trong phạm vi một Partition, không phải số thứ tự duy nhất trên toàn bộ Topic.

**Vai trò của Partition:**

- Cho phép phân phối dữ liệu trên nhiều Broker.
- Hỗ trợ nhiều Consumer xử lý song song.
- Tăng khả năng mở rộng thông lượng.
- Giữ thứ tự sự kiện trong phạm vi từng Partition.
- 
Một điểm quan trọng là Kafka chỉ đảm bảo thứ tự sự kiện trong một Partition, không đảm bảo thứ tự toàn cục giữa các Partition khác nhau.

### **2.4.4. Replication và khả năng chịu lỗi**

Replication là cơ chế tạo bản sao của Partition trên nhiều Broker nhằm tăng khả năng chịu lỗi.

Một Partition có thể có:

- Leader Replica: bản sao đảm nhiệm việc tiếp nhận thao tác đọc và ghi theo cơ chế của Kafka.
- Follower Replica: các bản sao đồng bộ dữ liệu từ Leader.

Replication Factor là số lượng bản sao của một Partition.

Ví dụ, khi Replication Factor bằng 3, mỗi Partition được duy trì trên ba Broker.

![Kafka Replication: Concept & Best Practices · AutoMQ/automq Wiki · GitHub](https://images.openai.com/static-rsc-4/7EdBnMGU5ufmpDmZlRzq_lKtd4V14u3iXCVVcMgg5gmZcpgtcVn43AHPQCvPkCeAPHwwQKshI3gqVDKo3NwVrp0QNgiBb63dCMqIm1zyVXdCPrkg4RBC2kBDdxOrKHBGICBycVvNKeBUTcU_EA-qxX10ebL5kBZq9QS5FMZjLEU?purpose=inline)



Một số khái niệm quan trọng:

- **Replication Factor:** tổng số bản sao của Partition.
- **ISR (In-Sync Replicas):** tập hợp các bản sao đang đồng bộ với Leader theo điều kiện của Kafka.
- **min.insync.replicas:** số lượng bản sao đồng bộ tối thiểu cần đáp ứng trong một số cấu hình ghi dữ liệu.

Replication giúp hạn chế nguy cơ mất dữ liệu khi một Broker gặp sự cố. Tuy nhiên, khả năng chịu lỗi thực tế phụ thuộc vào cấu hình, trạng thái đồng bộ và cơ chế xác nhận ghi. 

đề tài triển khai ba Kafka Broker, cấu hình Replication Factor bằng 3 và `min.insync.replicas` bằng 2. Cụm sử dụng ZooKeeper để quản lý metadata theo cấu hình hiện tại.



### **2.4.5. Message Retention**

Kafka không xóa sự kiện ngay sau khi Consumer đọc thành công. Thay vào đó, dữ liệu được giữ lại theo chính sách Retention.

Retention cho phép:

- Consumer đọc lại dữ liệu.
- Nhiều Consumer độc lập khai thác cùng một luồng sự kiện.
- Khôi phục quá trình xử lý sau sự cố.
- Tái xử lý dữ liệu trong khoảng thời gian còn lưu giữ.

Hai phương pháp quản lý dữ liệu phổ biến là:

**a. Time-based Retention**

Dữ liệu được giữ lại trong một khoảng thời gian xác định.

**b. Size-based Retention**

Dữ liệu được giữ lại theo giới hạn dung lượng được cấu hình.

Ngoài ra, Kafka hỗ trợ Log Compaction, cho phép duy trì trạng thái mới nhất theo Key thay vì chỉ xóa dữ liệu dựa trên thời gian. Trong dự án:

- Các Topic dữ liệu tick được giữ trong Kafka 7 ngày.
- Các Topic dữ liệu fundamentals được giữ 30 ngày.
- Topic `fundamentals.filings` sử dụng cơ chế Compaction.

### **2.4.6. Delivery Semantics – Cơ chế đảm bảo phân phối thông điệp**

Trong hệ thống phân tán, việc đảm bảo dữ liệu không bị mất hoặc xử lý lặp là một vấn đề quan trọng. Ba cơ chế phân phối phổ biến:

**a. At-most-once**

Mỗi sự kiện được xử lý tối đa một lần. Ưu điểm là hạn chế xử lý trùng lặp, nhưng có thể mất dữ liệu nếu sự cố xảy ra trước khi xử lý hoàn tất.

**b. At-least-once**

Mỗi sự kiện được xử lý ít nhất một lần. Nếu hệ thống gặp lỗi trước khi xác nhận hoàn thành, sự kiện có thể được đọc và xử lý lại. Vì vậy, dữ liệu đầu ra có thể bị trùng lặp.

**c. Exactly-once**

Mục tiêu là đảm bảo mỗi sự kiện chỉ tạo ra một hiệu ứng kết quả logic duy nhất trong phạm vi đảm bảo được thiết kế. Để đạt được điều này, hệ thống phải phối hợp cơ chế lưu trạng thái, checkpoint, transaction hoặc khả năng ghi idempotent của hệ thống đích.

| Cơ chế        | Nguy cơ mất dữ liệu                  | Nguy cơ trùng lặp                    |
| ------------- | ------------------------------------ | ------------------------------------ |
| At-most-once  | Có thể                               | Thấp                                 |
| At-least-once | Được hạn chế nếu cấu hình đúng       | Có thể                               |
| Exactly-once  | Được kiểm soát trong phạm vi bảo đảm | Được kiểm soát trong phạm vi bảo đảm |

dự án sử dụng cơ chế At-least-once. Flink ghi dữ liệu vào ClickHouse trước khi tiếp tục tiến trình; Offset Kafka được xác nhận theo Checkpoint. Khi thao tác ghi thất bại, Task bị lỗi để dữ liệu có thể được đọc lại. Để hạn chế bản ghi trùng lặp khi Replay, ClickHouse sử dụng `ReplacingMergeTree` với các khóa tự nhiên như `trade_id` hoặc tổ hợp `symbol + ts`. Tuy nhiên, Deduplication của `ReplacingMergeTree` diễn ra thông qua quá trình Merge. Vì vậy, việc đọc dữ liệu cần sử dụng những cách truy vấn phù hợp như `argMax(...)` hoặc `FINAL` khi cần kết quả đã khử trùng lặp.

## **2.5. Công nghệ xử lý dữ liệu luồng – Apache Flink**

### **2.5.1. Tổng quan về Apache Flink**

Apache Flink là một nền tảng xử lý dữ liệu phân tán mã nguồn mở, được thiết kế để xử lý dữ liệu luồng (Stream Processing) và dữ liệu theo lô (Batch Processing). Flink sử dụng mô hình thực thi dựa trên luồng dữ liệu (Dataflow), trong đó các phép xử lý được tổ chức thành một đồ thị có hướng. Dữ liệu đi qua các thành phần xử lý theo một quy trình được xác định trước. Theo nghiên cứu _Apache Flink: Stream and Batch Processing in a Single Engine_ của Carbone và cộng sự (2015), Flink cung cấp một mô hình thực thi thống nhất cho nhiều loại bài toán, bao gồm xử lý luồng liên tục, phân tích dữ liệu thời gian thực và xử lý dữ liệu lịch sử.

Trong hệ thống Big Data, Apache Flink đảm nhiệm vai trò xử lý dữ liệu sau khi được tiếp nhận từ các hệ thống truyền tải như Kafka. Các chức năng chính:

- Tiếp nhận dữ liệu từ nhiều nguồn.
- Phân tích và chuyển đổi cấu trúc dữ liệu.
- Lọc và chuẩn hóa dữ liệu.
- Thực hiện các phép tính trên luồng.
- Quản lý trạng thái xử lý.
- Xử lý dữ liệu theo cửa sổ thời gian.
- Hỗ trợ phục hồi sau sự cố.

### **2.5.2. Kiến trúc tổng quan của Apache Flink**

![Insights from Paper: Apache Flink: Stream and Batch Processing in a Single Engine](https://images.openai.com/static-rsc-4/Kv5FRN2VW7CrydFYRgLSr5vRHyV2mx0KJSv1-xaWXB-2vjr7lGbnmVv-aVzftWwlQpsn7KDKdAdKH6SXYZJC0hTlcjC0f-AJnbEVzx-WqQLwPc1MJeNWROt_r8eCVjj8t04Bjw3OiZJeP086jZRZr_rKaf4W183vxejYCAqrkzQ?purpose=inline)

Kiến trúc Flink bao gồm các thành phần chính sau:

**a. Client**

Client chịu trách nhiệm xây dựng và gửi chương trình xử lý đến Flink Cluster. Chương trình được biểu diễn dưới dạng một Job, bao gồm các phép xử lý và quan hệ phụ thuộc giữa chúng.

**b. JobManager**

JobManager là thành phần điều phối hoạt động của Job.

Các nhiệm vụ chính:
- Tiếp nhận Job.
- Lập lịch thực thi.
- Phân phối Task đến TaskManager.
- Điều phối Checkpoint.
- Quản lý trạng thái thực thi của Job.
- Phối hợp quá trình phục hồi khi có lỗi.
    

**c. TaskManager**

TaskManager là thành phần thực hiện các công việc xử lý dữ liệu. Một Flink Cluster có thể có nhiều TaskManager. Mỗi TaskManager cung cấp các Task Slot để chạy các tác vụ xử lý song song.

**d. Task Slot**

Task Slot là đơn vị tài nguyên logic được sử dụng để phân bổ khả năng thực thi các Task trên TaskManager. Việc phân chia Task Slot giúp Flink quản lý tài nguyên và phân phối công việc trong Cluster.

### **2.5.3. Mô hình xử lý Dataflow**

Flink biểu diễn chương trình xử lý dưới dạng một đồ thị luồng dữ liệu (Dataflow Graph).

Một Dataflow Graph bao gồm:

- Source: thành phần tiếp nhận dữ liệu.
- Transformation: thành phần thực hiện các phép biến đổi.
- Sink: thành phần ghi kết quả ra hệ thống đích.

Ví dụ:

```
Kafka Source
     |
     v
Deserialize
     |
     v
Validate
     |
     v
Transform
     |
     v
Batch / Sink
     |
     v
ClickHouse
```

Trong đó:

| Thành phần  | Chức năng                  |
| ----------- | -------------------------- |
| Source      | Đọc sự kiện từ Kafka       |
| Deserialize | Giải mã dữ liệu            |
| Validate    | Kiểm tra tính hợp lệ       |
| Transform   | Chuẩn hóa và chuyển đổi    |
| Sink        | Ghi dữ liệu vào ClickHouse |

Dataflow Graph có thể được thực thi song song bằng cách tạo nhiều Subtask. Mỗi Subtask đảm nhiệm một phần công việc trong quá trình xử lý.

### **2.5.4. DataStream API**

DataStream API là API của Flink được sử dụng để xây dựng các ứng dụng xử lý dữ liệu luồng.

Một số phép biến đổi cơ bản:

| Phép biến đổi | Chức năng                                              |
| ------------- | ------------------------------------------------------ |
| map()         | Biến đổi từng phần tử                                  |
| filter()      | Lọc phần tử theo điều kiện                             |
| flatMap()     | Một phần tử đầu vào có thể tạo ra nhiều phần tử đầu ra |
| keyBy()       | Phân nhóm dữ liệu theo khóa                            |
| reduce()      | Kết hợp dữ liệu theo phép rút gọn                      |
| process()     | Thực hiện logic xử lý tùy chỉnh                        |
| window()      | Phân chia dữ liệu theo cửa sổ                          |

Ví dụ minh họa bằng PyFlink:

```python
stream = (
    source_stream
    .filter(lambda event: event["price"] > 0)
    .map(lambda event: {
        "symbol": event["symbol"],
        "price": event["price"]
    })
)
```

Trong ví dụ trên:

1. `source_stream` là luồng dữ liệu đầu vào.
2. `filter()` loại bỏ những sự kiện có giá trị giá không hợp lệ.
3. `map()` chuyển đổi sự kiện sang cấu trúc dữ liệu mới.

### **2.5.5. Event Time và Processing Time**

Trong hệ thống xử lý dữ liệu luồng, thời gian là một yếu tố quan trọng vì các phép tính thường được thực hiện dựa trên thời điểm sự kiện xảy ra. Flink phân biệt các khái niệm thời gian sau:

**a. Event Time**

Event Time là thời điểm sự kiện thực sự xảy ra tại nguồn dữ liệu. Ví dụ: một giao dịch được tạo vào lúc 10:00:05.

**b. Processing Time**

Processing Time là thời điểm hệ thống xử lý sự kiện. Ví dụ: giao dịch xảy ra lúc 10:00:05 nhưng đến Flink lúc 10:00:08, do đó Processing Time là 10:00:08.

**c. Ingestion Time**

Ingestion Time là thời điểm sự kiện được tiếp nhận vào hệ thống xử lý. Ba khái niệm này có thể được phân biệt như sau:

| Loại thời gian  | Ý nghĩa                      | Ví dụ    |
| --------------- | ---------------------------- | -------- |
| Event Time      | Thời điểm sự kiện xảy ra     | 10:00:05 |
| Ingestion Time  | Thời điểm hệ thống tiếp nhận | 10:00:07 |
| Processing Time | Thời điểm sự kiện được xử lý | 10:00:08 |

Sự khác biệt giữa Event Time và Processing Time đặc biệt quan trọng trong các hệ thống có độ trễ mạng hoặc dữ liệu đến không đúng thứ tự. Ví dụ, một giao dịch xảy ra lúc 10:00:05 có thể đến hệ thống sau một giao dịch xảy ra lúc 10:00:06. Nếu chỉ dựa vào Processing Time, thứ tự xử lý sẽ khác với thứ tự sự kiện thực tế. Vì vậy, Event Time thường được sử dụng trong các bài toán cần phân tích chính xác theo thời điểm phát sinh sự kiện.

### **2.5.6. Watermark và xử lý dữ liệu đến muộn**

Watermark là cơ chế giúp Flink theo dõi mức độ tiến triển của Event Time trong một luồng dữ liệu. Trong môi trường phân tán, các sự kiện không nhất thiết được tiếp nhận theo đúng thứ tự thời gian. Vì vậy, hệ thống cần một cơ chế ước lượng thời điểm mà các sự kiện cũ hơn đã được tiếp nhận tương đối đầy đủ. Giả sử hệ thống tạo ra:

| Sự kiện | Event Time | Processing Time |
| ------- | ---------- | --------------- |
| A       | 10:00:01   | 10:00:02        |
| B       | 10:00:03   | 10:00:04        |
| C       | 10:00:02   | 10:00:05        |
| D       | 10:00:04   | 10:00:06        |

Sự kiện C đến sau B mặc dù có Event Time nhỏ hơn.

Nếu hệ thống sử dụng Processing Time để phân nhóm thì sự kiện C sẽ được xử lý theo thời điểm đến. Nếu sử dụng Event Time, sự kiện C cần được đặt vào khoảng thời gian tương ứng với 10:00:02. Watermark hỗ trợ việc xác định tiến độ Event Time để hệ thống quyết định khi nào một cửa sổ có thể được kích hoạt hoặc hoàn tất. Một Watermark có giá trị \(t\) biểu thị rằng hệ thống xem Event Time đã tiến triển đến \(t\), theo giả định không còn sự kiện mới có timestamp nhỏ hơn hoặc bằng \(t\) sẽ đến. Đây là một giả định vận hành, không phải sự đảm bảo tuyệt đối rằng không còn sự kiện đến muộn.

### **2.5.7. Window Processing**

Window Processing là kỹ thuật chia một luồng dữ liệu liên tục thành các nhóm sự kiện theo những điều kiện xác định, thường dựa trên thời gian hoặc số lượng phần tử. Ví dụ, hệ thống có thể tính giá trung bình của một tài sản trong từng khoảng thời gian một phút. Các loại Window phổ biến:

**a. Tumbling Window**

Tumbling Window chia dữ liệu thành các cửa sổ có kích thước cố định và không chồng lấn. Ví dụ: các cửa sổ một phút:

```
|---- 1 phút ----|---- 1 phút ----|---- 1 phút ----|
      Window 1         Window 2         Window 3
```

**b. Sliding Window**

Sliding Window có kích thước cố định nhưng được dịch chuyển theo một khoảng thời gian xác định. Vì vậy, các cửa sổ có thể chồng lấn. Ví dụ: cửa sổ 5 phút, cập nhật mỗi phút.

```
|-------- 5 phút --------|
     |-------- 5 phút --------|
          |-------- 5 phút --------|
```

**c. Session Window**

Session Window nhóm các sự kiện dựa trên khoảng thời gian không hoạt động giữa các sự kiện. Ví dụ: các hoạt động giao dịch của một người dùng được xem là thuộc cùng một phiên nếu khoảng cách giữa hai sự kiện liên tiếp không vượt quá một khoảng thời gian xác định.

### **2.5.8. Stateful và Stateless Processing**

Trong Flink, phép xử lý có thể được chia thành hai nhóm.

**a. Stateless Processing**

Mỗi sự kiện được xử lý độc lập mà không cần duy trì trạng thái từ các sự kiện trước. Ví dụ:

- Kiểm tra giá trị giá.
- Chuyển đổi định dạng timestamp.
- Chuẩn hóa tên trường.
- Lọc dữ liệu không hợp lệ.
    

**b. Stateful Processing**

Hệ thống duy trì trạng thái giữa các lần xử lý để phục vụ các phép tính cần thông tin lịch sử. Ví dụ:

- Tính tổng giao dịch.
- Đếm số lượng sự kiện.
- Tính trung bình theo cửa sổ.
- Theo dõi trạng thái của một tài sản.
So sánh:

| Tiêu chí                   | Stateless                                | Stateful            |
| -------------------------- | ---------------------------------------- | ------------------- |
| Duy trì trạng thái         | Không                                    | Có                  |
| Phụ thuộc dữ liệu trước đó | Không                                    | Có                  |
| Quản lý bộ nhớ             | Thường đơn giản hơn                      | Phức tạp hơn        |
| Khôi phục trạng thái       | Không cần khôi phục trạng thái nghiệp vụ | Cần cơ chế phục hồi |
| Ví dụ                      | Filter, Map                              | Aggregation, Window |

### **2.5.9. Checkpointing và Fault Tolerance**

Checkpointing là cơ chế lưu lại trạng thái của ứng dụng xử lý dữ liệu tại những thời điểm xác định. Khi một tác vụ gặp sự cố, hệ thống có thể sử dụng trạng thái đã lưu để khôi phục quá trình xử lý thay vì bắt đầu lại hoàn toàn.

![Flink State Management and Checkpointing | Conduktor](https://images.openai.com/static-rsc-4/QV_Kug1IeouMHGJ69vcS6AePjR65IzLnkGoBs-99v0N5cJ3hR3aO1jsL08-kILdaBKGoHmAtDasqf7_OJo5gBvMmqAiw7WZ_ArFWNCMCEiD_NTFwZD6u9xhW8KerVO7rxRoUVZiDfhNzLYwEvYLEAWbVUiyAqDl1FjvhboYWS30?purpose=inline)


Checkpoint trong Flink có thể bao gồm:

- Trạng thái của các Stateful Operator.
- Vị trí đọc dữ liệu từ Source.
- Metadata cần thiết để phục hồi Job.

Quy trình tổng quát:

1. JobManager khởi tạo Checkpoint.
2. Các Barrier được phát ra trong luồng dữ liệu.
3. Các Operator lưu trạng thái tại thời điểm tương ứng.
4. Metadata của Checkpoint được hoàn tất.
5. Khi xảy ra lỗi, Flink phục hồi từ Checkpoint phù hợp.

Checkpointing có vai trò quan trọng trong việc xây dựng các hệ thống xử lý dữ liệu có trạng thái và khả năng chịu lỗi.

Tuy nhiên, cần phân biệt hai khái niệm:
- **Checkpointing:** cơ chế lưu trạng thái và hỗ trợ phục hồi.
- **Exactly-once:** mức đảm bảo kết quả xử lý logic, cần sự phối hợp giữa checkpoint và nguồn/đích dữ liệu.

Chỉ bật Checkpoint không đồng nghĩa với việc toàn bộ hệ thống tự động đạt Exactly-once.

### **2.5.10. Vai trò của Apache Flink trong dự án**

Trong dự án, Flink được triển khai bằng PyFlink và đảm nhiệm việc xử lý dữ liệu sau khi được tiếp nhận từ Kafka.



| Chức năng       | Vai trò trong hệ thống              |
| --------------- | ----------------------------------- |
| Kafka Source    | Tiếp nhận dữ liệu từ Kafka          |
| Parsing         | Phân tích dữ liệu đầu vào           |
| Transformation  | Chuyển đổi dữ liệu                  |
| Batching        | Tổ chức thao tác ghi dữ liệu        |
| ClickHouse Sink | Ghi dữ liệu vào ClickHouse          |
| Error Handling  | Xử lý bản ghi lỗi                   |
| Dead Letter     | Ghi lại dữ liệu không thể phân tích |

Một đặc điểm quan trọng của bản triển khai hiện tại là cơ chế xử lý lỗi không loại bỏ âm thầm các bản ghi không hợp lệ. Thay vào đó, các bản ghi lỗi được ghi vào bảng `analytics.pipeline_errors`, bao gồm thông tin Topic, lỗi và một phần nội dung dữ liệu gốc.


## **2.6. Hệ quản trị cơ sở dữ liệu phục vụ phân tích – ClickHouse**

### **2.6.1. Tổng quan về ClickHouse**

ClickHouse là hệ quản trị cơ sở dữ liệu dạng cột (Column-oriented Database Management System), được thiết kế để thực hiện các truy vấn phân tích trên tập dữ liệu lớn. Khác với những hệ quản trị cơ sở dữ liệu quan hệ truyền thống thường tổ chức lưu trữ theo hàng, ClickHouse sử dụng phương pháp lưu trữ theo cột. Cách tổ chức này đặc biệt hữu ích khi truy vấn chỉ cần đọc một số cột trong bảng có rất nhiều bản ghi. Ví dụ, một bảng giao dịch có 10 triệu bản ghi và 20 cột. Nếu truy vấn chỉ cần tính giá trung bình, hệ thống chỉ cần đọc các cột liên quan đến giá thay vì toàn bộ dữ liệu của từng hàng.

ClickHouse được sử dụng trong đề tài để:

- Lưu trữ dữ liệu tài chính đã xử lý.
- Tổ chức dữ liệu theo từng nhóm nghiệp vụ.
- Thực hiện các truy vấn tổng hợp.
- Xây dựng View phục vụ phân tích.
- Cung cấp dữ liệu cho Grafana.

### **2.6.2. OLTP và OLAP**

Để hiểu lý do lựa chọn ClickHouse, cần phân biệt hai nhóm hệ thống cơ sở dữ liệu phổ biến: OLTP và OLAP.

**a. OLTP – Online Transaction Processing**

OLTP là hệ thống xử lý giao dịch trực tuyến, tập trung vào việc thực hiện các thao tác giao dịch thường xuyên như:
- Thêm dữ liệu.
- Cập nhật dữ liệu.
- Xóa dữ liệu.
- Truy vấn một hoặc một số bản ghi cụ thể.

Ví dụ: hệ thống quản lý đơn hàng, ngân hàng và giao dịch trực tuyến.

**b. OLAP – Online Analytical Processing**

OLAP là hệ thống xử lý phân tích trực tuyến, tập trung vào việc truy vấn và tổng hợp dữ liệu với quy mô lớn. Ví dụ:

- Tính giá trung bình của một cổ phiếu trong một tháng.
- Tổng hợp khối lượng giao dịch theo ngày.
- So sánh mức độ biến động của nhiều tài sản.
- Phân tích dữ liệu lịch sử theo nhiều chiều.

### **2.6.3. So sánh OLTP và OLAP**

| Tiêu chí                    | OLTP                       | OLAP                                   |
| --------------------------- | -------------------------- | -------------------------------------- |
| Mục tiêu                    | Xử lý giao dịch            | Phân tích dữ liệu                      |
| Dữ liệu                     | Thường là dữ liệu hiện tại | Thường gồm dữ liệu lịch sử và hiện tại |
| Truy vấn                    | Ngắn, có tính giao dịch    | Phức tạp, tổng hợp                     |
| Thao tác chính              | Insert, Update, Delete     | Scan, Aggregate, Group By              |
| Thiết kế lưu trữ            | Thường theo hàng           | Thường theo cột                        |
| Khối lượng dữ liệu truy vấn | Nhỏ đến vừa                | Có thể rất lớn                         |
| Ứng dụng                    | Hệ thống giao dịch         | Báo cáo, phân tích                     |

ClickHouse thuộc nhóm hệ thống được tối ưu cho OLAP.

### **2.6.4. Column-oriented Storage**

Trong Row-oriented Storage, dữ liệu của một bản ghi được lưu trữ cùng nhau. Ví dụ:

```
Row 1: BTC, 95000, 100, 2026-01-01
Row 2: ETH,  3200, 200, 2026-01-01
Row 3: BTC, 96000, 150, 2026-01-02
```

Trong Column-oriented Storage, dữ liệu được tổ chức theo từng cột:

```
Symbol:  BTC, ETH, BTC
Price:   95000, 3200, 96000
Volume:  100, 200, 150
Date:    2026-01-01, 2026-01-01, 2026-01-02
```

![What Is a Columnar Database? | QuestDB](https://images.openai.com/static-rsc-4/-2AAt5pBcDvaHmr2ySpQdU19CiL4puP2fNvuwjztns6c14gTYYZQ7gVMb4TiNYg04_ST1xN9f8L3q4e0WEqrpr-WIVRXO6zvc6SZqdM6Z_5J_IW-V-07x1-wHdV2Ph2ATDmByXUCzOp_J8Gctu0Qd-CrmwXt5bSzqbOCIbAcSdo?purpose=inline)


Ưu điểm của Column-oriented Storage:

**Thứ nhất, giảm lượng dữ liệu cần đọc**: Nếu truy vấn chỉ sử dụng một số cột, hệ thống không cần đọc toàn bộ dữ liệu của các cột còn lại.
**Thứ hai, cải thiện khả năng nén dữ liệu** :Các giá trị trong cùng một cột thường có kiểu dữ liệu và đặc điểm tương đồng, giúp áp dụng những thuật toán nén hiệu quả.

**Thứ ba, phù hợp với phép tổng hợp**: Các phép toán như `SUM()`, `AVG()`, `MIN()`, `MAX()` và `GROUP BY` thường được sử dụng nhiều trong hệ thống OLAP.

Ví dụ:

```sql
SELECT
    symbol,
    AVG(price) AS average_price
FROM analytics.equities_prices
GROUP BY symbol;
```

Truy vấn này chỉ cần dữ liệu của hai cột `symbol` và `price` để thực hiện phép tổng hợp.

### **2.6.5. Kiến trúc MergeTree**

MergeTree là một trong những nhóm Storage Engine quan trọng nhất của ClickHouse. MergeTree được thiết kế để xử lý lượng lớn dữ liệu, đặc biệt là dữ liệu được chèn liên tục. Thay vì ghi từng hàng và liên tục cập nhật toàn bộ cấu trúc lưu trữ, ClickHouse tổ chức dữ liệu thành các Data Part.

Khi dữ liệu được Insert:

1. ClickHouse tiếp nhận dữ liệu.
2. Dữ liệu được ghi thành một Data Part.
3. Các Data Part được sắp xếp theo khóa `ORDER BY`.
4. Các Data Part nhỏ được hợp nhất trong nền.
5. Hệ thống duy trì cấu trúc lưu trữ phục vụ truy vấn.
    

![Table parts | ClickHouse Docs](https://images.openai.com/static-rsc-4/2ARz4VDD4LVrVNhQO61vYJcWZ1z3GTcEXKhH8oIZebJmtwKlmUKX1uNFfsU7aVyJskNV-8wdtn2lsbycYniJDHlU8AVyrBA2H2H9oEIHheZvuH1kVHQJYZMgUevhiv9NyGcTrTe8Yr-7UMR7yaMoNWJ4s7R3j--q0deoJPfFhnM?purpose=inline)


Các thành phần cấu hình quan trọng:

**a. ORDER BY**

Xác định thứ tự sắp xếp vật lý của dữ liệu trong mỗi Data Part. Đây cũng là cơ sở để xây dựng Sparse Primary Index. Việc lựa chọn cột `ORDER BY` ảnh hưởng đến hiệu quả truy vấn và khả năng loại bỏ những vùng dữ liệu không cần thiết.

**b. PARTITION BY**

Cho phép chia dữ liệu thành các Partition dựa trên một biểu thức. Ví dụ, dữ liệu có thể được phân vùng theo tháng:

```sql
PARTITION BY toYYYYMM(ts)
```

Điều này giúp tổ chức dữ liệu theo thời gian và hỗ trợ loại bỏ Partition không liên quan trong một số truy vấn.

**c. PRIMARY KEY**

Trong MergeTree, Primary Key là chỉ mục thưa (Sparse Index), không có ý nghĩa hoàn toàn giống Primary Key trong các hệ quản trị quan hệ truyền thống. Nếu không khai báo riêng, Primary Key mặc định được lấy từ biểu thức `ORDER BY`.

**d. Data Parts**

Data Part là đơn vị lưu trữ dữ liệu vật lý của MergeTree. Các Part được tạo ra trong quá trình Insert và có thể được hợp nhất trong nền. ClickHouse sử dụng cơ chế Merge để quản lý số lượng Part và tối ưu việc lưu trữ.

### **2.6.6. ReplacingMergeTree và Deduplication**

ReplacingMergeTree là một biến thể của MergeTree, hỗ trợ loại bỏ các bản ghi có cùng khóa sắp xếp trong quá trình hợp nhất dữ liệu. Cơ chế này đặc biệt hữu ích khi dữ liệu được ghi lại do quá trình Replay hoặc Retry.

Ví dụ:

| Symbol | Timestamp | Price |
| ------ | --------- | ----- |
| BTC    | 10:00:00  | 95000 |
| BTC    | 10:00:00  | 95000 |
| BTC    | 10:00:01  | 95100 |

Hai bản ghi đầu tiên có cùng khóa tự nhiên. ReplacingMergeTree có thể giữ lại một bản ghi tương ứng khi các Part được hợp nhất.

Tuy nhiên, cần lưu ý:

- Deduplication không nhất thiết diễn ra ngay sau khi Insert.
- Các bản ghi trùng có thể cùng tồn tại trước khi Merge hoàn tất.
- Kết quả truy vấn trực tiếp có thể vẫn chứa dữ liệu trùng.
- `FINAL` có thể được sử dụng để áp dụng logic loại trùng khi đọc, nhưng có chi phí hiệu năng.
- `argMax()` có thể được sử dụng để lựa chọn giá trị tương ứng với phiên bản hoặc timestamp lớn nhất trong một nhóm.

Dự án sử dụng ReplacingMergeTree để hỗ trợ khử trùng lặp khi Kafka và Flink Replay dữ liệu. Đây là một thiết kế quan trọng vì hệ thống lựa chọn cơ chế At-least-once thay vì khẳng định Exactly-once trên toàn bộ pipeline.
### **2.6.7. Asynchronous Insert**

Asynchronous Insert là cơ chế cho phép ClickHouse tiếp nhận các thao tác Insert nhỏ và gom chúng lại trước khi tạo Data Part. Nếu hệ thống liên tục Insert từng bản ghi nhỏ, số lượng Data Part có thể tăng nhanh, gây ra chi phí quản lý và hợp nhất dữ liệu. Asynchronous Insert giúp:

- Gom nhiều thao tác Insert.
- Giảm số lượng Part được tạo ra.
- Hạn chế chi phí ghi dữ liệu nhỏ lẻ.
- Cải thiện hiệu quả ghi dữ liệu trong một số trường hợp.

Dự án sử dụng `async_insert` phía máy chủ để gom các thao tác ghi nhỏ thành các Part lớn hơn.

### **2.6.8. View trong ClickHouse**

View là một đối tượng cơ sở dữ liệu lưu trữ định nghĩa truy vấn SQL, cho phép người dùng truy vấn dữ liệu thông qua một cấu trúc logic. Trong hệ thống, View được sử dụng để tổ chức các phép biến đổi và tính toán phục vụ phân tích.

Ví dụ:
```sql
CREATE VIEW analytics.equities_prices_clean AS
SELECT
    symbol,
    ts,
    price,
    volume
FROM analytics.equities_prices
WHERE price > 0;
```

Một số lợi ích:

- Tái sử dụng logic truy vấn.
- Giảm sự lặp lại của SQL.
- Tách biệt dữ liệu lưu trữ và dữ liệu trình bày.
- Tạo lớp dữ liệu phục vụ Dashboard.
    

Trong dự án, hai View quan trọng là:

- `analytics.equities_prices_clean`: xử lý dữ liệu giá, khử trùng lặp và loại bỏ các thanh giá không hợp lệ.
- `analytics.equities_indicators`: tính toán các chỉ báo kỹ thuật từ dữ liệu đã lưu trữ.

Các chỉ báo được đề cập gồm SMA(20/50/200), Bollinger Bands, RSI(14), ATR(14), Returns, Volatility và trung bình khối lượng giao dịch. Các phép tính được thực hiện thông qua View thay vì một Job ghi dữ liệu chỉ báo riêng.

## **2.7. Công nghệ trực quan hóa và giám sát dữ liệu – Grafana**

### **2.7.1. Tổng quan về Grafana**

Grafana là nền tảng mã nguồn mở phục vụ trực quan hóa, phân tích và giám sát dữ liệu. Grafana có khả năng kết nối với nhiều nguồn dữ liệu khác nhau thông qua Data Source. Sau khi kết nối, người dùng có thể xây dựng Dashboard để biểu diễn dữ liệu dưới dạng biểu đồ, bảng và các chỉ số tổng hợp. Trong kiến trúc Big Data, Grafana thường được sử dụng ở tầng trình bày (Visualization Layer), giúp người dùng theo dõi kết quả xử lý mà không cần truy vấn trực tiếp cơ sở dữ liệu bằng những câu lệnh SQL phức tạp.

### **2.7.2. Các thành phần chính của Grafana**

**a. Data Source**

Data Source là nguồn dữ liệu mà Grafana sử dụng để thực hiện truy vấn. Một số nguồn dữ liệu phổ biến:

- Prometheus.
- InfluxDB.
- PostgreSQL.
- MySQL.
- Elasticsearch.
- ClickHouse thông qua Data Source Plugin.

Trong dự án, Grafana được cấu hình kết nối với ClickHouse thông qua plugin `grafana-clickhouse-datasource`.

**b. Dashboard**

Dashboard là giao diện tập hợp nhiều thành phần trực quan hóa dữ liệu.

Một Dashboard có thể bao gồm:

- Biểu đồ đường.
- Biểu đồ cột.
- Bảng dữ liệu.
- Chỉ số tổng hợp.
- Biểu đồ phân bố.
- Bộ lọc thời gian.
    

**c. Panel**

Panel là một thành phần trực quan hóa riêng lẻ bên trong Dashboard. Mỗi Panel có thể sử dụng một truy vấn dữ liệu độc lập.

**d. Query**

Query là câu lệnh hoặc yêu cầu được gửi đến Data Source nhằm lấy dữ liệu phục vụ trực quan hóa. Với ClickHouse, truy vấn có thể sử dụng SQL để tổng hợp dữ liệu theo thời gian, nhóm dữ liệu theo tài sản hoặc tính toán các chỉ số thống kê.

### **2.7.3. Grafana trong hệ thống Big Data**

![Grafana Labs Hackathon 2021: Meet Team Stonks ‘n Crypto | Grafana Labs](https://images.openai.com/static-rsc-4/qjnDTr1iE8y6CbC_9ZeDnCT2vUjCJWMPIn7cJl2Xeg5pEYiXcJK1ebvhUX_MGgXtOEKfLRvD4zgQMU1qo3_63-HT7BFYXW7Y0NhWiuxX2aRHC0Z9ckY2pUG4jkDnX22PhEQXp0DS09YxJ0KbMd-2umUwyJLSvgpwjFo1PnoIKX8?purpose=inline)


Trong hệ thống được nghiên cứu, Grafana đảm nhiệm hai nhiệm vụ chính:
**a. Market Analytics Dashboard**
Dashboard này tập trung vào dữ liệu thị trường tài chính:

- Biến động giá cổ phiếu.
- Giá tiền mã hóa.
- Tỷ giá ngoại hối.
- Chỉ số kinh tế.
- Các chỉ báo kỹ thuật.
- Khối lượng giao dịch.

**b. Pipeline Health Dashboard**

Dashboard này tập trung vào việc quan sát trạng thái hệ thống:

- Trạng thái các dịch vụ.
- Tình trạng tiếp nhận dữ liệu.
- Dữ liệu mới nhất được lưu trữ.
- Số lượng bản ghi lỗi.
- Tình trạng hoạt động của Pipeline.

### **2.7.4. Vai trò của trực quan hóa trong hệ thống Big Data**

Trực quan hóa không chỉ giúp người dùng quan sát kết quả phân tích mà còn hỗ trợ kiểm tra hoạt động của hệ thống.

Ví dụ:

- Nếu dữ liệu không được cập nhật, có thể kiểm tra Kafka hoặc Flink.
- Nếu số lượng bản ghi lỗi tăng, cần kiểm tra quá trình Parsing.
- Nếu truy vấn mất nhiều thời gian, cần đánh giá cấu trúc lưu trữ và cách thiết kế SQL.
- Nếu dữ liệu có khoảng trống bất thường, cần kiểm tra nguồn dữ liệu và quá trình thu thập.

Do đó, Grafana góp phần hỗ trợ quan sát hệ thống (System Observability) và kiểm tra tính liên tục của Data Pipeline. Tuy nhiên, Grafana không thay thế các hệ thống thu thập Metrics, Logs và Traces chuyên dụng. Mức độ giám sát thực tế phụ thuộc vào những nguồn dữ liệu được tích hợp.

## **2.8. Tổng hợp kiến thức và liên hệ với kiến trúc hệ thống**

### **2.8.1. Mối quan hệ giữa các công nghệ**

Các công nghệ trong đề tài không hoạt động độc lập mà được kết hợp thành một kiến trúc xử lý dữ liệu nhiều tầng.

## **Kiến trúc Big Data của đề tài**

**Data Source Layer**

Yahoo Finance · Binance · CoinGecko · SEC EDGAR · BLS · US Treasury · Frankfurter

**Data Ingestion Layer**

Python Producers

Thu thập và gửi dữ liệu

**Messaging Layer**

Apache Kafka

Distributed Messaging · Partition · Replication

**Processing Layer**

Apache Flink / PyFlink

Parsing · Transformation · Batching · Error Handling

**Storage and Analytics Layer**

ClickHouse

MergeTree · ReplacingMergeTree · SQL Views · OLAP

**Visualization Layer**

Grafana

Market Analytics · Pipeline Health

### **2.8.2. Vai trò của từng công nghệ trong kiến trúc**

| Công nghệ        | Lớp kiến trúc | Vai trò chính       | Kiến thức Big Data liên quan |
| ---------------- | ------------- | ------------------- | ---------------------------- |
| Python Producers | Ingestion     | Thu thập dữ liệu    | Data Ingestion               |
| Apache Kafka     | Messaging     | Truyền tải dữ liệu  | Distributed Messaging        |
| Apache Flink     | Processing    | Xử lý dữ liệu luồng | Stream Processing            |
| ClickHouse       | Storage       | Lưu trữ và truy vấn | OLAP, Columnar Storage       |
| Grafana          | Visualization | Trực quan hóa       | Data Analytics               |

### **2.8.3. Triển khai thực tế**


| Nội dung            | Cơ sở lý thuyết    | Triển khai trong dự án                    |
| ------------------- | ------------------ | ----------------------------------------- |
| Thu thập dữ liệu    | Data Ingestion     | 13 Producer                               |
| Truyền tải phân tán | Kafka Cluster      | 3 Broker                                  |
| Phân chia dữ liệu   | Topic và Partition | 10 Topic, mỗi Topic có 3 Partition        |
| Lưu giữ dữ liệu     | Retention          | 7 ngày cho tick, 30 ngày cho fundamentals |
| Xử lý dữ liệu luồng | Stream Processing  | PyFlink                                   |
| Chuyển đổi dữ liệu  | Transformation     | Parsing, validation và batching           |
| Xử lý lỗi           | Error Handling     | Dead-letter và `pipeline_errors`          |
| Phân phối dữ liệu   | Delivery Semantics | At-least-once                             |
| Lưu trữ phân tích   | Columnar Database  | ClickHouse                                |
| Khử trùng lặp       | Deduplication      | ReplacingMergeTree                        |
| Trực quan hóa       | Data Visualization | 2 Grafana Dashboard                       |


### **2.8.5. Kết luận chương**

Chương 2 đã trình bày những cơ sở lý thuyết quan trọng liên quan đến lĩnh vực Big Data Engineering, bao gồm đặc trưng của dữ liệu lớn, kiến trúc xử lý dữ liệu phân tán, các mô hình xử lý Batch và Stream, phương pháp thu thập và tích hợp dữ liệu, cũng như các công nghệ Apache Kafka, Apache Flink, ClickHouse và Grafana.

Trong đó, Apache Kafka đóng vai trò trung gian truyền tải và phân phối dữ liệu; Apache Flink đảm nhiệm xử lý dữ liệu luồng; ClickHouse cung cấp nền tảng lưu trữ và truy vấn phân tích; Grafana hỗ trợ trực quan hóa và giám sát hoạt động của hệ thống.

Việc kết hợp các công nghệ trên tạo thành một kiến trúc xử lý dữ liệu nhiều tầng, cho phép dữ liệu được thu thập từ nhiều nguồn, truyền tải qua hệ thống phân tán, xử lý liên tục và lưu trữ phục vụ phân tích.

Các kiến thức được trình bày trong chương này là cơ sở để thực hiện việc phân tích yêu cầu, lựa chọn công nghệ và thiết kế kiến trúc hệ thống ở Chương 3.

## **2.9. Tài liệu tham khảo của chương**

Các tài liệu dưới đây được sử dụng làm cơ sở xây dựng nội dung Chương 2. Nên thống nhất cách trích dẫn theo chuẩn IEEE trong toàn bộ báo cáo.

**Tài liệu học thuật**

[1] A. Gandomi and M. Haider, “Beyond the hype: Big data concepts, methods, and analytics,” _International Journal of Information Management_, vol. 35, no. 2, pp. 137–144, 2015. DOI: [10.1016/j.ijinfomgt.2014.10.007](https://doi.org/10.1016/j.ijinfomgt.2014.10.007?utm_source=chatgpt.com).

ScienceDirect+1

[2] J. Kreps, N. Narkhede, and J. Rao, “Kafka: A Distributed Messaging System for Log Processing,” in _Proceedings of the NetDB Workshop_, 2011.

people.csail.mit.edu

[3] P. Carbone, A. Katsifodimos, S. Ewen, V. Markl, S. Haridi, and K. Tzoumas, “Apache Flink: Stream and Batch Processing in a Single Engine,” _Bulletin of the IEEE Computer Society Technical Committee on Data Engineering_, vol. 36, no. 4, pp. 28–38, 2015.

Delft University Research Portal+1

[4] T. Akidau et al., “The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing,” _Proceedings of the VLDB Endowment_, vol. 8, no. 12, pp. 1792–1803, 2015. DOI: [10.14778/2824032.2824076](https://doi.org/10.14778/2824032.2824076?utm_source=chatgpt.com).

[5] P. A. Boncz, M. L. Kersten, and S. Manegold, “Breaking the Memory Wall in MonetDB,” _Communications of the ACM_, vol. 51, no. 12, pp. 77–85, 2008.

[6] D. J. Abadi, P. A. Boncz, and S. Harizopoulos, “Column-Oriented Database Systems,” _Proceedings of the VLDB Endowment_, vol. 2, no. 2, pp. 1664–1665, 2009.

**Tài liệu kỹ thuật chính thức**

[7] Apache Software Foundation, _Apache Kafka Documentation_. [https://kafka.apache.org/documentation/](https://kafka.apache.org/documentation/?utm_source=chatgpt.com)

[8] Apache Software Foundation, _Apache Flink Documentation_. [https://nightlies.apache.org/flink/flink-docs-stable/](https://nightlies.apache.org/flink/flink-docs-stable/?utm_source=chatgpt.com)

[9] ClickHouse, _ClickHouse Documentation_. [https://clickhouse.com/docs](https://clickhouse.com/docs?utm_source=chatgpt.com)

[10] Grafana Labs, _Grafana Documentation_. [https://grafana.com/docs/](https://grafana.com/docs/?utm_source=chatgpt.com)

[11] tp1454, _kafka-flink-clickhouse-grafana_, GitHub dự án. [https://github.com/tp1454/bigdata](https://github.com/tp1454/bigdata?utm_source=chatgpt.com)


[1] A. Gandomi and M. Haider, “Beyond the hype: Big data concepts, methods, and analytics,” _International Journal of Information Management_, vol. 35, no. 2, pp. 137–144, 2015. [https://doi.org/10.1016/j.ijinfomgt.2014.10.007](https://doi.org/10.1016/j.ijinfomgt.2014.10.007?utm_source=chatgpt.com).

[2] J. Kreps, N. Narkhede, and J. Rao, “Kafka: A Distributed Messaging System for Log Processing,” in _Proceedings of the NetDB Workshop_, 2011.

[3] P. Carbone et al., “Apache Flink: Stream and Batch Processing in a Single Engine,” _Bulletin of the IEEE Computer Society Technical Committee on Data Engineering_, vol. 36, no. 4, pp. 28–38, 2015.

[4] T. Akidau et al., “The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing,” _Proceedings of the VLDB Endowment_, vol. 8, no. 12, pp. 1792–1803, 2015.

[5] tp1454, “kafka-flink-clickhouse-grafana,” GitHub Repository. [https://github.com/tp1454/bigdata](https://github.com/tp1454/bigdata?utm_source=chatgpt.com).
