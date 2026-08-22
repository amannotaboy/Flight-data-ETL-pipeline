## `final_flight.csv`

Dataset nguồn của Spark. Các cột bắt buộc:

```text
code, code_name, f_time_from, f_time_to, total_price, from, to, type
```

## `final_flight_new_col.csv`

Dataset final có thể nạp trực tiếp vào Power BI:

- Encoding: UTF-8
- Số bản ghi: 216.063
- Số cột: 16
- Khoá bản ghi: `flight_id`
- Khoảng ngày: 2021-01-01 đến 2021-12-31

| Cột | Kiểu đề xuất | Ý nghĩa |
|---|---|---|
| `code` | Text | Mã hãng bay |
| `code_name` | Text | Tên hãng bay |
| `f_code` | Text | Mã chuyến bay |
| `f_time_from` | Date/Time | Thời gian khởi hành |
| `f_time_to` | Date/Time | Thời gian đến |
| `total_price` | Whole number | Giá vé VND |
| `from` | Text | Điểm khởi hành |
| `to` | Text | Điểm đến |
| `type` | Text | Hạng vé |
| `flight_date` | Date | Ngày bay |
| `weekday` | Whole number | Thứ trong tuần, từ 0 đến 6 |
| `month` | Whole number | Tháng |
| `hour` | Whole number | Giờ khởi hành |
| `weekday_name` | Text | Tên thứ |
| `is_weekend` | True/False | Cờ cuối tuần |
| `flight_id` | Text | Định danh chuyến bay |

## Output runtime

`spark/clean_flight.py` sinh `data/processed/flight_dashboard.csv`. Trước khi ghi file, job kiểm tra:

- Có ít nhất một bản ghi.
- Thời gian khởi hành và thời gian đến không rỗng.
- Giá vé lớn hơn 0.
- `flight_id` không rỗng.

Thư mục `data/processed/` được tạo khi chạy ETL và không được đưa vào Git.
