# Power BI

## Nạp dữ liệu

1. Chạy pipeline để tạo `data/processed/flight_dashboard.csv`, hoặc dùng `data/final_flight_new_col.csv`.
2. Trong Power BI Desktop, chọn **Get data → Text/CSV**.
3. Chọn file origin **UTF-8** và đặt tên bảng là `FactFlights`.
4. Thiết lập kiểu dữ liệu:

   - Text: `flight_id`, `code`, `code_name`, `f_code`, `from`, `to`, `type`.
   - Date/Time: `f_time_from`, `f_time_to`.
   - Date: `flight_date`.
   - Whole number/Currency (VND): `total_price`.
   - True/False: `is_weekend`.

## Data model

```text
DimDate[Date]          1 ──── * FactFlights[flight_date]
DimAirline[code_name] 1 ──── * FactFlights[code_name]
DimRoute[route_key]   1 ──── * FactFlights[route_key]
```

Tạo bảng ngày:

```dax
DimDate =
CALENDAR(
    MIN(FactFlights[flight_date]),
    MAX(FactFlights[flight_date])
)
```

Tạo khoá tuyến bay:

```dax
route_key = FactFlights[from] & " → " & FactFlights[to]
```

Tạo `DimAirline` theo `code_name` và `DimRoute` theo `route_key`, sau đó thiết lập quan hệ một-nhiều với `FactFlights`.

## Measure

Các measure cơ bản về số chuyến, doanh thu, giá vé trung bình, tỷ lệ chuyến cuối tuần và thời lượng bay nằm trong [dashboard_measures.dax](dashboard_measures.dax).

## Lưu dashboard vào repository

Giao diện Power BI chỉ trở thành một file trong project sau khi được lưu hoặc xuất từ Power BI Desktop:

1. Để chia sẻ giao diện và data model, chọn **File → Export → Power BI template** rồi lưu thành `powerbi/flight_dashboard.pbit`.
2. Để chia sẻ cả dữ liệu đã nạp, chọn **File → Save As** rồi lưu thành `powerbi/flight_dashboard.pbix`.
3. Chạy `git add powerbi/flight_dashboard.pbit` hoặc `git add powerbi/flight_dashboard.pbix`, sau đó commit và push.

Repository theo dõi cả hai định dạng. Nếu file lớn hơn 100 MB, dùng `.pbit` hoặc Git LFS; không đưa file lớn trực tiếp lên GitHub.

## Gợi ý dashboard

- KPI: tổng chuyến bay, tổng doanh thu, giá vé trung bình.
- Line chart: số chuyến hoặc doanh thu theo ngày/tháng.
- Bar chart: số chuyến theo hãng bay và tuyến bay.
- Matrix: điểm đi, điểm đến, số chuyến và giá vé trung bình.
- Slicer: ngày bay, hãng bay, hạng vé và trạng thái cuối tuần.
