# Vietnam Flight ETL

Pipeline ETL xử lý dữ liệu chuyến bay Việt Nam bằng Apache Airflow và Apache Spark. Kết quả được xuất thành CSV để Power BI nạp trực tiếp; PostgreSQL là đích lưu trữ tuỳ chọn.

## Kiến trúc

```text
data/final_flight.csv
        │
        ▼
Airflow kiểm tra dữ liệu nguồn
        │
        ▼
Spark làm sạch và tạo trường phân tích
        │
        ▼
data/processed/flight_dashboard.csv
        ├──► Power BI
        └──► PostgreSQL (tuỳ chọn)
```

DAG `flight_etl_pipeline` thực hiện ba bước chính:

1. Kiểm tra file nguồn và các cột bắt buộc.
2. Chạy Spark để chuẩn hoá thời gian, loại giá vé không hợp lệ, bù giá theo trung vị và tạo các trường phục vụ dashboard.
3. Kiểm tra file đầu ra trước khi Power BI hoặc PostgreSQL sử dụng.

## Cấu trúc project

```text
.
├── .github/workflows/validate.yml   # Kiểm tra tự động trên GitHub Actions
├── dag/flight_ingestion_dag.py      # DAG Airflow
├── data/
│   ├── final_flight.csv             # Dataset nguồn của pipeline
│   ├── final_flight_new_col.csv     # Dataset final được lưu trong repository
│   └── README.md                    # Data contract
├── etl/load_to_postgres.py          # Loader PostgreSQL tuỳ chọn
├── powerbi/
│   ├── README.md                    # Hướng dẫn dựng data model
│   └── dashboard_measures.dax       # Measure DAX mẫu
├── spark/
│   ├── clean_flight.py              # Spark transform
│   └── test_spark.py                # Spark smoke test
├── .env.example                     # Mẫu biến môi trường
├── requirements.txt                 # Dependency ETL
└── requirements-airflow.txt         # Dependency Airflow
```

## Dữ liệu

- `data/final_flight.csv`: dữ liệu đầu vào được DAG và Spark sử dụng.
- `data/final_flight_new_col.csv`: dataset final gồm 216.063 bản ghi và 16 cột, được giữ nguyên để có thể nạp ngay vào Power BI.
- `data/processed/flight_dashboard.csv`: kết quả được sinh khi chạy pipeline và không được commit.

Các cột đầu ra:

```text
code, code_name, f_code, f_time_from, f_time_to, total_price,
from, to, type, flight_date, weekday, month, hour, weekday_name,
is_weekend, flight_id
```

Chi tiết kiểu dữ liệu và quy tắc chất lượng nằm tại [data/README.md](data/README.md).

## Yêu cầu hệ thống

- Python 3.11
- Java 17 hoặc 21
- Apache Spark với lệnh `spark-submit` có trong `PATH`
- Linux hoặc WSL khi chạy Airflow

## Cài đặt

```bash
python -m venv .venv
source .venv/bin/activate

pip install -r requirements-airflow.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.0/constraints-3.11.txt"
pip install -r requirements.txt
```

Trên PowerShell, kích hoạt môi trường bằng:

```powershell
.\.venv\Scripts\Activate.ps1
```

Sao chép `.env.example` thành `.env` nếu cần cấu hình local. File `.env` không được commit.

## Chạy Spark local

Kiểm tra Spark:

```bash
spark-submit spark/test_spark.py
```

Chạy transform:

```bash
spark-submit --master "local[*]" spark/clean_flight.py \
  --input data/final_flight.csv \
  --output data/processed/flight_dashboard.csv \
  --overwrite
```

Script chỉ cho phép ghi CSV bên trong project và từ chối ghi đè `data/final_flight_new_col.csv`.

## Chạy bằng Airflow

Thiết lập biến môi trường và khởi động Airflow:

```bash
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dag"
export FLIGHT_PROJECT_ROOT="$PWD"
export SPARK_MASTER='local[*]'
airflow standalone
```

Mở giao diện Airflow và chạy DAG `flight_etl_pipeline`.

Các biến cấu hình hỗ trợ:

| Biến | Mặc định | Mục đích |
|---|---|---|
| `FLIGHT_PROJECT_ROOT` | thư mục gốc project | Xác định đường dẫn tuyệt đối |
| `FLIGHT_SOURCE_PATH` | `data/final_flight.csv` | File nguồn |
| `FLIGHT_OUTPUT_PATH` | `data/processed/flight_dashboard.csv` | File đầu ra |
| `FLIGHT_PIPELINE_SCHEDULE` | `@daily` | Lịch chạy DAG |
| `SPARK_SUBMIT` | `spark-submit` | Lệnh Spark |
| `SPARK_MASTER` | `local[*]` | Spark master |
| `ENABLE_POSTGRES_LOAD` | `false` | Bật bước nạp PostgreSQL |

## Nạp PostgreSQL

Truyền chuỗi kết nối qua biến môi trường:

```bash
export DATABASE_URL='postgresql+psycopg2://<username>:<password>@localhost:5432/flight_db'
python etl/load_to_postgres.py \
  --input data/processed/flight_dashboard.csv \
  --table flights \
  --if-exists fail
```

`--if-exists` nhận `fail`, `append` hoặc `replace`. Chỉ dùng `replace` khi chủ động thực hiện full refresh.

## Power BI

Có thể nạp trực tiếp `data/final_flight_new_col.csv`, hoặc chạy pipeline rồi nạp `data/processed/flight_dashboard.csv` để sử dụng dữ liệu vừa làm sạch.

Trong Power BI Desktop:

1. Chọn **Get data → Text/CSV** và chọn file CSV.
2. Chọn encoding UTF-8.
3. Đặt tên bảng là `FactFlights`.
4. Thiết lập đúng kiểu dữ liệu và tạo quan hệ theo [powerbi/README.md](powerbi/README.md).
5. Thêm các measure trong [powerbi/dashboard_measures.dax](powerbi/dashboard_measures.dax).

### Lưu giao diện Power BI vào Git

Từ Power BI Desktop, lưu dashboard vào thư mục `powerbi/` của project:

1. Chọn **File → Export → Power BI template** và lưu là `powerbi/flight_dashboard.pbit`.
2. Nếu cần giữ cả dữ liệu đã nạp, dùng **File → Save As** và lưu là `powerbi/flight_dashboard.pbix`.
3. Kiểm tra kích thước file. GitHub chỉ nhận file nhỏ hơn 100 MB; nếu lớn hơn, dùng `.pbit` hoặc Git LFS.
4. Đưa file vào commit bằng `git add powerbi/flight_dashboard.pbit` hoặc `git add powerbi/flight_dashboard.pbix`.

`.pbit` là lựa chọn phù hợp để chia sẻ giao diện và model mà không đưa bản dữ liệu đã nạp vào file. Cả `.pbix` và `.pbit` đều không bị `.gitignore` chặn.

## Kiểm tra

Kiểm tra cú pháp Python:

```bash
python -m py_compile \
  dag/flight_ingestion_dag.py \
  etl/load_to_postgres.py \
  spark/clean_flight.py \
  spark/test_spark.py
```

Workflow `.github/workflows/validate.yml` tự động chạy kiểm tra cú pháp và xác nhận schema của dataset final trên mỗi push hoặc pull request.

## Đưa lên GitHub

```bash
git add -A
git commit -m "Prepare flight ETL project"
git branch -M main
git remote add origin <repository-url>
git push -u origin main
```

Không commit `.env`, thông tin đăng nhập, log, cache hoặc output runtime trong `data/processed/`.
