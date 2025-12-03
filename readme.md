# Apache Airflow – Quick Start

![Airflow](images/airflow.png)
![alt text](images/airflow2.png)
## 📌 Mục lục

1. [Airflow Schedule Cheatsheet](#airflow-schedule-cheatsheet-guru)
2. [Guru Tools](#guru-tools)
3. [Docker Compose Multi-container Airflow](#docker-compose-multi-container-airflow)
4. [Python DAG Example](#python-dag-example)

---

## 🕒 Airflow Schedule Cheatsheet (Guru)

**1️⃣ Cron format:** `"min hour day month weekday"`

| Field   | Ví dụ       |
| ------- | ----------- |
| Minute  | 0-59        |
| Hour    | 0-23        |
| Day     | 1-31        |
| Month   | 1-12        |
| Weekday | 0-6 (Sun=0) |

**Ví dụ phổ biến:**

```python
"* * * * *"   # mỗi phút
"0 * * * *"   # mỗi giờ
"0 6 * * *"   # mỗi ngày 6h sáng
"0 0 1 * *"   # mỗi tháng 1 ngày
"0 6 * * 1"   # mỗi thứ 2 6h sáng
```

**2️⃣ Preset strings:**

```python
"@once"      # chạy 1 lần duy nhất
"@hourly"    # mỗi giờ
"@daily"     # mỗi ngày
"@weekly"    # mỗi tuần
"@monthly"   # mỗi tháng
"@yearly"    # mỗi năm
```
---

## Guru Tools

* **Cron checker:** [crontab.guru](https://crontab.guru/)
![GURU tool](images/guru.png)

---

## Docker Compose Multi-container Airflow

**Mục đích tổng quát:** Triển khai Apache Airflow với **LocalExecutor**, sử dụng **PostgreSQL** làm backend DB. Bao gồm các container chính: `scheduler`, `DAG processor`, `API server`, `init container`.


### Services

1. **postgres**

   * **Mục đích:** Database backend cho Airflow, lưu thông tin DAG, task, XCom.
   * Image: `postgres:13`
   * DB: `airflow`, user: `airflow`, password: `airflow`
   * Volume: `postgres-db-volume`
   * Healthcheck: `pg_isready`
   * Restart: luôn luôn

2. **airflow-init**

   * **Mục đích:** Container khởi tạo môi trường Airflow trước khi các service khác chạy

     * Kiểm tra RAM ≥ 4GB, CPU ≥ 2, Disk ≥ 10GB
     * Tạo các thư mục `/opt/airflow/{logs,dags,plugins,config}` nếu thiếu
     * Migrate DB, tạo default config
     * Tạo user Airflow UI (`airflow/airflow`)
     * Chown file volume cho đúng quyền (`AIRFLOW_UID`)
   * Chạy với `user: 0:0` (root)

3. **airflow-dag-processor**

   * **Mục đích:** Quét và load DAGs, đảm bảo task parsing cho scheduler
   * Chạy job: `dag-processor`
   * Healthcheck: `airflow jobs check --job-type DagProcessorJob`
   * Phụ thuộc: `postgres` & `airflow-init`

4. **airflow-apiserver**

   * **Mục đích:** Cung cấp **API** cho DAG execution, UI hoặc các request từ bên ngoài
   * Chạy API server trên cổng `8080`
   * Healthcheck: `curl http://localhost:8080/api/v2/version`
   * Phụ thuộc: `postgres` & `airflow-init`

5. **airflow-scheduler**

   * **Mục đích:** Thực thi các task theo lịch DAG, trigger DAG khi tới thời điểm
   * Healthcheck: `curl http://localhost:8974/health`
   * Phụ thuộc: `postgres` & `airflow-init`

### Shared config & volumes

* DAGS: `../code/dags` → `/opt/airflow/dags`
* Logs: `./Airflow/logs` → `/opt/airflow/logs`
* Config: `./Airflow/config` → `/opt/airflow/config`
* Plugins: `./Airflow/plugins` → `/opt/airflow/plugins`
* PostgreSQL data: `postgres-db-volume`

### Environment chính

* Executor: `LocalExecutor`
* Auth Manager: FAB (`FabAuthManager`)
* DB connection: PostgreSQL (`postgres`)
* DAGs mặc định pause khi tạo, không load examples
* URL execution API: `http://airflow-apiserver:8080/execution/`

> **Mật khẩu & user**: trong `.env` file.

---

## Python DAG Example

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os

# Hàm cộng 2 số
def sum_number(a, b):
    return a + b

# File để ghi log
file_path = os.path.join(os.path.dirname(__file__), "docs.txt")

# Ghi nội dung vào file
def write_to_file(content):
    with open(file_path, "a", encoding="utf-8") as f:
        f.write(content + "\n")

number = sum_number(10, 2)  # Tính tổng 10 + 2

with DAG(
    dag_id="test_dag",
    start_date=datetime(2025, 12, 3),
    schedule="* * * * *",  # chạy mỗi phút
    catchup=False,
) as dag:

    # Task 1
    task1 = PythonOperator(
        task_id="task1",
        python_callable=write_to_file,
        op_args=["Tôi là task 1, Sơn Vũ ơi!"],
    )

    # Task 2
    task2 = PythonOperator(
        task_id="task2",
        python_callable=write_to_file,
        op_args=["Tôi là task 2, chán quá!"],
    )

    # Task 3
    task3 = PythonOperator(
        task_id="task3",
        python_callable=write_to_file,
        op_args=[f"Tôi là task 3, tổng của 10 và 2 là {number}!"],
    )

    # Thứ tự chạy: task1 -> task3 -> task2
    task1 >> task3 >> task2
```

Xem logs 
![alt text](images/logs.png)