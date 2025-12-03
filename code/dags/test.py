# Import các module cần thiết
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os


# -------------------------
# Hàm Python gọi trong task
# -------------------------
def sum_number(a, b):
    """Hàm cộng 2 số"""
    return a + b


# Xác định đường dẫn file docs.txt cùng thư mục với file DAG
file_path = os.path.join(os.path.dirname(__file__), "docs.txt")


def write_to_file(content):
    """Hàm ghi nội dung vào file docs.txt, mỗi lần ghi 1 dòng"""
    with open(file_path, "a", encoding="utf-8") as f:
        f.write(content + "\n")


# Tính trước tổng của 10 + 2 để sử dụng trong task3
number = sum_number(10, 2)

# -------------------------
# Định nghĩa DAG
# -------------------------
with DAG(
    dag_id="test_dag",  # Tên DAG
    start_date=datetime(2025, 12, 3),  # Ngày bắt đầu DAG
    schedule="* * * * *",  # Lịch chạy: mỗi phút
    catchup=False,  # Không chạy lại các DAG quá khứ
) as dag:

    # Task 1: Ghi chuỗi vào file
    task1 = PythonOperator(
        task_id="task1",
        python_callable=write_to_file,  # gọi hàm write_to_file
        op_args=["Tôi là task 1, Sơn Vũ ơi!"],  # đối số truyền vào callable
    )

    # Task 2: Ghi chuỗi vào file
    task2 = PythonOperator(
        task_id="task2",
        python_callable=write_to_file,
        op_args=["Tôi là task 2, chán quá!"],
    )

    # Task 3: Ghi kết quả tính toán vào file
    task3 = PythonOperator(
        task_id="task3",
        python_callable=write_to_file,
        op_args=[f"Tôi là task 3, tổng của 10 và 2 là {number}!"],
    )

    # -------------------------
    # Thiết lập thứ tự chạy task
    # task1 -> task3 -> task2
    # -------------------------
    task1 >> task3 >> task2
