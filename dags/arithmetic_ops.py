"""
Tasks:
Task 1. Start with number 100
Task 2. Add 50 to the number
Task 3. Multiply the result by 2
Task 4. Divide the result by 10

Expected result: 100 -> 150 -> 300 -> 30
"""

from airflow import DAG
from airflow.operators.python import PythonOperator #operators are used for operations, whilst decorators are used for pulling data, pushing data, moving data
from datetime import datetime

# Define functions for each task

def start_number(**context):
    context['ti'].xcom_push(key="current_value", value=100) #t stands for task and i stands for the number. xcom means cross communication. xcom_push - return, xcom_pull - get. We push and pull using key value pairs.
    print(" Starting number is 100")

#Get the data, perform the operation, push the data back
def add_fifty(**context):
    current_value = context['ti'].xcom_pull(key="current_value", task_ids="start_number")
    new_value = current_value + 50
    context['ti'].xcom_push(key="current_value",value=new_value)
    print(f"Add 50: {current_value} + 50 = {new_value}")

def multiply_two(**context):
    current_value = context['ti'].xcom_pull(key="current_value", task_ids="add_fifty")
    new_value = current_value * 2
    context['ti'].xcom_push(key="current_value", value=new_value)
    print(f"Multiply by 2: {current_value} * 2 = {new_value}")

def divide_ten(**context):
    current_value = context['ti'].xcom_pull(key="current_value", task_ids="multiply_two")
    new_value = current_value / 10
    context['ti'].xcom_push(key="current_value", value=new_value) #always push the data even in the last step.
    print(f"Divide by 10: {current_value} / 10 = {new_value}")


# Define the DAG
with DAG (
    dag_id="Arithmetic_operations", #There are a lot of things that you can add here: schedule, start date, retries, tags, description etc. You can find them in the airflow documentation.
) as dag:
    start_number = PythonOperator(
        task_id="start_number",
        python_callable = start_number,
        #provide_context=True

    )
    add_fifty = PythonOperator(
        task_id="add_fifty",
        python_callable = add_fifty,
        #provide_context=True

    )
    multiply_two = PythonOperator(
        task_id="multiply_two",
        python_callable = multiply_two,
        #provide_context=True

    )
    divide_ten = PythonOperator(
        task_id="divide_ten",
        python_callable = divide_ten,
        #provide_context=True

    )

    # Set task dependencies
    start_number >> add_fifty >> multiply_two >> divide_ten
# The arrows represent the order of execution. The first task will be executed first, then the second task, and so on.