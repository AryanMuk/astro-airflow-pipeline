'''
Task 1 - to start with a number (say 100)
Task 2 - to add a number (say 50)
Task 3 - to multiply with a number (say 2)
Task 4 - to divide with a number (say 10)
'''
from airflow import DAG
from airflow.operators.python import PythonOperator 
from datetime import datetime

#define functions for each task
def start_number(**context):
    context["ti"].xcom_push(key="current_number", value=100) #create the context variable (push the value 100)
    print("Starting with number 100")
def add_fifty(**context):
    current_number = context["ti"].xcom_pull(key="current_number", task_ids="start_number")
    new_value = current_number + 50
    context["ti"].xcom_push(key="current_number", value=new_value) #update the context variable
    print(f"Adding 50 : {current_number + 50} = {new_value}")
def multiply_two(**context):
    current_number = context["ti"].xcom_pull(key="current_number", task_ids="add_fifty")
    new_value = current_number * 2
    context["ti"].xcom_push(key="current_number", value=new_value) 
    print(f"Multiplying by 2 : {current_number * 2} = {new_value}")
def divide_ten(**context):
    current_number = context["ti"].xcom_pull(key="current_number", task_ids="multiply_two")
    new_value = current_number / 10
    context["ti"].xcom_push(key="current_number", value=new_value)
    print(f"Dividing by 10 : {current_number} / 10 = {new_value}")

#define the DAG
with DAG(
    dag_id="arithmetic_operations"
) as dag:
    start_number = PythonOperator(
        task_id="start_number",
        python_callable=start_number,
        #provide_context=True
    ) 
    add_fifty = PythonOperator(
        task_id="add_fifty",
        python_callable=add_fifty,
        #provide_context=True
    ) 
    multiply_two = PythonOperator(
        task_id="multiply_two",
        python_callable=multiply_two,
        #provide_context=True
    )
    divide_ten = PythonOperator(
        task_id="divide_ten",
        python_callable=divide_ten,
        #provide_context=True
    )
    #set task dependencies
    start_number >> add_fifty >> multiply_two >> divide_ten
