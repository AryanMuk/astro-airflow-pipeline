'''
Task flow api allows us to use decorators to define tasks and dependencies 
instead of using operators such as pythonOperator
Task 1 - to start with a number (say 100)
Task 2 - to add a number (say 50)
Task 3 - to multiply with a number (say 2)
Task 4 - to divide with a number (say 10)
'''
from airflow import DAG
from airflow.decorators import task
from datetime import datetime
with DAG(
    dag_id="arithmetic_tfapi",
) as dag:
    #task 1 : to start with a number (say 100)
    @task
    def start_number():
        initial_value = 100
        print(f"Starting number : {initial_value}")
        return initial_value
    #task 2 : to add a number (say 50)
    @task
    def add_fifty(current_number):
        new_value = current_number + 50
        print(f"Adding 50 : {current_number} + 50 = {new_value}")
        return new_value
    #task 3 : to multiply with a number (say 2)
    @task
    def multiply_two(current_number):
        new_value = current_number * 2
        print(f"Multiplying by 2 : {current_number} * 2 = {new_value}")
        return new_value
    #task 4 : to divide with a number (say 10)
    @task
    def divide_ten(current_number):
        new_value = current_number / 10
        print(f"Dividing by 10 : {current_number} / 10 = {new_value}")
        return new_value

    #set task dependencies
    start_number = start_number()
    add_fifty = add_fifty(start_number)
    multiply_two = multiply_two(add_fifty)
    divide_ten = divide_ten(multiply_two)
    start_number >> add_fifty >> multiply_two >> divide_ten

