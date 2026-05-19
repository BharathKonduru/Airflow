from airflow.sdk import dag, task

@dag(
    dag_id = "bash_operator_decorator"
)
def bash_operator_decorator():

    @task.bash
    def first_task():
        return "echo 'This is the first task'"

    @task.bash
    def second_task():
        return "echo 'This is the second task'"

    @task.bash
    def third_task():
        return "echo 'This is the third task'"

    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third

bash_operator_decorator()