# # main.py

# # Import necessary libraries and modules
# from airflow import DAG
# from airflow.operators.python_operator import PythonOperator
# from datetime import datetime, timedelta
# from src.lab import load_data, data_preprocessing, build_save_model, load_model_elbow
# from airflow import configuration as conf

# # Enable pickle support for XCom (so data can be passed between tasks)
# conf.set('core', 'enable_xcom_pickling', 'True')

# # Define default arguments for the DAG
# default_args = {
#     'owner': 'Karan Goyal',  # replace with your actual name or team
#     'start_date': datetime(2023, 9, 17),
#     'retries': 0,  # Number of retries in case of task failure
#     'retry_delay': timedelta(minutes=5),  # Delay before retries
# }

# # Create a DAG instance
# dag = DAG(
#     'Karan_goyal_DAG',
#     default_args=default_args,
#     description='My DAG - the best DAG',
#     schedule_interval=None,  # None → manual triggering
#     catchup=False,  # Prevent backfilling
# )

# # Task: load data
# load_data_task = PythonOperator(
#     task_id='load_data_task',
#     python_callable=load_data,
#     dag=dag,
# )

# # Task: data preprocessing (depends on load_data_task)
# data_preprocessing_task = PythonOperator(
#     task_id='data_preprocessing_task',
#     python_callable=data_preprocessing,
#     op_args=[load_data_task.output],
#     dag=dag,
# )

# # Task: build and save model (depends on data_preprocessing_task)
# build_save_model_task = PythonOperator(
#     task_id='build_save_model_task',
#     python_callable=build_save_model,
#     op_args=[data_preprocessing_task.output, "model.sav"],
#     provide_context=True,
#     dag=dag,
# )

# # Task: load model (depends on build_save_model_task)
# load_model_task = PythonOperator(
#     task_id='load_model_task',
#     python_callable=load_model_elbow,
#     op_args=["model.sav", build_save_model_task.output],
#     dag=dag,
# )

# # Set task dependencies (pipeline order)
# load_data_task >> data_preprocessing_task >> build_save_model_task >> load_model_task

# # Allow CLI interaction if run directly
# if __name__ == "__main__":
#     dag.cli()


# main.py

# Import necessary libraries and modules
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from src.lab import load_data, data_preprocessing, build_save_model, evaluate_model
from airflow import configuration as conf

# Enable pickle support for XCom (so data can be passed between tasks)
conf.set('core', 'enable_xcom_pickling', 'True')

# Define default arguments for the DAG
default_args = {
    'owner': 'Karan Goyal',  # replace with your actual name or team
    'start_date': datetime(2023, 9, 17),
    'retries': 0,  # Number of retries in case of task failure
    'retry_delay': timedelta(minutes=5),  # Delay before retries
}

# Create a DAG instance
dag = DAG(
    'Karan_goyal_DBSCAN_DAG',
    default_args=default_args,
    description='Customer Segmentation DAG using DBSCAN',
    schedule_interval=None,  # None → manual triggering
    catchup=False,  # Prevent backfilling
)

# Task: load data
load_data_task = PythonOperator(
    task_id='load_data_task',
    python_callable=load_data,
    dag=dag,
)

# Task: data preprocessing (depends on load_data_task)
data_preprocessing_task = PythonOperator(
    task_id='data_preprocessing_task',
    python_callable=data_preprocessing,
    op_args=[load_data_task.output],
    dag=dag,
)

# Task: build and save model (depends on data_preprocessing_task)
build_save_model_task = PythonOperator(
    task_id='build_save_model_task',
    python_callable=build_save_model,
    op_args=[data_preprocessing_task.output, "dbscan_model.pkl"],
    provide_context=True,
    dag=dag,
)

# Task: evaluate model (depends on build_save_model_task)
evaluate_model_task = PythonOperator(
    task_id='evaluate_model_task',
    python_callable=evaluate_model,
    op_args=["dbscan_model.pkl", build_save_model_task.output],
    dag=dag,
)

# Set task dependencies (pipeline order)
load_data_task >> data_preprocessing_task >> build_save_model_task >> evaluate_model_task

# Allow CLI interaction if run directly
if __name__ == "__main__":
    dag.cli()