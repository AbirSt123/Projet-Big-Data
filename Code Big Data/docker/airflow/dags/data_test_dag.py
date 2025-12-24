# airflow/dags/data_test_dag.py
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
import subprocess
import time

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 25),
    'retries': 1,
}

dag = DAG(
    'data_quality_tests',
    default_args=default_args,
    schedule_interval='0 * * * *',  # Toutes les heures
    catchup=False,
)

def test_kafka_data():
    """Test: Envoyer des données de test à Kafka"""
    test_data = [
        '{"user":"test_user_1","product":"laptop","action":"click","price":999.99,"timestamp":' + str(int(time.time())) + '}',
        '{"user":"test_user_2","product":"phone","action":"buy","price":699.99,"timestamp":' + str(int(time.time())) + '}',
        '{"user":"test_user_3","product":"tablet","action":"add_to_cart","price":499.99,"timestamp":' + str(int(time.time())) + '}',
    ]
    
    for data in test_data:
        cmd = f'echo {data} | docker exec -i docker-kafka-1 kafka-console-producer --topic ecommerce_events --bootstrap-server localhost:9092'
        subprocess.run(cmd, shell=True, check=True)
    
    print("✅ Données de test envoyées à Kafka")

def verify_hdfs_data():
    """Vérifier que les données sont bien dans HDFS"""
    import subprocess
    
    result = subprocess.run(
        'docker exec namenode hdfs dfs -count /ecommerce/raw_data',
        shell=True,
        capture_output=True,
        text=True
    )
    
    if result.returncode == 0:
        print(f"✅ HDFS contient des données: {result.stdout}")
    else:
        raise Exception(f"❌ Problème avec HDFS: {result.stderr}")

# Tâches
send_test_data = PythonOperator(
    task_id='send_test_data_to_kafka',
    python_callable=test_kafka_data,
    dag=dag
)

wait_for_processing = BashOperator(
    task_id='wait_for_spark_processing',
    bash_command='sleep 30',  # Attendre 30 secondes pour le traitement
    dag=dag
)

verify_data_in_hdfs = PythonOperator(
    task_id='verify_data_in_hdfs',
    python_callable=verify_hdfs_data,
    dag=dag
)

run_spark_analysis = BashOperator(
    task_id='run_spark_analysis',
    bash_command='docker exec spark-master /spark/bin/pyspark --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 << \'EOF\'\ndf = spark.read.parquet("hdfs://namenode:9000/ecommerce/raw_data")\nprint(f"Total events: {df.count()}")\ndf.select("action").distinct().show()\nEOF',
    dag=dag
)

# Ordre d'exécution
send_test_data >> wait_for_processing >> verify_data_in_hdfs >> run_spark_analysis