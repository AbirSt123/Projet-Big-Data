# airflow/dags/ecommerce_simple_working.py
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from datetime import datetime, timedelta
import socket
import time

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 23),
    'email_on_failure': False,
    'retries': 1,
}

dag = DAG(
    'ecommerce_pipeline_simple',
    default_args=default_args,
    description='Pipeline e-commerce (version simplifiée)',
    schedule_interval='@daily',
    catchup=False,
)

def check_service(service, port):
    """Vérifie si un service est accessible par réseau"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(3)
        result = sock.connect_ex((service, port))
        sock.close()
        return result == 0
    except:
        return False

def log_status(service, is_ok):
    """Log le statut d'un service"""
    status = "✅" if is_ok else "❌"
    print(f"{status} {service}")

# Tâches
start = DummyOperator(task_id='start', dag=dag)

# Vérification réseau (fonctionne dans Airflow)
check_services = PythonOperator(
    task_id='check_services',
    python_callable=lambda: [
        log_status('Kafka (9092)', check_service('docker-kafka-1', 9092)),
        log_status('HDFS Namenode (9870)', check_service('namenode', 9870)),
        log_status('Spark Master (8080)', check_service('spark-master', 8080)),
        print("\n📋 Pour exécuter manuellement:"),
        print("1. Kafka: docker exec docker-kafka-1 kafka-topics --list"),
        print("2. HDFS: docker exec namenode hdfs dfs -ls /ecommerce"),
        print("3. Spark: docker exec spark-master /spark/bin/spark-submit /opt/spark/app/analyse_simple.py"),
    ],
    dag=dag
)

# Instructions pour l'utilisateur
instructions = BashOperator(
    task_id='display_instructions',
    bash_command='''
    echo "========================================="
    echo "INSTRUCTIONS POUR EXÉCUTION MANUELLE"
    echo "========================================="
    echo ""
    echo "1. 🚀 Lancer le streaming Spark:"
    echo "   docker exec spark-master /spark/bin/spark-submit \\"
    echo "     --class StreamingApp \\"
    echo "     --master spark://spark-master:7077 \\"
    echo "     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2 \\"
    echo "     /opt/spark/app/StreamingApp_2.12-0.1.jar"
    echo ""
    echo "2. 📊 Analyser les données:"
    echo "   docker exec spark-master /spark/bin/spark-submit \\"
    echo "     /opt/spark/app/analyse_simple.py"
    echo ""
    echo "3. 📈 Voir les résultats dans HDFS:"
    echo "   docker exec namenode hdfs dfs -ls -R /ecommerce"
    echo ""
    echo "========================================="
    ''',
    dag=dag
)

end = DummyOperator(task_id='end', dag=dag)

# Orchestration
start >> check_services >> instructions >> end