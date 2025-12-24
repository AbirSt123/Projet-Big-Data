# airflow/dags/daily_report_dag.py
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.operators.email_operator import EmailOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'reports',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 25),
    'retries': 1,
}

dag = DAG(
    'daily_ecommerce_report',
    default_args=default_args,
    schedule_interval='0 6 * * *',  # Tous les jours à 6h
    catchup=False,
)

# 1. Générer le rapport
generate_report = BashOperator(
    task_id='generate_daily_report',
    bash_command="""
    docker exec spark-master /spark/bin/spark-submit << 'EOF'
from pyspark.sql import SparkSession
from datetime import datetime, timedelta

spark = SparkSession.builder \\
    .appName("DailyReport") \\
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \\
    .getOrCreate()

# Date d'hier
yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')

# Lire les données d'hier
try:
    df = spark.read.parquet(f"hdfs://namenode:9000/ecommerce/raw_data/date={yesterday}")
    
    report = f'''
    RAPPORT QUOTIDIEN E-COMMERCE - {yesterday}
    =========================================
    
    1. 📊 STATISTIQUES
    • Événements totaux: {df.count():,}
    • Utilisateurs uniques: {df.select("user").distinct().count():,}
    • Produits uniques: {df.select("product").distinct().count():,}
    
    2. 🎯 ACTIONS
    '''
    
    # Actions par type
    actions = df.groupBy("action").count().orderBy("count", ascending=False).collect()
    for row in actions:
        report += f"• {row['action']}: {row['count']:,}\\n"
    
    # Ventes
    sales = df.filter(df.action == "buy")
    if sales.count() > 0:
        revenue = sales.agg({"price": "sum"}).collect()[0][0]
        report += f"\\n3. 💰 VENTES\\n• Revenu total: {revenue:,.2f}€\\n• Nombre de ventes: {sales.count():,}\\n"
    
    # Sauvegarder le rapport
    spark.createDataFrame([(report,)]).toDF("report") \\
        .write.mode("overwrite").text(f"hdfs://namenode:9000/ecommerce/reports/daily_{yesterday}.txt")
    
    print(f"✅ Rapport généré pour {yesterday}")
    
except Exception as e:
    print(f"❌ Erreur: {e}")

spark.stop()
EOF
    """,
    dag=dag
)

# 2. Récupérer le rapport
get_report = BashOperator(
    task_id='get_report_from_hdfs',
    bash_command="""
    YESTERDAY=$(date -d "yesterday" +%Y-%m-%d)
    docker exec namenode hdfs dfs -get /ecommerce/reports/daily_${YESTERDAY}.txt /tmp/daily_report.txt 2>/dev/null || echo "Aucun rapport trouvé"
    """,
    dag=dag
)

# 3. Envoyer par email (optionnel)
send_email = EmailOperator(
    task_id='send_daily_report',
    to='your-email@example.com',
    subject='Rapport E-commerce Quotidien',
    html_content="""<h2>Rapport E-commerce Quotidien</h2>
    <p>Le rapport du jour a été généré avec succès.</p>
    <p>Connectez-vous à Airflow pour plus de détails.</p>""",
    dag=dag,
)

# 4. Nettoyer
cleanup = BashOperator(
    task_id='cleanup_tmp_files',
    bash_command='rm -f /tmp/daily_report.txt 2>/dev/null || true',
    dag=dag
)

# Ordre d'exécution
generate_report >> get_report >> send_email >> cleanup