# analyse_simple.py
from pyspark.sql import SparkSession

# Initialiser Spark
spark = SparkSession.builder \
    .appName("EcommerceAnalysis") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

print("=" * 50)
print("ANALYSE E-COMMERCE AVEC SPARK SQL")
print("=" * 50)

# 1. Données brutes
print("\n1. DONNÉES BRUTES")
raw = spark.read.parquet("hdfs://namenode:9000/ecommerce/raw_data")
print(f"✅ Total événements: {raw.count():,}")
raw.createOrReplaceTempView("raw_events")

# Statistiques de base
print("\n📊 Statistiques par action:")
spark.sql("""
    SELECT action, COUNT(*) as count, AVG(price) as avg_price
    FROM raw_events 
    GROUP BY action 
    ORDER BY count DESC
""").show()

# 2. Ventes agrégées
print("\n2. VENTES AGRÉGÉES")
try:
    sales = spark.read.parquet("hdfs://namenode:9000/ecommerce/sales_aggregated")
    print(f"✅ Agrégats de vente: {sales.count():,}")
    sales.createOrReplaceTempView("sales")
    
    print("\n💰 Top produits:")
    spark.sql("""
        SELECT product, 
               SUM(total_sales) as revenue,
               SUM(purchase_count) as units_sold
        FROM sales 
        GROUP BY product 
        ORDER BY revenue DESC 
        LIMIT 10
    """).show()
except:
    print("⚠️  Pas de données de ventes")

# 3. Statistiques d'action
print("\n3. STATISTIQUES D'ACTION")
try:
    actions = spark.read.parquet("hdfs://namenode:9000/ecommerce/action_stats")
    print(f"✅ Stats d'action: {actions.count():,}")
    actions.createOrReplaceTempView("action_stats")
    
    print("\n📈 Tendances horaires:")
    spark.sql("""
        SELECT hour, 
               AVG(count) as avg_actions_per_hour,
               AVG(total_sales) as avg_revenue_per_hour
        FROM action_stats 
        GROUP BY hour 
        ORDER BY hour
    """).show()
except:
    print("⚠️  Pas de statistiques d'action")

print("\n" + "=" * 50)
print("ANALYSE TERMINÉE AVEC SUCCÈS!")
print("=" * 50)