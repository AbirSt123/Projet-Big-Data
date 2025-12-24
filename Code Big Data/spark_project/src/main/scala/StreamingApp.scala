import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.DataFrame

object StreamingApp {
  def main(args: Array[String]): Unit = {
    
    val spark = SparkSession.builder
      .appName("EcommerceStreaming")
      .config("spark.sql.streaming.checkpointLocation", "/opt/spark-checkpoints")
      .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
      .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val schema = new StructType()
      .add("user", StringType)
      .add("product", StringType)
      .add("action", StringType)
      .add("price", DoubleType)
      .add("timestamp", LongType)

    val df = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "kafka:9092")
      .option("subscribe", "ecommerce_events")
      .option("startingOffsets", "latest")
      .load()
      .selectExpr("CAST(value AS STRING) as json")
      .select(from_json(col("json"), schema).as("data"))
      .select("data.*")
      .withColumn("processing_timestamp", current_timestamp())
      .withColumn("date", date_format(col("processing_timestamp"), "yyyy-MM-dd"))
      .withColumn("hour", date_format(col("processing_timestamp"), "HH"))

    // 1. ÉCRITURE DES DONNÉES BRUTES DANS HDFS
    val rawDataQuery = df.writeStream
      .outputMode("append")
      .format("parquet")
      .option("path", "hdfs://namenode:9000/ecommerce/raw_data")
      .option("checkpointLocation", "/opt/spark-checkpoints/hdfs_raw_checkpoint")
      .partitionBy("date", "hour", "action")
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .start()

    // 2. AFFICHAGE DES DONNÉES BRUTES EN CONSOLE
    val rawConsoleQuery = df
      .select("user", "product", "action", "price", "date", "hour", "processing_timestamp")
      .writeStream
      .outputMode("append")
      .format("console")
      .option("truncate", "false")
      .option("numRows", 10)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .start()

    // 3. TRANSFORMATION pour les ventes
    val salesStream = df
      .filter($"action" === "buy")
      .withWatermark("processing_timestamp", "10 minutes") 
      .groupBy("product", "date", "hour")
      .agg(
        sum("price").alias("total_sales"),
        count("*").alias("purchase_count"),
        avg("price").alias("average_price")
      )

    // 4. ÉCRITURE DES VENTES AGRÉGÉES DANS HDFS - USING foreachBatch
    val salesQuery = salesStream.writeStream
      .outputMode("update")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        // Append to HDFS (each batch creates new files)
        batchDF
          .withColumn("batch_id", lit(batchId))
          .write
          .mode("append")
          .partitionBy("date", "hour")
          .parquet("hdfs://namenode:9000/ecommerce/sales_aggregated")
      }
      .option("checkpointLocation", "/opt/spark-checkpoints/hdfs_sales_checkpoint")
      .trigger(Trigger.ProcessingTime("1 minute"))
      .start()

    // 5. AFFICHAGE DES STATISTIQUES EN CONSOLE (update mode)
    val statsConsoleQuery = salesStream
      .select("product", "date", "hour", "total_sales", "purchase_count", "average_price")
      .writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    // 6. STATISTIQUES PAR ACTION - USING approx_count_distinct instead of countDistinct
    val actionStats = df
      .withWatermark("processing_timestamp", "10 minutes")
      .groupBy("action", "date", "hour")
      .agg(
        count("*").alias("count"),
        approx_count_distinct("user").alias("unique_users"), 
        approx_count_distinct("product").alias("unique_products"), 
        sum(when(col("action") === "buy", col("price"))).alias("total_sales")
      )
    
    // 7. ÉCRITURE DES STATISTIQUES PAR ACTION DANS HDFS - USING foreachBatch
    val actionHDFSQuery = actionStats.writeStream
      .outputMode("update")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>
        // Append to HDFS
        batchDF
          .withColumn("batch_id", lit(batchId))
          .write
          .mode("append")
          .partitionBy("date", "hour", "action")
          .parquet("hdfs://namenode:9000/ecommerce/action_stats")
      }
      .option("checkpointLocation", "/opt/spark-checkpoints/hdfs_action_checkpoint")
      .trigger(Trigger.ProcessingTime("1 minute"))
      .start()

    // 8. AFFICHAGE DES STATISTIQUES PAR ACTION EN CONSOLE
    val actionConsoleQuery = actionStats
      .select("action", "date", "hour", "count", "unique_users", "total_sales")
      .writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .trigger(Trigger.ProcessingTime("15 seconds"))
      .start()

    println("=" * 70)
    println("STREAMING VERS HDFS ACTIVÉ!")
    println("=" * 70)
    println("Données brutes: hdfs://namenode:9000/ecommerce/raw_data")
    println("Ventes agrégées: hdfs://namenode:9000/ecommerce/sales_aggregated")
    println("Statistiques actions: hdfs://namenode:9000/ecommerce/action_stats")
    println("=" * 70)
    println("CONSOLE 1: 10 derniers événements bruts (par lot)")
    println("CONSOLE 2: Statistiques des ventes (mode update)")
    println("CONSOLE 3: Statistiques par action (mode update)")
    println("=" * 70)

    // Start all queries
    spark.streams.awaitAnyTermination()
  }
}