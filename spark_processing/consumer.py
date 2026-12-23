import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, sum as _sum, count, avg, 
    when, round as _round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Constants Configuration
KAFKA_TOPIC = "ecommerce_topic"
# Automatically use localhost but extensible to docker internal
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092" 

import pandas as pd

def write_to_csv(df, epoch_id, path):
    """
    Helper function to efficiently write complete aggregations to CSV.
    Uses pandas to bypass PySpark's Winutils File locking issues during overwrite.
    """
    try:
        if not os.path.exists(path):
            os.makedirs(path)
        pdf = df.toPandas()
        pdf.to_csv(os.path.join(path, "data.csv"), index=False)
    except Exception as e:
        logger.error(f"Error writing to CSV at {path}: {e}")

def main():
    logger.info("Initializing PySpark Consumer for E-Commerce Analytics...")
    
    # ⚠️ CRITICAL FIX: Ivy cache fix using /tmp to circumvent permissions/path resolution issues
    os.environ["SPARK_LOCAL_DIRS"] = "/tmp"
    os.environ["HADOOP_HOME"] = r"C:\B.Tech\Projects\bda\ecommerce-analytics\hadoop"
    os.environ["PATH"] = os.environ["HADOOP_HOME"] + r"\bin;" + os.environ.get("PATH", "")


    
    # Spark setup incorporating the external Kafka connector package directly 
    spark = SparkSession.builder \
        .appName("EcommerceRealTimeAnalytics") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.driver.extraJavaOptions", "-Djava.io.tmpdir=/tmp") \
        .config("spark.executor.extraJavaOptions", "-Djava.io.tmpdir=/tmp") \
        .config("spark.sql.streaming.checkpointLocation", "checkpoints/") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # Defined Schema mapping generator fields
    schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("payment_method", StringType(), True),
        StructField("timestamp", TimestampType(), True)
    ])

    try:
        # Read payload from Kafka
        df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", KAFKA_TOPIC) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()

        # Parse JSON effectively and add Watermark requirement
        parsed_df = df.selectExpr("CAST(value AS STRING) as json_str") \
            .select(from_json(col("json_str"), schema).alias("data")) \
            .select("data.*") \
            .withWatermark("timestamp", "1 minute")
            
        # Add revenue extraction logic
        enriched_df = parsed_df.withColumn("revenue", col("price") * col("quantity"))

        # --------------------------------------------------------------------------------
        # A. Window-based Category Revenue Pipeline (append mode capable)
        # --------------------------------------------------------------------------------
        category_revenue = enriched_df \
            .groupBy(window(col("timestamp"), "1 minute"), col("category")) \
            .agg(_sum("revenue").alias("total_revenue")) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("category"),
                _round(col("total_revenue"), 2).alias("total_revenue")
            )

        cat_query = category_revenue.writeStream \
            .outputMode("append") \
            .format("csv") \
            .option("path", "category_sales") \
            .option("checkpointLocation", "checkpoints/category_sales") \
            .option("header", "true") \
            .start()

        # --------------------------------------------------------------------------------
        # B. Top Selling Products Pipeline (requires complete mode via foreachBatch proxy)
        # --------------------------------------------------------------------------------
        top_products = enriched_df \
            .groupBy("product_id", "category") \
            .agg(
                count("*").alias("total_orders"),
                _round(_sum("revenue"), 2).alias("total_revenue")
            )

        top_prod_query = top_products.writeStream \
            .outputMode("complete") \
            .foreachBatch(lambda df, epoch_id: write_to_csv(df, epoch_id, "top_products")) \
            .start()

        # --------------------------------------------------------------------------------
        # C. Real-time KPIs Pipeline (requires complete mode via foreachBatch proxy)
        # --------------------------------------------------------------------------------
        kpis = enriched_df \
            .agg(
                _round(_sum("revenue"), 2).alias("total_revenue_overall"),
                _round(avg("revenue"), 2).alias("average_order_value"),
                count("*").alias("total_transactions")
            )

        kpis_query = kpis.writeStream \
            .outputMode("complete") \
            .foreachBatch(lambda df, epoch_id: write_to_csv(df, epoch_id, "kpis")) \
            .start()

        # --------------------------------------------------------------------------------
        # D. Anomaly Detection Pipeline (rule-based)
        # --------------------------------------------------------------------------------
        # Flag transactions where price > 500 OR quantity > 10 (spikes)
        anomalies = enriched_df.filter((col("price") > 500) | (col("quantity") > 10))

        anomalies_query = anomalies.writeStream \
            .outputMode("append") \
            .format("csv") \
            .option("path", "anomalies") \
            .option("checkpointLocation", "checkpoints/anomalies") \
            .option("header", "true") \
            .start()

        # --------------------------------------------------------------------------------
        # E. Optional ML-ready Base Pipeline Features
        # --------------------------------------------------------------------------------
        ml_features = enriched_df.withColumn("is_high_value", when(col("revenue") > 200, 1).otherwise(0))
        
        ml_query = ml_features.writeStream \
            .outputMode("append") \
            .format("csv") \
            .option("path", "ml_features") \
            .option("checkpointLocation", "checkpoints/ml_features") \
            .option("header", "true") \
            .start()

        # Block the thread waiting for streaming computations gracefully
        spark.streams.awaitAnyTermination()

    except Exception as e:
        logger.error(f"Critical Application Error Encountered in Pipeline: {e}")

if __name__ == "__main__":
    main()
