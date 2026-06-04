import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_timestamp

def transform_stock_data():
    # 1. Initialize a Local Spark Session
    spark = SparkSession.builder \
        .appName("StockDataSilverTransformation") \
        .master("local[*]") \
        .getOrCreate()
        
    print("Spark Session initialized successfully.")

    # 2. Dynamically get today's date to find the Bronze file
    today_str = datetime.today().strftime('%Y-%m-%d')
    input_file = f"/root/stock_pipeline/data/bronze/stocks_{today_str}.csv"
    output_dir = f"/root/stock_pipeline/data/silver/stocks/dt={today_str}"

    if not os.path.exists(input_file):
        print(f"Error: Raw file for today ({input_file}) not found.")
        return

    print(f"Reading raw data from Bronze layer: {input_file}")
    
    # 3. Read the CSV file into a Spark DataFrame
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_file)
    
    # 4. Standardize column names to snake_case and cast data types
    # Yahoo Finance columns usually look like: Datetime, Ticker, Open, High, Low, Close, Adj Close, Volume
    cleaned_df = df.withColumnRenamed("Datetime", "timestamp") \
                   .withColumnRenamed("Ticker", "ticker") \
                   .withColumnRenamed("Open", "open_price") \
                   .withColumnRenamed("High", "high_price") \
                   .withColumnRenamed("Low", "low_price") \
                   .withColumnRenamed("Close", "close_price") \
                   .withColumnRenamed("Adj Close", "adj_close_price") \
                   .withColumnRenamed("Volume", "volume")

    # Ensure the timestamp column is an actual Timestamp Type, and add an audit column
    final_df = cleaned_df.withColumn("timestamp", to_timestamp(col("timestamp"))) \
                         .withColumn("ingested_at", current_timestamp())

    print("Data Schema after transformation:")
    final_df.printSchema()

    # 5. Save the data to the Silver layer as a Parquet file
    # 'overwrite' ensures that if we run this script twice, it won't duplicate data (Idempotency)
    print(f"Writing optimized Parquet data to Silver layer...")
    final_df.write.mode("overwrite").parquet(output_dir)
    
    print(f"Successfully saved Silver data to: {output_dir}")
    
    # Stop the Spark session to free up system memory
    spark.stop()

if __name__ == "__main__":
    transform_stock_data()
