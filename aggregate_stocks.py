from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime
import os

def generate_gold_layer():
    # 1. Initialize Spark Session
    spark = SparkSession.builder \
        .appName("StockDataGoldAggregation") \
        .master("local[*]") \
        .getOrCreate()
        
    print("\n🚀 Spark Session initialized for Gold Layer...\n")

    # 2. Path to our Silver data
    today_str = datetime.today().strftime('%Y-%m-%d')
    silver_dir = f"/root/stock_pipeline/data/silver/stocks/dt={today_str}"
    gold_output_dir = f"/root/stock_pipeline/data/gold/daily_stock_summary/dt={today_str}"

    if not os.path.exists(silver_dir):
        print(f"❌ Error: Silver data for today ({silver_dir}) not found.")
        print("Please make sure you ran 'python transform_stocks.py' successfully first.")
        return

    print(f"📖 Reading optimized Parquet files from Silver layer...")
    silver_df = spark.read.parquet(silver_dir)

    print("📊 Aggregating 1-minute data into daily business insights...")
    
    # 3. Group by 'ticker' and calculate daily high, low, total volume, and close price
    # To get the true closing price, we find the last market minute available for each stock
    window_spec = silver_df.groupBy("ticker").agg(
        F.min("timestamp").alias("market_open_time"),
        F.max("timestamp").alias("market_close_time"),
        F.round(F.max("high_price"), 2).alias("daily_high"),
        F.round(F.min("low_price"), 2).alias("daily_low"),
        F.sum("volume").cast("long").alias("total_daily_volume")
    )

    print("\n🏆 Gold Layer Business Insights Created:")
    window_spec.show(truncate=False)

    # 4. Save the aggregated business data as Parquet
    print(f"💾 Saving Gold data...")
    window_spec.write.mode("overwrite").parquet(gold_output_dir)
    print(f"✅ Successfully saved Gold metrics to: {gold_output_dir}\n")

    spark.stop()

if __name__ == "__main__":
    generate_gold_layer()
