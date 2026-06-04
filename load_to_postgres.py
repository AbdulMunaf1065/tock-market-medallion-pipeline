import psycopg2
from pyspark.sql import SparkSession
from datetime import datetime
import os

def load_to_postgres():
    today_str = datetime.today().strftime('%Y-%m-%d')
    gold_dir = f"/root/stock_pipeline/data/gold/daily_stock_summary/dt={today_str}"

    if not os.path.exists(gold_dir):
        print(f"❌ Error: Gold data not found at {gold_dir}")
        return

    # 1. Start Spark and read the Gold data
    spark = SparkSession.builder.appName("PostgresLoader").master("local[*]").getOrCreate()
    print("📖 Reading Gold Parquet data...")
    gold_df = spark.read.parquet(gold_dir)
    
    # Convert the Spark DataFrame into a list of Python rows
    records = gold_df.collect()
    spark.stop()

    # 2. Connect to PostgreSQL
    print("🔌 Connecting to PostgreSQL...")
    conn = psycopg2.connect(
        dbname="stock_db",
        user="postgres",
        host="localhost",
        port="5432"
    )
    cursor = conn.cursor()

    # 3. Insert each row into the fact_daily_metrics table
    print("💾 Loading data into fact_daily_metrics...")
    for row in records:
        cursor.execute("""
            INSERT INTO fact_daily_metrics 
            (ticker, trade_date, market_open_time, market_close_time, daily_high, daily_low, total_daily_volume)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (ticker, trade_date) 
            DO UPDATE SET 
                daily_high = EXCLUDED.daily_high,
                daily_low = EXCLUDED.daily_low,
                total_daily_volume = EXCLUDED.total_daily_volume;
        """, (row.ticker, today_str, row.market_open_time, row.market_close_time, row.daily_high, row.daily_low, row.total_daily_volume))

    # Save changes and close the connection
    conn.commit()
    cursor.close()
    conn.close()
    print("✅ Data successfully loaded into PostgreSQL Data Warehouse!")

if __name__ == "__main__":
    load_to_postgres()
