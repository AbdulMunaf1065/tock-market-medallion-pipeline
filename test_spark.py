from pyspark.sql import SparkSession
from datetime import datetime
import os

# Initialize Spark
spark = SparkSession.builder \
    .appName("Silver_Layer_Step_1") \
    .master("local[*]") \
    .getOrCreate()

print("\n🚀 Spark Session successfully initialized!\n")

# Let's see if it can look at your Bronze file
today_str = datetime.today().strftime('%Y-%m-%d')
input_file = f"/root/stock_pipeline/data/bronze/stocks_{today_str}.csv"

if os.path.exists(input_file):
    print(f"📖 Found raw Bronze file for today: {input_file}")
    # Read the data
    df = spark.read.option("header", "true").csv(input_file)
    print(f"📊 Total rows read by Spark: {df.count()}")
    print("\n📋 Raw Data Schema:")
    df.printSchema()
else:
    print(f"❌ Could not find the file: {input_file}")

spark.stop()
