import os
from datetime import datetime
import yfinance as yf

def extract_stock_data():
    # 1. Define the stocks we want to track (Tech Giants)
    tickers = ["AAPL", "MSFT", "GOOGL", "AMZN"]
    
    # 2. Set the data landing path (Bronze Layer inside native WSL)
    output_dir = os.path.expanduser("~/stock_pipeline/data/bronze")
    os.makedirs(output_dir, exist_ok=True)
    
    # Use today's date to name the file dynamically
    today_str = datetime.today().strftime('%Y-%m-%d')
    output_file = os.path.join(output_dir, f"stocks_{today_str}.csv")
    
    print(f"Starting data extraction for {today_str}...")
    
    # 3. Fetch data from Yahoo Finance API (1 day of data with 1-minute intervals)
    try:
        data = yf.download(
            tickers=tickers, 
            period="1d", 
            interval="1m", 
            group_by="ticker"
        )
        
        if data.empty:
            print("No data found for today (The stock market might be closed right now).")
            return
        
        # 4. Clean up the multi-index columns so PySpark can read it easily
        flattened_df = data.stack(level=0, future_stack=True).reset_index()
        flattened_df.rename(columns={'level_1': 'Ticker'}, inplace=True)
        
        # 5. Save raw data to our local Data Lake (Bronze Layer)
        flattened_df.to_csv(output_file, index=False)
        print(f"Successfully saved raw stock data to: {output_file}")
        
    except Exception as e:
        print(f"An error occurred: {e}")

if __name__ == "__main__":
    extract_stock_data()
