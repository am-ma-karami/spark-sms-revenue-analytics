"""
Test script for Report 1: Daily Revenue
Uses the actual PySpark code from src/reports/daily_revenue.py
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import logging
from pyspark.sql import SparkSession
from src.config import Config
from src.data_loader import DataLoader
from src.reports.daily_revenue import generate_daily_revenue_report

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_report1():
    """Test Report 1 using the actual PySpark implementation"""
    try:
        logger.info("=" * 60)
        logger.info("Testing Report 1: Daily Revenue")
        logger.info("Using PySpark implementation from src/reports/daily_revenue.py")
        logger.info("=" * 60)
        
        # Create Spark session
        logger.info("Creating Spark session...")
        spark = SparkSession.builder \
            .appName("Test Report 1 - Daily Revenue") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        
        # Load data using DataLoader
        logger.info("Loading data...")
        data_loader = DataLoader(spark)
        df = data_loader.load_csv_data()
        
        # Show sample data
        logger.info("Sample data:")
        df.select("RECORD_DATE", "DEBIT_AMOUNT_42", "PAYTYPE_515").show(5, truncate=False)
        
        # Generate report using the actual function from src/reports
        logger.info("Generating Report 1 using generate_daily_revenue_report()...")
        daily_revenue = generate_daily_revenue_report(df)
        
        # Show results
        logger.info("Daily Revenue Report Results:")
        daily_revenue.show(50, truncate=False)
        
        # Show summary
        logger.info("Report Summary:")
        from pyspark.sql.functions import sum as spark_sum, count
        summary = daily_revenue.agg(
            count("*").alias("total_days"),
            spark_sum("revenue").alias("total_revenue")
        ).collect()[0]
        
        logger.info(f"Total days: {summary['total_days']}")
        logger.info(f"Total revenue (Toman): {summary['total_revenue']:,.2f}")
        
        # Save to output directory
        os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
        output_path = os.path.join(Config.OUTPUT_DIR, "report1_daily_revenue.csv")
        
        # Save using Spark's write method (more efficient)
        daily_revenue.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(Config.OUTPUT_DIR + "/temp_report1")
        
        # Move the CSV file to the final location
        import glob
        import shutil
        csv_files = glob.glob(Config.OUTPUT_DIR + "/temp_report1/part-*.csv")
        if csv_files:
            shutil.move(csv_files[0], output_path)
            shutil.rmtree(Config.OUTPUT_DIR + "/temp_report1")
        
        logger.info(f"\nReport saved to: {output_path}")
        if os.path.exists(output_path):
            logger.info(f"File size: {os.path.getsize(output_path):,} bytes")
        
        # Stop Spark session
        spark.stop()
        
        logger.info("\n" + "=" * 60)
        logger.info("Test completed successfully!")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.error(f"Error in test: {e}", exc_info=True)
        raise


if __name__ == "__main__":
    test_report1()
