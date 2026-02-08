"""
Test script for Report 2: Revenue with 15-minute granularity per paytype
Uses the actual PySpark code from src/reports/revenue_by_paytype.py
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import logging
from pyspark.sql import SparkSession
from src.config import Config
from src.data_loader import DataLoader
from src.reports.revenue_by_paytype import generate_revenue_by_paytype_report

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_report2():
    """Test Report 2 using the actual PySpark implementation"""
    try:
        logger.info("=" * 60)
        logger.info("Testing Report 2: Revenue by Paytype (15-minute granularity)")
        logger.info("Using PySpark implementation from src/reports/revenue_by_paytype.py")
        logger.info("=" * 60)
        
        # Create Spark session
        logger.info("Creating Spark session...")
        spark = SparkSession.builder \
            .appName("Test Report 2 - Revenue by Paytype") \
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
        logger.info("Generating Report 2 using generate_revenue_by_paytype_report()...")
        revenue_by_paytype = generate_revenue_by_paytype_report(df)
        
        # Show results
        logger.info("Revenue by Paytype Report Results (first 50 rows):")
        revenue_by_paytype.show(50, truncate=False)
        
        # Show summary
        logger.info("Report Summary:")
        from pyspark.sql.functions import sum as spark_sum, count, min as spark_min, max as spark_max
        
        summary = revenue_by_paytype.agg(
            count("*").alias("total_records"),
            spark_sum("revenue").alias("total_revenue"),
            spark_min("revenue").alias("min_revenue"),
            spark_max("revenue").alias("max_revenue")
        ).collect()[0]
        
        logger.info(f"Total records: {summary['total_records']}")
        logger.info(f"Total revenue (Toman): {summary['total_revenue']:,.2f}")
        logger.info(f"Min revenue per 15-min (Toman): {summary['min_revenue']:,.2f}")
        logger.info(f"Max revenue per 15-min (Toman): {summary['max_revenue']:,.2f}")
        
        # Show breakdown by paytype
        logger.info("\nBreakdown by Pay type:")
        paytype_summary = revenue_by_paytype.groupBy("Pay type").agg(
            count("*").alias("count"),
            spark_sum("revenue").alias("total_revenue")
        ).orderBy("Pay type")
        paytype_summary.show(truncate=False)
        
        # Save to output directory
        os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
        output_path = os.path.join(Config.OUTPUT_DIR, "report2_revenue_by_paytype_15min.csv")
        
        # Save using Spark's write method
        revenue_by_paytype.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(Config.OUTPUT_DIR + "/temp_report2")
        
        # Move the CSV file to the final location
        import glob
        import shutil
        csv_files = glob.glob(Config.OUTPUT_DIR + "/temp_report2/part-*.csv")
        if csv_files:
            shutil.move(csv_files[0], output_path)
            shutil.rmtree(Config.OUTPUT_DIR + "/temp_report2")
        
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
    test_report2()
