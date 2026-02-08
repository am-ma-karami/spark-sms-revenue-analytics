"""
Test script for Report 3: Min/Max Revenue with 15-minute granularity per paytype
Uses the actual PySpark code from src/reports/minmax_revenue.py
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import logging
from pyspark.sql import SparkSession
from src.config import Config
from src.data_loader import DataLoader
from src.reports.minmax_revenue import generate_minmax_revenue_report

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_report3():
    """Test Report 3 using the actual PySpark implementation"""
    try:
        logger.info("=" * 60)
        logger.info("Testing Report 3: Min/Max Revenue (15-minute granularity)")
        logger.info("Using PySpark implementation from src/reports/minmax_revenue.py")
        logger.info("=" * 60)
        
        # Create Spark session
        logger.info("Creating Spark session...")
        spark = SparkSession.builder \
            .appName("Test Report 3 - Min/Max Revenue") \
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
        logger.info("Generating Report 3 using generate_minmax_revenue_report()...")
        minmax_revenue = generate_minmax_revenue_report(df)
        
        # Show results
        logger.info("Min/Max Revenue Report Results (first 50 rows):")
        minmax_revenue.show(50, truncate=False)
        
        # Show summary
        logger.info("Report Summary:")
        from pyspark.sql.functions import count
        
        summary = minmax_revenue.agg(
            count("*").alias("total_records")
        ).collect()[0]
        
        logger.info(f"Total records: {summary['total_records']}")
        
        # Show breakdown by paytype
        logger.info("\nBreakdown by Pay type:")
        from pyspark.sql.functions import min as spark_min, max as spark_max
        paytype_summary = minmax_revenue.groupBy("Pay type").agg(
            count("*").alias("count"),
            spark_min("min_revenue").alias("overall_min_revenue"),
            spark_max("max_revenue").alias("overall_max_revenue")
        ).orderBy("Pay type")
        paytype_summary.show(truncate=False)
        
        # Show some examples
        logger.info("\nSample records showing min and max revenue:")
        minmax_revenue.show(20, truncate=False)
        
        # Save to output directory
        os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
        output_path = os.path.join(Config.OUTPUT_DIR, "report3_minmax_revenue_15min.csv")
        
        # Save using Spark's write method
        minmax_revenue.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(Config.OUTPUT_DIR + "/temp_report3")
        
        # Move the CSV file to the final location
        import glob
        import shutil
        csv_files = glob.glob(Config.OUTPUT_DIR + "/temp_report3/part-*.csv")
        if csv_files:
            shutil.move(csv_files[0], output_path)
            shutil.rmtree(Config.OUTPUT_DIR + "/temp_report3")
        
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
    test_report3()
