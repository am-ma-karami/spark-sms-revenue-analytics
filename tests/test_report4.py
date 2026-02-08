"""
Test script for Report 4: Revenue and record count with 15-minute granularity per paytype
Uses the actual PySpark code from src/reports/revenue_with_count.py
"""
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import logging
from pyspark.sql import SparkSession
from src.config import Config
from src.data_loader import DataLoader
from src.reference_loader import ReferenceLoader
from src.reports.revenue_with_count import generate_revenue_with_count_report

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def test_report4():
    """Test Report 4 using the actual PySpark implementation"""
    try:
        logger.info("=" * 60)
        logger.info("Testing Report 4: Revenue with Count (15-minute granularity)")
        logger.info("Using PySpark implementation from src/reports/revenue_with_count.py")
        logger.info("=" * 60)
        
        # Create Spark session
        logger.info("Creating Spark session...")
        spark = SparkSession.builder \
            .appName("Test Report 4 - Revenue with Count") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        
        # Load data using DataLoader
        logger.info("Loading data...")
        data_loader = DataLoader(spark)
        df = data_loader.load_csv_data()
        
        # Load reference data
        logger.info("Loading reference data...")
        reference_loader = ReferenceLoader(spark)
        reference_df = reference_loader.load_reference_data()
        
        # Show sample data
        logger.info("Sample data:")
        df.select("RECORD_DATE", "DEBIT_AMOUNT_42", "PAYTYPE_515").show(5, truncate=False)
        
        logger.info("Reference data (paytype mapping):")
        reference_df.show(truncate=False)
        
        # Generate report using the actual function from src/reports
        logger.info("Generating Report 4 using generate_revenue_with_count_report()...")
        revenue_with_count = generate_revenue_with_count_report(df, reference_df)
        
        # Show results
        logger.info("Revenue with Count Report Results (first 50 rows):")
        revenue_with_count.show(50, truncate=False)
        
        # Show summary
        logger.info("Report Summary:")
        from pyspark.sql.functions import sum as spark_sum, count, min as spark_min, max as spark_max
        
        summary = revenue_with_count.agg(
            count("*").alias("total_records"),
            spark_sum("revenue").alias("total_revenue"),
            spark_sum("Record_Count").alias("total_record_count"),
            spark_min("revenue").alias("min_revenue"),
            spark_max("revenue").alias("max_revenue")
        ).collect()[0]
        
        logger.info(f"Total records: {summary['total_records']}")
        logger.info(f"Total revenue (Toman): {summary['total_revenue']:,.2f}")
        logger.info(f"Total record count: {summary['total_record_count']:,}")
        logger.info(f"Min revenue per 15-min (Toman): {summary['min_revenue']:,.2f}")
        logger.info(f"Max revenue per 15-min (Toman): {summary['max_revenue']:,.2f}")
        
        # Show breakdown by paytype
        logger.info("\nBreakdown by Pay type:")
        paytype_summary = revenue_with_count.groupBy("Pay type").agg(
            count("*").alias("count"),
            spark_sum("revenue").alias("total_revenue"),
            spark_sum("Record_Count").alias("total_record_count"),
            spark_sum("Record_Count") / spark_sum("revenue").alias("avg_records_per_toman")
        ).orderBy("Pay type")
        paytype_summary.show(truncate=False)
        
        # Show some examples
        logger.info("\nSample records showing revenue and record count:")
        revenue_with_count.show(20, truncate=False)
        
        # Save to output directory
        os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
        output_path = os.path.join(Config.OUTPUT_DIR, "report4_revenue_with_count_15min.csv")
        
        # Save using Spark's write method
        revenue_with_count.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(Config.OUTPUT_DIR + "/temp_report4")
        
        # Move the CSV file to the final location
        import glob
        import shutil
        csv_files = glob.glob(Config.OUTPUT_DIR + "/temp_report4/part-*.csv")
        if csv_files:
            shutil.move(csv_files[0], output_path)
            shutil.rmtree(Config.OUTPUT_DIR + "/temp_report4")
        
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
    test_report4()
