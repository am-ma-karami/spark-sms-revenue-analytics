"""
Main entry point for SMS Revenue Analytics using Structured Streaming
"""
import logging
import os
from pyspark.sql import SparkSession
from src.config import Config
from src.streaming_data_loader import StreamingDataLoader
from src.reference_loader import ReferenceLoader
from src.minio_client import MinIOClient
from src.minio_streaming_writer import MinIOStreamingWriter
from src.reports.daily_revenue import generate_daily_revenue_report_streaming
from src.reports.revenue_by_paytype import generate_revenue_by_paytype_report_streaming
from src.reports.minmax_revenue import generate_minmax_revenue_report_streaming
from src.reports.revenue_with_count import generate_revenue_with_count_report_streaming

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_spark_session() -> SparkSession:
    """Create and configure Spark session for Structured Streaming"""
    logger.info("Creating Spark session for Structured Streaming...")
    
    spark = SparkSession.builder \
        .appName(Config.SPARK_APP_NAME) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.streaming.checkpointLocation", Config.CHECKPOINT_DIR) \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark session created successfully")
    return spark


def main():
    """Main function to generate all reports using Structured Streaming"""
    try:
        # Create Spark session
        spark = create_spark_session()
        
        # Initialize clients
        logger.info("Initializing data loaders and MinIO client...")
        streaming_loader = StreamingDataLoader(spark)
        reference_loader = ReferenceLoader(spark)
        minio_client = MinIOClient()
        minio_streaming_writer = MinIOStreamingWriter()
        
        # Create streaming source
        logger.info("Creating streaming source...")
        streaming_df = streaming_loader.create_streaming_source()
        
        # Load reference data (static)
        logger.info("Loading reference data...")
        reference_df = reference_loader.load_reference_data()
        
        # Create checkpoint directories
        os.makedirs(Config.CHECKPOINT_DIR, exist_ok=True)
        
        # Generate Report 1: Daily Revenue using Structured Streaming
        logger.info("=" * 60)
        logger.info("Generating Report 1: Daily Revenue (Structured Streaming)")
        logger.info("=" * 60)
        
        daily_revenue_streaming = generate_daily_revenue_report_streaming(streaming_df)
        
        checkpoint_path_1 = os.path.join(Config.CHECKPOINT_DIR, "report1")
        minio_streaming_writer.write_streaming_to_minio(
            daily_revenue_streaming,
            checkpoint_path_1,
            "daily_revenue.csv",
            "complete"
        )
        
        logger.info("Report 1 completed")
        
        # Generate Report 2: Revenue by Paytype (15-minute) using Structured Streaming
        logger.info("=" * 60)
        logger.info("Generating Report 2: Revenue by Paytype (15-minute granularity) - Structured Streaming")
        logger.info("=" * 60)
        
        revenue_by_paytype_streaming = generate_revenue_by_paytype_report_streaming(streaming_df)
        
        checkpoint_path_2 = os.path.join(Config.CHECKPOINT_DIR, "report2")
        minio_streaming_writer.write_streaming_to_minio(
            revenue_by_paytype_streaming,
            checkpoint_path_2,
            "revenue_by_paytype_15min.csv",
            "complete"
        )
        
        logger.info("Report 2 completed")
        
        # Generate Report 3: Min/Max Revenue using Structured Streaming
        logger.info("=" * 60)
        logger.info("Generating Report 3: Min/Max Revenue (15-minute granularity) - Structured Streaming")
        logger.info("=" * 60)
        
        minmax_revenue = generate_minmax_revenue_report_streaming(streaming_df, spark)
        
        # Save to output and MinIO
        os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
        output_file_3 = os.path.join(Config.OUTPUT_DIR, "report3_minmax_revenue_15min.csv")
        minmax_revenue.toPandas().to_csv(output_file_3, index=False)
        logger.info(f"Saved report 3 to {output_file_3}")
        
        if minio_client.available:
            minio_client.save_dataframe_as_csv(minmax_revenue, "minmax_revenue_15min.csv", spark)
        
        logger.info("Report 3 completed")
        
        # Generate Report 4: Revenue with Count using Structured Streaming
        logger.info("=" * 60)
        logger.info("Generating Report 4: Revenue with Count (15-minute granularity) - Structured Streaming")
        logger.info("=" * 60)
        
        revenue_with_count = generate_revenue_with_count_report_streaming(
            streaming_df, 
            reference_df,
            spark
        )
        
        # Save to output and MinIO
        os.makedirs(Config.OUTPUT_DIR, exist_ok=True)
        output_file_4 = os.path.join(Config.OUTPUT_DIR, "report4_revenue_with_count_15min.csv")
        revenue_with_count.toPandas().to_csv(output_file_4, index=False)
        logger.info(f"Saved report 4 to {output_file_4}")
        
        if minio_client.available:
            minio_client.save_dataframe_as_csv(revenue_with_count, "revenue_with_count_15min.csv", spark)
        
        logger.info("Report 4 completed")
        
        logger.info("=" * 60)
        logger.info("All reports generated and saved to MinIO successfully using Structured Streaming!")
        logger.info("=" * 60)
        
        # Stop Spark session
        spark.stop()
        
    except Exception as e:
        logger.error(f"Error in main execution: {e}", exc_info=True)
        raise


if __name__ == "__main__":
    main()
