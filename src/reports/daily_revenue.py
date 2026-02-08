"""
Report 1: Daily Revenue in Toman
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum as spark_sum, date_format
import logging
from ..config import Config

logger = logging.getLogger(__name__)


def generate_daily_revenue_report_streaming(streaming_df: DataFrame) -> DataFrame:
    """
    Generate daily revenue report in Toman using Structured Streaming
    
    Args:
        streaming_df: Streaming DataFrame with SMS revenue data
        
    Returns:
        Streaming DataFrame with columns: RECORD_DATE, revenue (in Toman)
    """
    logger.info("Generating daily revenue report using Structured Streaming...")
    
    daily_revenue_streaming = streaming_df \
        .withWatermark(Config.COLUMN_RECORD_DATE, "1 day") \
        .withColumn("date", date_format(col(Config.COLUMN_RECORD_DATE), "yyyy-MM-dd")) \
        .groupBy("date") \
        .agg(
            spark_sum(Config.COLUMN_DEBIT_AMOUNT).alias("revenue_milli_rial")
        ) \
        .withColumn(
            "revenue",
            col("revenue_milli_rial") / 10000.0
        ) \
        .select(
            col("date").alias("RECORD_DATE"),
            "revenue"
        )
    
    return daily_revenue_streaming


def generate_daily_revenue_report(df: DataFrame) -> DataFrame:
    """
    Generate daily revenue report in Toman
    
    Args:
        df: Input DataFrame with SMS revenue data
        
    Returns:
        DataFrame with columns: RECORD_DATE, revenue (in Toman)
    """
    logger.info("Generating daily revenue report...")
    
    # Group by date and sum revenue
    daily_revenue = df \
        .withColumn("date", date_format(col(Config.COLUMN_RECORD_DATE), "yyyy-MM-dd")) \
        .groupBy("date") \
        .agg(
            spark_sum(Config.COLUMN_DEBIT_AMOUNT).alias("revenue_milli_rial")
        ) \
        .withColumn(
            "revenue",
            col("revenue_milli_rial") / 10000.0  # Convert milli-rial to Toman
        ) \
        .select(
            col("date").alias("RECORD_DATE"),
            "revenue"
        ) \
        .orderBy("RECORD_DATE")
    
    logger.info(f"Daily revenue report generated with {daily_revenue.count()} records")
    return daily_revenue
