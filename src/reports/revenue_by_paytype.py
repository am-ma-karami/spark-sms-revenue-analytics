"""
Report 2: Revenue with 15-minute granularity per paytype
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum as spark_sum, date_format, window
import logging
from ..config import Config

logger = logging.getLogger(__name__)


def generate_revenue_by_paytype_report_streaming(streaming_df: DataFrame) -> DataFrame:
    """
    Generate revenue report with 15-minute granularity per paytype using Structured Streaming
    
    Args:
        streaming_df: Streaming DataFrame with SMS revenue data
        
    Returns:
        Streaming DataFrame with columns: RECORD_DATE, Pay type, revenue (in Toman)
    """
    logger.info("Generating revenue by paytype report using Structured Streaming...")
    
    revenue_by_paytype_streaming = streaming_df \
        .withWatermark(Config.COLUMN_RECORD_DATE, "1 day") \
        .groupBy(
            window(col(Config.COLUMN_RECORD_DATE), "15 minutes").alias("time_window"),
            col(Config.COLUMN_PAYTYPE).alias("Pay type")
        ) \
        .agg(
            spark_sum(Config.COLUMN_DEBIT_AMOUNT).alias("revenue_milli_rial")
        ) \
        .withColumn(
            "revenue",
            col("revenue_milli_rial") / 10000.0
        ) \
        .withColumn(
            "RECORD_DATE",
            date_format(col("time_window.start"), "yyyy/MM/dd HH:mm:ss")
        ) \
        .select(
            "RECORD_DATE",
            "Pay type",
            "revenue"
        )
    
    return revenue_by_paytype_streaming


def generate_revenue_by_paytype_report(df: DataFrame) -> DataFrame:
    """
    Generate revenue report with 15-minute granularity per paytype
    
    Args:
        df: Input DataFrame with SMS revenue data
        
    Returns:
        DataFrame with columns: RECORD_DATE, Pay type, revenue (in Toman)
    """
    logger.info("Generating revenue by paytype report (15-minute granularity)...")
    
    # Create 15-minute windows
    revenue_by_paytype = df \
        .groupBy(
            window(col(Config.COLUMN_RECORD_DATE), "15 minutes").alias("time_window"),
            col(Config.COLUMN_PAYTYPE).alias("Pay type")
        ) \
        .agg(
            spark_sum(Config.COLUMN_DEBIT_AMOUNT).alias("revenue_milli_rial")
        ) \
        .withColumn(
            "revenue",
            col("revenue_milli_rial") / 10000.0  # Convert milli-rial to Toman
        ) \
        .withColumn(
            "RECORD_DATE",
            date_format(col("time_window.start"), "yyyy/MM/dd HH:mm:ss")
        ) \
        .select(
            "RECORD_DATE",
            "Pay type",
            "revenue"
        ) \
        .orderBy("RECORD_DATE", "Pay type")
    
    logger.info(f"Revenue by paytype report generated with {revenue_by_paytype.count()} records")
    return revenue_by_paytype
