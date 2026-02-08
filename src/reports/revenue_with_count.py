"""
Report 4: Revenue and record count with 15-minute granularity per paytype (with paytype names)
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum as spark_sum, count, date_format, window
import logging
import time
from ..config import Config

logger = logging.getLogger(__name__)


def generate_revenue_with_count_report_streaming(
    streaming_df: DataFrame, 
    reference_df: DataFrame,
    spark_session
) -> DataFrame:
    """
    Generate revenue and record count report with 15-minute granularity per paytype using Structured Streaming
    
    Args:
        streaming_df: Streaming DataFrame with SMS revenue data
        reference_df: Reference DataFrame with paytype mapping
        spark_session: SparkSession instance for memory table operations
        
    Returns:
        DataFrame with columns: RECORD_DATE, Pay type, Record_Count, revenue (in Toman)
    """
    logger.info("Generating revenue with count report using Structured Streaming...")
    
    # First, aggregate using streaming
    revenue_with_count_streaming = streaming_df \
        .withWatermark(Config.COLUMN_RECORD_DATE, "1 day") \
        .groupBy(
            window(col(Config.COLUMN_RECORD_DATE), "15 minutes").alias("time_window"),
            col(Config.COLUMN_PAYTYPE).alias("paytype_code")
        ) \
        .agg(
            spark_sum(Config.COLUMN_DEBIT_AMOUNT).alias("revenue_milli_rial"),
            count("*").alias("Record_Count")
        ) \
        .withColumn(
            "revenue",
            col("revenue_milli_rial") / 10000.0
        ) \
        .withColumn(
            "RECORD_DATE",
            date_format(col("time_window.start"), "yyyy/MM/dd HH:mm:ss")
        )
    
    # Write to memory first
    query_name = f"report4_temp_{int(time.time() * 1000)}"
    temp_query = revenue_with_count_streaming.writeStream \
        .outputMode("complete") \
        .format("memory") \
        .queryName(query_name) \
        .trigger(once=True) \
        .start()
    
    temp_query.awaitTermination()
    
    # Get results and join with reference data (both are batch DataFrames now)
    temp_df = spark_session.table(query_name)
    revenue_with_count = temp_df \
        .join(
            reference_df,
            temp_df.paytype_code == reference_df.paytype_code,
            "left"
        ) \
        .select(
            "RECORD_DATE",
            col("paytype_name").alias("Pay type"),
            "Record_Count",
            "revenue"
        ) \
        .orderBy("RECORD_DATE", "Pay type")
    
    # Clean up
    try:
        spark_session.sql(f"DROP TABLE IF EXISTS {query_name}")
    except:
        pass
    
    return revenue_with_count


def generate_revenue_with_count_report(df: DataFrame, reference_df: DataFrame) -> DataFrame:
    """
    Generate revenue and record count report with 15-minute granularity per paytype
    Uses reference data to map paytype codes to names (Prepaid/Postpaid)
    
    Args:
        df: Input DataFrame with SMS revenue data
        reference_df: Reference DataFrame with paytype mapping
        
    Returns:
        DataFrame with columns: RECORD_DATE, Pay type, Record_Count, revenue (in Toman)
    """
    logger.info("Generating revenue with count report (15-minute granularity with paytype names)...")
    
    # Create 15-minute windows and aggregate
    revenue_with_count = df \
        .groupBy(
            window(col(Config.COLUMN_RECORD_DATE), "15 minutes").alias("time_window"),
            col(Config.COLUMN_PAYTYPE).alias("paytype_code")
        ) \
        .agg(
            spark_sum(Config.COLUMN_DEBIT_AMOUNT).alias("revenue_milli_rial"),
            count("*").alias("Record_Count")
        ) \
        .withColumn(
            "revenue",
            col("revenue_milli_rial") / 10000.0  # Convert milli-rial to Toman
        )
    
    # Join with reference data to get paytype names
    revenue_with_count = revenue_with_count \
        .join(
            reference_df,
            revenue_with_count.paytype_code == reference_df.paytype_code,
            "left"
        ) \
        .withColumn(
            "RECORD_DATE",
            date_format(col("time_window.start"), "yyyy/MM/dd HH:mm:ss")
        ) \
        .select(
            "RECORD_DATE",
            col("paytype_name").alias("Pay type"),
            "Record_Count",
            "revenue"
        ) \
        .orderBy("RECORD_DATE", "Pay type")
    
    logger.info(f"Revenue with count report generated with {revenue_with_count.count()} records")
    return revenue_with_count
