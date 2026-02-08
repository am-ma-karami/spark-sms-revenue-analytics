"""
Report 3: Maximum and Minimum revenue with 15-minute granularity per paytype
"""
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, sum as spark_sum, min as spark_min, max as spark_max, date_format, window, when
from pyspark.sql.window import Window
import logging
import time
from ..config import Config

logger = logging.getLogger(__name__)


def generate_minmax_revenue_report_streaming(streaming_df: DataFrame, spark_session) -> DataFrame:
    """
    Generate min/max revenue report with 15-minute granularity per paytype using Structured Streaming
    
    Args:
        streaming_df: Streaming DataFrame with SMS revenue data
        spark_session: SparkSession instance for memory table operations
        
    Returns:
        DataFrame with columns: RECORD_DATE, Pay type, revenue, min_revenue, max_revenue, is_peak, is_minimum (in Toman)
    """
    logger.info("Generating min/max revenue report using Structured Streaming...")
    
    # First, get revenue by window using streaming
    revenue_by_window_streaming = streaming_df \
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
        )
    
    # Write to memory first, then compute min/max using window functions
    query_name = f"report3_temp_{int(time.time() * 1000)}"
    temp_query = revenue_by_window_streaming.writeStream \
        .outputMode("complete") \
        .format("memory") \
        .queryName(query_name) \
        .trigger(once=True) \
        .start()
    
    temp_query.awaitTermination()
    
    # Get results and compute min/max using window functions
    temp_df = spark_session.table(query_name)
    window_spec = Window.partitionBy("Pay type")
    
    from pyspark.sql.functions import when
    
    minmax_revenue = temp_df \
        .withColumn(
            "min_revenue",
            spark_min("revenue").over(window_spec)
        ) \
        .withColumn(
            "max_revenue",
            spark_max("revenue").over(window_spec)
        ) \
        .withColumn(
            "is_peak",
            when(col("revenue") == col("max_revenue"), "Yes").otherwise("No")
        ) \
        .withColumn(
            "is_minimum",
            when(col("revenue") == col("min_revenue"), "Yes").otherwise("No")
        ) \
        .select(
            "RECORD_DATE",
            "Pay type",
            "revenue",
            "min_revenue",
            "max_revenue",
            "is_peak",
            "is_minimum"
        ) \
        .orderBy("RECORD_DATE", "Pay type")
    
    # Clean up
    try:
        spark_session.sql(f"DROP TABLE IF EXISTS {query_name}")
    except:
        pass
    
    return minmax_revenue


def generate_minmax_revenue_report(df: DataFrame) -> DataFrame:
    """
    Generate min/max revenue report with 15-minute granularity per paytype
    For each 15-minute window and paytype, shows the revenue along with 
    the overall min and max revenue for that paytype across all windows
    
    Args:
        df: Input DataFrame with SMS revenue data
        
    Returns:
        DataFrame with columns: RECORD_DATE, Pay type, revenue, min_revenue, max_revenue, is_peak, is_minimum (in Toman)
    """
    logger.info("Generating min/max revenue report (15-minute granularity)...")
    
    # Calculate revenue per 15-minute window per paytype
    revenue_by_window = df \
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
        )
    
    # Calculate overall min and max revenue for each paytype
    minmax_by_paytype = revenue_by_window \
        .groupBy("Pay type") \
        .agg(
            spark_min("revenue").alias("min_revenue"),
            spark_max("revenue").alias("max_revenue")
        )
    
    # Join to show min and max for each paytype at each time window
    from pyspark.sql.functions import when
    minmax_revenue = revenue_by_window \
        .withColumn("RECORD_DATE", date_format(col("time_window.start"), "yyyy/MM/dd HH:mm:ss")) \
        .join(
            minmax_by_paytype,
            "Pay type",
            "left"
        ) \
        .withColumn(
            "is_peak",
            when(col("revenue") == col("max_revenue"), "Yes").otherwise("No")
        ) \
        .withColumn(
            "is_minimum",
            when(col("revenue") == col("min_revenue"), "Yes").otherwise("No")
        ) \
        .select(
            "RECORD_DATE",
            "Pay type",
            "revenue",
            "min_revenue",
            "max_revenue",
            "is_peak",
            "is_minimum"
        ) \
        .orderBy("RECORD_DATE", "Pay type")
    
    logger.info(f"Min/Max revenue report generated with {minmax_revenue.count()} records")
    return minmax_revenue
