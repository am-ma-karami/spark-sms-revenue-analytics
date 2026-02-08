"""
Streaming data loader for SMS revenue data using Structured Streaming
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import logging
from .config import Config

logger = logging.getLogger(__name__)


class StreamingDataLoader:
    """Load and prepare SMS revenue data using Structured Streaming"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.streaming_df = None
    
    def create_streaming_source(self, file_path: str = None):
        """
        Create streaming source from CSV file
        For Structured Streaming, we need to read from a directory, not a file.
        So we first load the file as batch, then create a streaming view.
        
        Args:
            file_path: Path to CSV file (default: from Config.CSV_DATA_FILE)
        
        Returns:
            Streaming DataFrame
        """
        import os
        import tempfile
        import shutil
        
        if file_path is None:
            file_path = Config.CSV_DATA_FILE
        
        logger.info(f"Creating streaming source from: {file_path}")
        
        # Define schema for better performance
        schema = StructType([
            StructField("ROAMSTATE_519", IntegerType(), True),
            StructField("CUST_LOCAL_START_DATE_15", StringType(), True),
            StructField("CDR_ID_1", StringType(), True),
            StructField("CDR_SUB_ID_2", IntegerType(), True),
            StructField("CDR_TYPE_3", StringType(), True),
            StructField("SPLIT_CDR_REASON_4", StringType(), True),
            StructField("RECORD_DATE", StringType(), True),
            StructField("PAYTYPE_515", IntegerType(), True),
            StructField("DEBIT_AMOUNT_42", DoubleType(), True),
            StructField("SERVICEFLOW_498", IntegerType(), True),
            StructField("EVENTSOURCE_CATE_17", StringType(), True),
            StructField("USAGE_SERVICE_TYPE_19", IntegerType(), True),
            StructField("SPECIALNUMBERINDICATOR_534", DoubleType(), True),
            StructField("BE_ID_30", DoubleType(), True),
            StructField("CALLEDPARTYIMSI_495", StringType(), True),
            StructField("CALLINGPARTYIMSI_494", StringType(), True),
        ])
        
        # For Structured Streaming, we need a directory, not a file
        # Create a temporary directory and copy the file there
        import os
        import shutil
        
        temp_streaming_dir = os.path.join(Config.DATA_DIR, "streaming_input")
        # Remove old directory if exists
        if os.path.exists(temp_streaming_dir):
            shutil.rmtree(temp_streaming_dir)
        os.makedirs(temp_streaming_dir, exist_ok=True)
        
        # Copy CSV file to streaming directory with a new name
        streaming_file_path = os.path.join(temp_streaming_dir, "data.csv")
        shutil.copy2(file_path, streaming_file_path)
        
        logger.info(f"Copied file to streaming directory: {temp_streaming_dir}")
        
        # Create streaming DataFrame from directory (use absolute path)
        abs_streaming_dir = os.path.abspath(temp_streaming_dir)
        self.streaming_df = self.spark.readStream \
            .option("header", "true") \
            .option("inferSchema", "false") \
            .schema(schema) \
            .csv(abs_streaming_dir)
        
        # Convert RECORD_DATE to timestamp
        self.streaming_df = self.streaming_df.withColumn(
            Config.COLUMN_RECORD_DATE,
            to_timestamp(col(Config.COLUMN_RECORD_DATE), "yyyy/MM/dd HH:mm:ss")
        )
        
        # Filter out null values for required columns
        self.streaming_df = self.streaming_df.filter(
            col(Config.COLUMN_RECORD_DATE).isNotNull() &
            col(Config.COLUMN_DEBIT_AMOUNT).isNotNull() &
            col(Config.COLUMN_PAYTYPE).isNotNull()
        )
        
        logger.info("Streaming source created successfully")
        return self.streaming_df
    
    def get_streaming_dataframe(self):
        """Get the streaming DataFrame"""
        if self.streaming_df is None:
            raise ValueError("Streaming source not created. Call create_streaming_source() first.")
        return self.streaming_df
