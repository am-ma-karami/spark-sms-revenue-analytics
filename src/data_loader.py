"""
Data loader for SMS revenue data
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, when
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import logging
from .config import Config

logger = logging.getLogger(__name__)


class DataLoader:
    """Load and prepare SMS revenue data"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.df = None
    
    def load_csv_data(self, file_path: str = None):
        """
        Load CSV data from data folder
        
        Args:
            file_path: Path to CSV file (default: from Config.CSV_DATA_FILE)
        """
        if file_path is None:
            file_path = Config.CSV_DATA_FILE
        
        logger.info(f"Loading data from: {file_path}")
        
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
        
        # Load CSV with schema
        self.df = self.spark.read \
            .option("header", "true") \
            .option("inferSchema", "false") \
            .schema(schema) \
            .csv(file_path)
        
        # Convert RECORD_DATE to timestamp
        self.df = self.df.withColumn(
            Config.COLUMN_RECORD_DATE,
            to_timestamp(col(Config.COLUMN_RECORD_DATE), "yyyy/MM/dd HH:mm:ss")
        )
        
        # Filter out null values for required columns
        self.df = self.df.filter(
            col(Config.COLUMN_RECORD_DATE).isNotNull() &
            col(Config.COLUMN_DEBIT_AMOUNT).isNotNull() &
            col(Config.COLUMN_PAYTYPE).isNotNull()
        )
        
        logger.info(f"Loaded {self.df.count()} records")
        return self.df
    
    def get_dataframe(self):
        """Get the loaded DataFrame"""
        if self.df is None:
            raise ValueError("Data not loaded. Call load_csv_data() first.")
        return self.df
