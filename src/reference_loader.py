"""
Reference data loader for paytype mapping
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import logging
import os
from .config import Config

logger = logging.getLogger(__name__)


class ReferenceLoader:
    """Load reference data for paytype mapping"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.reference_df = None
    
    def load_reference_data(self, file_path: str = None):
        """
        Load reference Excel file for paytype mapping
        
        Args:
            file_path: Path to Excel file (default: Ref.xlsx)
        """
        if file_path is None:
            file_path = Config.REFERENCE_FILE
        
        logger.info(f"Loading reference data from: {file_path}")
        
        # Try to load from CSV first (if exists), otherwise use Excel
        csv_path = file_path.replace('.xlsx', '.csv').replace('.xls', '.csv')
        
        if os.path.exists(csv_path):
            # Load from CSV using Spark (no pandas needed)
            self.reference_df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .csv(csv_path)
        else:
            # Read Excel file using pandas (outside Spark context to avoid serialization)
            import pandas as pd
            pandas_df = pd.read_excel(file_path)
            
            # Extract data as simple Python types
            paytype_codes = [int(x) for x in pandas_df['PayType'].tolist()]
            paytype_names = [str(x) for x in pandas_df['value'].tolist()]
            
            # Create simple list of tuples
            data = list(zip(paytype_codes, paytype_names))
            
            # Create Spark DataFrame using parallelize with simple data
            from pyspark.sql.types import StructType, StructField, IntegerType, StringType
            
            schema = StructType([
                StructField("PayType", IntegerType(), True),
                StructField("value", StringType(), True)
            ])
            
            rdd = self.spark.sparkContext.parallelize(data)
            self.reference_df = self.spark.createDataFrame(rdd, schema)
        
        # Rename columns for consistency
        self.reference_df = self.reference_df \
            .withColumnRenamed("PayType", "paytype_code") \
            .withColumnRenamed("value", "paytype_name")
        
        logger.info(f"Loaded {self.reference_df.count()} reference records")
        logger.info("Reference mapping:")
        self.reference_df.show()
        
        return self.reference_df
    
    def get_reference_df(self):
        """Get the loaded reference DataFrame"""
        if self.reference_df is None:
            raise ValueError("Reference data not loaded. Call load_reference_data() first.")
        return self.reference_df
