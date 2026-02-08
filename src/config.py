"""
Configuration settings for Spark and MinIO
"""
import os
from typing import Dict, Any


class Config:
    """Configuration class for application settings"""
    
    # Spark Configuration
    SPARK_APP_NAME = "SMS Revenue Analytics"
    SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
    
    # Data paths
    DATA_DIR = os.getenv("DATA_DIR", "data")
    REF_SMS_PATH = os.getenv("REF_SMS_PATH", os.path.join(DATA_DIR, "REF_SMS"))
    REFERENCE_FILE = os.getenv("REFERENCE_FILE", os.path.join(DATA_DIR, "Ref.xlsx"))
    CSV_DATA_FILE = os.getenv("CSV_DATA_FILE", os.path.join(DATA_DIR, "REF_CBS_SMS2.csv"))
    
    # Output paths
    OUTPUT_DIR = os.getenv("OUTPUT_DIR", "output")
    
    # Checkpoint directory for Structured Streaming
    CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "checkpoints")
    
    # MinIO Configuration
    MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_BUCKET = os.getenv("MINIO_BUCKET", "sms-reports")
    MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() == "true"
    
    # Output paths in MinIO
    OUTPUT_BASE_PATH = "reports"
    
    # Column names
    COLUMN_DEBIT_AMOUNT = "DEBIT_AMOUNT_42"  # میلی ریال
    COLUMN_RECORD_DATE = "RECORD_DATE"
    COLUMN_PAYTYPE = "PAYTYPE_515"
    
    # Conversion factors
    MILLI_RIAL_TO_TOMAN = 10  # 1 میلی ریال = 0.01 ریال = 0.001 تومان (1 تومان = 10 ریال)
    # Actually: 1 میلی ریال = 0.001 ریال = 0.0001 تومان
    # Correction: 1 میلی ریال = 0.001 ریال, 1 تومان = 10 ریال
    # So: 1 میلی ریال = 0.001 / 10 = 0.0001 تومان
    # Therefore: 1 میلی ریال = 0.0001 تومان
    # To convert: میلی ریال / 10000 = تومان
    
    @staticmethod
    def get_spark_config() -> Dict[str, Any]:
        """Get Spark configuration dictionary"""
        return {
            "spark.app.name": Config.SPARK_APP_NAME,
            "spark.master": Config.SPARK_MASTER,
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
            "spark.sql.streaming.checkpointLocation": Config.CHECKPOINT_DIR,
        }
    
    @staticmethod
    def milli_rial_to_toman(milli_rial: float) -> float:
        """Convert milli-rial to toman"""
        # 1 میلی ریال = 0.001 ریال
        # 1 تومان = 10 ریال
        # بنابراین: 1 میلی ریال = 0.001 / 10 = 0.0001 تومان
        return milli_rial / 10000.0
