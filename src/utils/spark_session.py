from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "spark-pipeline", log_level: str = "WARN") -> SparkSession:
    """Создает Spark сессию app_name c log_level=WARN по умолчанию. 
    Все конфиги (conf, packages) приходят из spark-submit (в DAG)."""

    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel(log_level)
    
    return spark