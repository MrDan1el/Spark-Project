from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "spark-pipeline") -> SparkSession:
    """
    Создает Spark сессию. 
    Все конфиги (conf, packages) приходят из spark-submit (в DAG) или из переменных окружения (локально).
    """

    return SparkSession.builder.appName(app_name).getOrCreate()