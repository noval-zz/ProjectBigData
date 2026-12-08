from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "YouTube_BigData_ETL",
    driver_memory: str = "10g",
) -> SparkSession:
    """Membuat dan mengonfigurasi SparkSession yang optimal untuk Google Colab."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
