
from pyspark.sql import SparkSession


def get_spark_session(app_name="DataPulse"):

    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


if __name__ == "__main__":
    spark = get_spark_session()

    print("Spark version:", spark.version)

    spark.range(10).show()

    spark.stop()
