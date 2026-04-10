import os
import sys

# Fix Windows - doit etre avant tout import pyspark
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import logging
import io
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, trim, upper, regexp_replace, when, lit
)
from minio import Minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

MINIO_CLIENT = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)

def get_spark():
    return SparkSession.builder \
        .appName("ETL_Transform") \
        .config("spark.driver.memory", "1g") \
        .config("spark.pyspark.python", sys.executable) \
        .config("spark.pyspark.driver.python", sys.executable) \
        .master("local[2]") \
        .getOrCreate()

def read_from_minio(prefix):
    objects = MINIO_CLIENT.list_objects("bronze", prefix=prefix)
    all_data = []
    for obj in objects:
        response = MINIO_CLIENT.get_object("bronze", obj.object_name)
        content = response.read().decode("utf-8")
        all_data.append(content)
        logger.info(f"Lu depuis MinIO : {obj.object_name}")
    return all_data

def save_to_silver(spark_df, name):
    pdf = spark_df.toPandas()
    csv_data = pdf.to_csv(index=False).encode("utf-8")
    filename = f"{name}/data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    MINIO_CLIENT.put_object("silver", filename, io.BytesIO(csv_data), len(csv_data), content_type="text/csv")
    logger.info(f"Sauvegarde silver/{filename} ({len(pdf)} lignes)")
    return filename

def transform_books_scraper(spark):
    logger.info("Transformation books scraper...")
    data = read_from_minio("books/")
    if not data:
        logger.warning("Aucune donnee books trouvee")
        return None
    import pandas as pd
    import io as sio
    dfs = [pd.read_csv(sio.StringIO(d)) for d in data]
    pdf = pd.concat(dfs, ignore_index=True)
    df = spark.createDataFrame(pdf)
    df = df.withColumn("title", trim(col("title"))) \
           .withColumn("price_clean", regexp_replace(col("price"), "[^0-9.]", "").cast("float")) \
           .withColumn("rating_num", when(col("rating") == "One", 1)
                                    .when(col("rating") == "Two", 2)
                                    .when(col("rating") == "Three", 3)
                                    .when(col("rating") == "Four", 4)
                                    .when(col("rating") == "Five", 5)
                                    .otherwise(0)) \
           .withColumn("in_stock", when(col("availability").contains("In stock"), True).otherwise(False)) \
           .withColumn("transformed_at", lit(datetime.now().isoformat())) \
           .drop("price", "availability", "rating") \
           .dropDuplicates(["title"])
    df.show(5, truncate=True)
    return save_to_silver(df, "books")

def transform_goodbooks(spark):
    logger.info("Transformation goodbooks CSV...")
    data = read_from_minio("csv/")
    if not data:
        logger.warning("Aucune donnee CSV trouvee")
        return None
    import pandas as pd
    import io as sio
    dfs = [pd.read_csv(sio.StringIO(d)) for d in data]
    pdf = pd.concat(dfs, ignore_index=True)
    df = spark.createDataFrame(pdf)
    df = df.select("book_id", "title", "authors", "original_publication_year",
                   "language_code", "average_rating", "ratings_count", "source") \
           .withColumn("title", trim(col("title"))) \
           .withColumn("authors", trim(col("authors"))) \
           .withColumn("average_rating", col("average_rating").cast("float")) \
           .withColumn("ratings_count", col("ratings_count").cast("integer")) \
           .withColumn("publication_year", col("original_publication_year").cast("integer")) \
           .withColumn("transformed_at", lit(datetime.now().isoformat())) \
           .drop("original_publication_year") \
           .dropDuplicates(["book_id"]) \
           .filter(col("average_rating").isNotNull())
    df.show(5, truncate=True)
    return save_to_silver(df, "goodbooks")

def transform_sqlite(spark):
    logger.info("Transformation donnees SQLite...")
    data = read_from_minio("sql/")
    if not data:
        logger.warning("Aucune donnee SQL trouvee")
        return None
    import pandas as pd
    import io as sio
    dfs = [pd.read_csv(sio.StringIO(d)) for d in data]
    pdf = pd.concat(dfs, ignore_index=True)
    df = spark.createDataFrame(pdf)
    df = df.withColumn("title", trim(col("title"))) \
           .withColumn("author", trim(col("author"))) \
           .withColumn("language", upper(col("language"))) \
           .withColumn("transformed_at", lit(datetime.now().isoformat())) \
           .dropDuplicates(["id"])
    df.show(5, truncate=True)
    return save_to_silver(df, "sqlite")

if __name__ == "__main__":
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    logger.info("Demarrage des transformations PySpark...")
    r1 = transform_books_scraper(spark)
    r2 = transform_goodbooks(spark)
    r3 = transform_sqlite(spark)
    spark.stop()
    print(f"\nResultats :")
    print(f"  Books scraper -> silver/{r1}")
    print(f"  GoodBooks CSV -> silver/{r2}")
    print(f"  SQLite        -> silver/{r3}")
