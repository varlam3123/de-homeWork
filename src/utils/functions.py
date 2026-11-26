import os
from datetime import date

from pyspark.sql import DataFrame, Column
from pyspark.sql import functions as F
from pyspark.sql.catalog import Column


def get_money(col1: Column, col2: Column):
    return F.regexp_replace(col1, ",", ".").cast("double") * F.regexp_replace(col2, ",", ".").cast("double")


def save_table_postgresql(df: DataFrame, nameTable: str, connection_properties: dict, host: str, port, database):
    df.write.jdbc(
        url=f"jdbc:postgresql://{host}:{port}/{database}",
        mode='overwrite',
        table=f'SchemaBank.{nameTable}',
        properties=connection_properties
    )

def save_part_parquet(df: DataFrame, path: str, col_part: Column, numPartitions: int):
    return df.repartition(numPartitions, col_part) \
        .write \
        .mode('overwrite') \
        .partitionBy(col_part) \
        .parquet(path)

SCHEMA_BANK_HDFS = f"{os.getenv('HDFS_URI', 'hdfs://namenode:9000').rstrip('/')}/SchemaBank"