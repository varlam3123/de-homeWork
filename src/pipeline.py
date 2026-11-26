import argparse
import os
from datetime import date
from corporate_info import get_corporate_info
from corporate_account import get_corporate_account
from corporate_payments import get_corporate_payments
from utils.functions import save_table_postgresql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from utils.functions import SCHEMA_BANK_HDFS


def parse_date_range():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="Начало периода (ГГГГ-ММ-ДД)")
    args = parser.parse_args()
    return args.date


def main():
    date = parse_date_range()
    spark = (
        SparkSession.builder.appName("de-homework-research")
        .config("spark.master", os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")
        .getOrCreate()
    )

    corporate_account = get_corporate_account(date)
    corporate_info = get_corporate_info(date)
    corporate_payments = get_corporate_payments(date)

    props = {
        "user": os.getenv("PGUSER", "postgres"),
        "password": os.getenv("PGPASSWORD", "de-school"),
        "driver": "org.postgresql.Driver",
    }
    host = os.getenv("PGHOST", "postgres")
    port = os.getenv("PGPORT", "5432")
    database = os.getenv("PGDATABASE", "postgres")

    save_table_postgresql(corporate_account, f'corporate_account_{date:%Y_%m_%d}', props, host=host, port=port, database=database)
    save_table_postgresql(corporate_info, f'corporate_info_{date:%Y_%m_%d}', props, host=host, port=port, database=database)
    save_table_postgresql(corporate_payments, f'corporate_payments_{date:%Y_%m_%d}', props, host=host, port=port, database=database)




if __name__ == "__main__":
    main()
