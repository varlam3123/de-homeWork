from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F
from utils.functions import SCHEMA_BANK_HDFS, get_money, save_table_postgresql

spark = SparkSession.builder.appName("corporate_account") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
    .getOrCreate()

account = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Account')
operation = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Operation')
client = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Client')
rate = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Rate')


def get_corporate_account(date: str):
    account = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Account').filter(F.col('DateOpen') <= date)
    operation = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Operation').filter(F.col('DateOp') == date)
    client = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Client').filter(F.col('RegisterDate') <= date)
    rate = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Rate').filter(F.col('RateDate') <= date)

    cltWithDt = account.join(client, on='ClientID').select('AccountID', 'AccountNum', 'DateOpen', 'ClientID', 'ClientName') \
        .join(operation.select('DateOp').distinct(), how='cross')

    windowSpec = Window.partitionBy(operation.columns).orderBy(F.col('RateDate').desc())

    temporary_table = (operation.join(F.broadcast(rate), on=(operation.DateOp >= rate.RateDate) & (operation.Currency == rate.Currency))\
        .drop(rate.Currency) \
        .withColumn('row_number', F.row_number().over(windowSpec)).filter(F.col('row_number') == 1) \
        .withColumn('Amount', get_money(F.col('Amount'), F.col('Rate'))))



    corporate_account = cltWithDt \
        .join(temporary_table, on=((cltWithDt.AccountID == temporary_table.AccountDB)
                                   & (cltWithDt.DateOp == temporary_table.DateOp)), how='left') \
        .union(cltWithDt.join(temporary_table, on=((cltWithDt.AccountID == temporary_table.AccountCR)
                                                   & (cltWithDt.DateOp == temporary_table.DateOp)), how='left')) \
        .groupBy(*cltWithDt).agg(F.coalesce(F.sum('Amount'), F.lit(0)).alias('TotalAmt')) \
        .withColumnRenamed('DateOp', 'CutoffDt') \
        .filter(F.col('CutoffDt') == date)


    return corporate_account