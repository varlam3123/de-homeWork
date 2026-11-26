from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F
from utils.functions import SCHEMA_BANK_HDFS, get_money, save_table_postgresql
from sources.Account import is_legal_entity, is_individual_entrepreneur
import os
import sys


os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


spark = SparkSession.builder.appName("corporate_payments") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3")\
    .getOrCreate()


def get_corporate_payments(date: str):
    account = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Account').filter(F.col('DateOpen') <= date)
    operation = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Operation').filter(F.col('DateOp') == date)
    client = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Client').filter(F.col('RegisterDate') <= date)
    rate = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/Rate').filter(F.col('RateDate') <= date)
    calculation_params_tech = spark.read.parquet(f'{SCHEMA_BANK_HDFS}/calculation_params_tech')

    cars = [row.value for row in calculation_params_tech.filter(F.col('params') == 'cars').select('value').collect()]
    products = [row.value for row in calculation_params_tech.filter(F.col('params') == 'products').select('value').collect()]

    windowSpec = Window.partitionBy(operation.columns).orderBy(F.col('RateDate').desc())
    cltWithDt = account.join(client, on='ClientID').select('AccountID', 'AccountNum', 'Type', 'ClientID') \
        .join(operation.select(F.col('DateOp').alias('CutoffDt')).distinct(), how='cross')

    temporary_table = operation.join(F.broadcast(rate),on=(operation.DateOp >= rate.RateDate) & (operation.Currency == rate.Currency)) \
        .drop(rate.Currency) \
        .withColumn('row_number', F.row_number().over(windowSpec)).filter(F.col('row_number') == 1) \
        .withColumn('Amount', get_money(F.col('Amount'), F.col('Rate')))
    credit_account = account.select(F.col('AccountID').alias('AccountCR'), F.col('AccountNum').alias('CreditAccountNum'), \
        F.col('ClientID')).join(client.select('ClientID', F.col('Type').alias('TypeCR')), on='ClientID') \
        .withColumnRenamed('ClientID', 'ClientCR')
    debit_account = account.select(F.col('AccountID').alias('AccountDB'), F.col('AccountNum').alias('DebitAccountNum'))
    corporate_payments = cltWithDt.join(temporary_table, on=((cltWithDt.AccountID == temporary_table.AccountDB)
                                                            & (cltWithDt.CutoffDt == temporary_table.DateOp)), how='left') \
        .union(cltWithDt.join(temporary_table, on=((cltWithDt.AccountID == temporary_table.AccountCR)
                                                   & (cltWithDt.CutoffDt == temporary_table.DateOp)), how='left')) \
        .join(credit_account, on='AccountCR', how='left') \
        .join(debit_account, on='AccountDB', how='left') \
        .groupBy('AccountID', 'ClientID', 'CutoffDt').agg(
        F.sum(F.when(F.col('AccountID') == F.col('AccountDB'), F.col('Amount')).otherwise(0)).alias('PaymentAmt'),
        F.sum(F.when(F.col('AccountID') == F.col('AccountCR'), F.col('Amount')).otherwise(0)).alias('EnrollementAmt'),
        F.sum(F.when((F.col('AccountID') == F.col('AccountDB')) & (is_legal_entity(F.col('CreditAccountNum'))), \
                     F.col('Amount')).otherwise(0)).alias('TaxAmt'),
        F.sum(F.when((F.col('AccountID') == F.col('AccountCR')) & (is_individual_entrepreneur(F.col('DebitAccountNum'))), \
                     F.col('Amount')).otherwise(0)).alias('ClearAmt'),
        F.sum(F.when((F.col('AccountID') == F.col('AccountDB')) & ~F.exists(F.lit(cars), lambda mask: F.col('Comment').contains(mask)), \
                     F.col('Amount')).otherwise(0)).alias('CarsAmt'),
        F.sum(F.when((F.col('AccountID') == F.col('AccountCR')) & F.exists(F.lit(products), lambda mask: F.col('Comment').contains(mask)), \
                     F.col('Amount')).otherwise(0)).alias('FoodAmt'),
        F.sum(F.when((F.col('AccountID') == F.col('AccountDB')) & (F.col('TypeCR') == 'Ф'), \
                     F.col('Amount')).otherwise(0)).alias('FLAmt'),
    )
    return corporate_payments



