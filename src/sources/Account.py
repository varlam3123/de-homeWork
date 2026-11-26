from pyspark.sql import functions as F


def is_individual_entrepreneur(col):
    return col.cast('string').startswith('40802')

def is_legal_entity(col):
    return col.cast('string').startswith('40702')




