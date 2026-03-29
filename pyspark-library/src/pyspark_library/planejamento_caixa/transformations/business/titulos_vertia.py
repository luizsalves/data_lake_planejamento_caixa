from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_titulos_vertia = inputs['df_titulos_vertia']

    return df_titulos_vertia