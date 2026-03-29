from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_dim_ciclo_remat = inputs['df_ciclo_remat']

    return df_dim_ciclo_remat