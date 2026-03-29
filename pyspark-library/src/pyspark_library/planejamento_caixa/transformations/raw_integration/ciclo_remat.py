from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_ciclo_remat = inputs['df_ciclo_remat']

    logging.info("Executando transformações na tabela ciclo_remat")
    
    df_ciclo_remat = (df_ciclo_remat.select(
        f.col("NOM_CICLO").cast("string ").alias("NOM_CICLO"),
        f.col("NOM_SISTEMA").cast("string").alias("NOM_SISTEMA"),
        f.col("NUM_ANO").cast("string").alias("NUM_ANO"),
        f.col("NUM_SEMESTRE").cast("string").alias("NUM_SEMESTRE"),
        f.to_date(f.col("DAT_INICIO"), "dd/MM/yyyy").alias("DAT_INICIO"),
        f.to_date(f.col("DAT_FIM"), "dd/MM/yyyy").alias("DAT_FIM"),
    ))
    

    return df_ciclo_remat