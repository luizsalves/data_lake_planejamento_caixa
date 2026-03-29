from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_isencao_raid = inputs['df_isencao_raid']

    logging.info("Executando transformações na tabela isencao_raid")

    df_isencao_raid = (df_isencao_raid.select(
        f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO_ISENCAO"),
        f.col("SITUACAO".strip()).cast("string").alias("DSC_SITUACAO"),
        f.col("MOTIVO".strip()).cast("string").alias("DSC_MOTIVO_ISENCAO"),
        f.col("DAT_INSERCAO".strip()).cast("string").alias("DAT_INCLUSAO_ISENCAO"),
        f.col("DAT_EXPIRACAO".strip()).cast("string").alias("DAT_EXPIRACAO_ISENCAO")
    ))
    
    return df_isencao_raid