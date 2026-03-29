from pyspark.sql.functions import lit
from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_isencao_matricula_nao_paga = inputs['df_bi_isencao_matricula_nao_paga']

    logging.info("Executando transformações na tabela bi_isencao_matricula_nao_paga")
    
    df_bi_isencao_matricula_nao_paga = (df_bi_isencao_matricula_nao_paga.select(
        f.col("CPFCGC_PES").cast("string").alias("COD_RA_IMNP"),
        f.col("ID_CONTRATO_ORIGEM").cast("double").alias("COD_CONTRATO_ORIGEM"),
        f.col("IUNICODEMPRESA").cast("string").alias("COD_EMPR"),
        f.col("ALUCOD").cast("double").alias("COD_ALUCOD"),
        f.col("ESPCOD").cast("double").alias("COD_ESPCOD"),
        f.col("ALMNUM").cast("double").alias("COD_ALMNUM"),
        f.col("ALMVALORMENSALIDADE").cast("double").alias("VLR_ALMVALORMENSALIDADE"),
        f.col("DT_PROCESSAMENTO").cast("date").alias("DAT_PROCESSAMENTO")
    ))
    
    df_bi_isencao_matricula_nao_paga = df_bi_isencao_matricula_nao_paga.withColumn("DSC_MOTIVO_MNP",f.lit("MATRICULA NAO PAGA"))
    
    df_bi_isencao_matricula_nao_paga = (df_bi_isencao_matricula_nao_paga.select(f.col('COD_RA_IMNP'),f.col('DSC_MOTIVO_MNP')))

    return df_bi_isencao_matricula_nao_paga