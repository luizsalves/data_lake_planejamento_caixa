from pyspark.sql.functions import lit
from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging



def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_isencao_credito_maior_debito = inputs['df_bi_isencao_credito_maior_debito']

    logging.info("Executando transformações na tabela bi_isencao_credito_maior_debito")
    
    df_bi_isencao_credito_maior_debito = (df_bi_isencao_credito_maior_debito.select(
        f.col("CPFCGC_PES").cast("string").alias("COD_RA_ICMD"),
        f.col("COD_EMPRESA").cast("string").alias("COD_EMPRESA"),
        f.col("UNIDADE").cast("string").alias("COD_UNIDADE"),
        f.col("COD_ALUNO").cast("string").alias("COD_ALUNO"),
        f.col("COD_ESPECIALIDADE").cast("string").alias("COD_ESPECIALIDADE"),
        f.col("SITUACAO_ALUNO").cast("string").alias("DSC_SITUACAO"),
        f.col("DESC_SITU_ATUAL").cast("string").alias("DSC_SITU_ATUAL"),
        f.col("CREDITO_ALUNO").cast("string").alias("VLR_CREDITO_ALUNO"),
        f.col("DEBITOS_ALUNO").cast("string").alias("VLR_DEBITOS_ALUNO"),
        f.col("SITUACAO_CREDIT_DEBT").cast("string").alias("DSC_SITUACAO_CREDIT_DEBT"),
        f.col("DT_PROCESSAMENTO").cast("string").alias("DAT_PROCESSAMENTO")
    ))
    
    df_bi_isencao_credito_maior_debito = (df_bi_isencao_credito_maior_debito.filter(f.col('DSC_SITUACAO_CREDIT_DEBT') == f.lit('SEM_DEBITOS'.strip())))
    
    df_bi_isencao_credito_maior_debito = (df_bi_isencao_credito_maior_debito.select(f.col('COD_RA_ICMD')))
    
    df_bi_isencao_credito_maior_debito = (df_bi_isencao_credito_maior_debito.withColumn('STA_COBRANCA_CMD', f.lit('FORA COBRANCA - CREDITO MAIOR DEBITO')))
    
    return df_bi_isencao_credito_maior_debito