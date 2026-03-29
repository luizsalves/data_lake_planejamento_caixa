from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_contratos = inputs['df_bi_contratos']

    logging.info("Executando transformações na tabela bi_contratos")
    
    df_bi_contratos = (df_bi_contratos.select(
        f.col("ID_REGISTRO").cast("string").alias("COD_REGISTRO"),
        f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO"),
        f.col("ID_CLIENTE").cast("string").alias("COD_CLIENTE"),
        f.col("TP_MATRICULA").cast("string").alias("TIP_MATRICULA"),
        f.col("MARCA_CONTRATO").cast("string").alias("NOM_MARCA_CONTRATO"),
        f.col("NM_CLIENTE").cast("string").alias("NOM_CLIENTE"),
        f.col("SISTEMA_ORIGEM").cast("string").alias("NOM_SISTEMA_ORIGEM"),
        f.col("CD_FILIAL").cast("string").alias("COD_FILIAL"),
        f.col("CPF_CNPJ").cast("string").alias("NUM_CPF_CNPJ"),
        f.col("ID_CLIENTE_ORIGEM").cast("string").alias("COD_CLIENTE_ORIGEM"),
        f.col("ID_CONTRATO_ORIGEM").cast("string").alias("COD_CONTRATO_ORIGEM"),
        f.col("SITUACAO_CONTRATO").cast("string").alias("DSC_SITUACAO_CONTRATO"),
        f.col("FL_STATUS").cast("string").alias("IND_STATUS"),
        f.col("DT_PROCESSAMENTO").cast("string").alias("DAT_PROCESSAMENTO"),
        f.col("DT_INSR").cast("string").alias("DAT_INSR")
    ))
    
        #INLCLUI COLUNA CPFCGC_PES
    df_bi_contratos =  (df_bi_contratos.withColumn("COD_CPFCGC_PES", f.when(f.col("TIP_MATRICULA") == "PRESENCIAL",
                            f.concat(
                                   f.lpad(f.col("COD_FILIAL"),3,'0'), f.lit(""), f.substring(f.col('COD_CONTRATO_ORIGEM'), 2, 15)
                                    )
                                                                                )
                            .otherwise(
                               f.concat(f.lit("EAD"),f.lit(""), f.col("COD_CONTRATO_ORIGEM"))
                                      )
                                                        ))
                                            
    df_bi_contratos = df_bi_contratos.dropDuplicates(['COD_REGISTRO'])
    
    return df_bi_contratos