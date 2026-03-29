from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_alunsitu = inputs['df_alunsitu']

    logging.info("Executando transformações na tabela alunsitu")

    df_alunsitu = (df_alunsitu.select(
        f.col("CPFCGC_PES").alias("COD_ALNO_ESPC"),
        f.col("RA").alias("COD_ALNO"),
        f.col("EMAT_CD").alias("COD_EMAT"),
        f.col("CPF_ALUNO").alias("NUM_CPF_ALNO"),
        f.col("PERIODO").alias("NUM_PRDO"),
        f.col("CODIGO_PERIODO_MATRICULA").alias("COD_PRDO_MATR"),
        f.col("CODIGO_CURSO").alias("COD_CURS"),
        f.col("NOME_CURSO").alias("NOM_CURS"),
        f.col("REGIONAL").alias("NOM_RGNL"),
        f.col("TIPO_EAD").alias("TIP_EAD"),
        f.col("ETAPA_ATUAL_TURMA").alias("NOM_UF"),
        f.col("DURACAO_CURSO").alias("NOM_MRCA"),
        f.col("TURNO").alias("TIP_CURS"),
        f.col("CODIGO_SITUACAO_ACADEMICA").alias("NOM_UNDE_CNDC"),
        f.col("DESCRICAO_SITUACAO_ACADEMICA").alias("DSC_STCO_ACDM"),
        f.col("DATA_SITUACAO_ACADEMICA").alias("DAT_STCO_ACDM"),
        f.col("FLAG_DATA_SITUACAO_ACADEMICA").alias("IND_DAT_STCO_ACDM"),
        f.col("CODIGO_UNIDADE").alias("COD_UNDE"),
        f.col("NOME_UNIDADE").alias("NOM_UNDE"),
        f.col("UF").alias("NOM_UF"),
        f.col("MARCA").alias("NOM_MRCA"),
        f.col("TIPO_CURSO").alias("TIP_CURS"),
        f.col("UNIDADE_CANCELADA").alias("NOM_UNDE_CNCD"),
        f.col("TIPO_POLO").alias("TIP_POLO"),
        f.col("DATA_INICIO_CURSO").alias("DAT_INI_CURS"),
        f.col("DATA_FIM_CURSO").alias("DAT_FIM_CURS"),
        f.col("DT_FOTO").alias("DAT_PROC")
    ))
    
    return df_alunsitu