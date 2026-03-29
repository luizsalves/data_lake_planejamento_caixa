from pyspark.sql import functions as f
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_polos_parceiros_e_proprios = inputs['df_polos_parceiros_e_proprios']

    logging.info("Executando transformações na tabela polos_parceiros_e_proprios")
    
    df_polos_parceiros_e_proprios = (df_polos_parceiros_e_proprios.select(
        f.col("TIPO_POLO").cast("string").alias("TIP_POLO"),
        f.col("NOME_UNIDADE_SISTEMA").cast("string").alias("NOM_UNDE_SIST"),
        f.col("NOME_SIGA").cast("string").alias("NOM_SIGA"),
        f.col("ID_COLABORAR").cast("string").alias("COD_CLBR"),
        f.col("OLIMPO_CODIGO").cast("string").alias("COD_OLMP"),
        f.col("TIPO_OFERTA").cast("string").alias("TIP_OFRT"),
        f.col("MARCA_COMERCIAL").cast("string").alias("NOM_MRCA_CMRC"),
        f.col("MARCA_CREDENCIAMENTO").cast("string").alias("NOM_MRCA_CRDT"),
        f.col("GERENTE_NEGOCIOS").cast("string").alias("NOM_GRNT_NGCO"),
        f.col("CICLO_ATIVACAO").cast("string").alias("DAT_CCLO_ATVC"),
        f.col("GESTOR_DIRETOR_UNIDADE").cast("string").alias("NOM_GSRO_DRTR_UNDE"),
        f.col("GRUPO_ECONOMICO_NOME_GESTOR").cast("string").alias("NOM_GRPO_ECMC_GSRO"),
        f.col("GRUPO_ECONOMICO").cast("string").alias("NOM_GRPO_ECMC"),
        f.col("CNPJ").cast("string").alias("DOC_CNPJ"),
        f.col("ENDERECO").cast("string").alias("END_ENDR"),
        f.col("NUMERO").cast("string").alias("END_NRMO"),
        f.col("COMPLEMENTO").cast("string").alias("END_CMPL"),
        f.col("CEP").cast("string").alias("END_CEP"),
        f.col("BAIRRO").cast("string").alias("END_BRRO"),
        f.col("MUNICIPIO").cast("string").alias("END_MNCO"),
        f.col("ESTADO").cast("string").alias("END_ESTD"),
        f.col("LATITUDE").cast("string").alias("END_LTTD"),
        f.col("LONGITUDE").cast("string").alias("END_LNGT"),
        f.col("VISAO_GERENCIAL").cast("string").alias("END_VSAO_GRNL"),
        f.col("NOME_REGIONAL_ATUAL").cast("string").alias("END_NOME_RGNL_ATUL"),
        f.col("SIGLA_REGIONAL_ATUAL").cast("string").alias("NOM_SGLA_RGNL_ATUL"),
        f.col("MARCA_PRESENCIAL").cast("string").alias("NOM_MRCA_PRSL"),
        f.col("MARCA_EAD_COMERCIAL").cast("string").alias("NOM_MRCA_CMRC_EAD"),
        f.col("DIRETOR_REGIONAL").cast("string").alias("NOM_DRTR_RGNL")
    ))
        
    return df_polos_parceiros_e_proprios