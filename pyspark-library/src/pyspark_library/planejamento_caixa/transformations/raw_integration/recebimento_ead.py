from pyspark.sql import functions as f
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    df_recebimento_ead = inputs['df_recebimento_ead']

    logging.info(
        "Executando transformações na tabela recebimento_ead")

    df_recebimento_ead = (df_recebimento_ead.select(
        f.col("TIPO_BOLETO").alias("TIP_BLTO").cast("string"),
        f.col("PERIODO").alias("PRDO_LTVO").cast("integer"),
        f.col("CODIGO_PERIODO_MATRICULA").alias("COD_PRDO_MATR").cast("integer"),
        f.col("CODIGO_UNIDADE").alias("COD_UNDE").cast("integer"),
        f.col("NOME_UNIDADE").alias("NOM_UNDE").cast("string"),
        f.col("REGIONAL").alias("TIP_RGNL").cast("string"),
        f.col("CODIGO_CURSO").alias("COD_CURS").cast("integer"),
        f.col("NOME_CURSO").alias("NOM_CURS").cast("string"),
        f.col("TIPO_CURSO").alias("TIP_CURS").cast("string"),
        f.col("TIPO_EAD").alias("TIP_EAD").cast("string"),
        f.col("EMAT_CD").alias("COD_EMAT").cast("integer"),
        f.col("RA").alias("COD_RA_ALNO").cast("integer"),
        f.col("CODIGO_SITUACAO_ACADEMICA").alias("COD_STCO_ACDM").cast("integer"),
        f.col("DESCRICAO_SITUACAO_ACADEMICA").alias("DSC_STCO_ACDM").cast("string"),
        f.col("COD_SIT_ACAD_ATE_VCTO").alias("COD_STCO_ACDM_ATE_VCTO").cast("integer"),
        f.col("DESC_SIT_ACAD_ATE_VCTO").alias("DESC_STCO_ACDM_ATE_VCTO").cast("string"),
        f.col("FLAG_FILL_SIT_VENCIMENTO").alias("IND_FILL_SIT_VCTO").cast("string"),
        f.col("DOCM_CD").alias("COD_DOCM").cast("double"),
        f.col("CONTABILIZADO").alias("DSC_CNTBZ").cast("string"),
        f.col("REF_MENS").alias("REF_MENS").cast("string"),
        f.col("MES_COMP").alias("MES_COMP").cast("string"),
        f.col("ANO_COMP").alias("ANO_COMP").cast("string"),
        f.col("MES_VENC").alias("MES_VENC").cast("string"),
        f.col("ANO_VENC").alias("ANO_VENC").cast("string"),
        f.col("MES_PAG").alias("MES_PGTO").cast("string"),
        f.col("ANO_PAG").alias("ANO_PGTO").cast("string"),
        f.col("DESCONTO_PRIM").alias("VLR_DESC_PRIM").cast("double"),
        f.col("DESCONTO_SEC").alias("VLR_DESC_SEC").cast("double"),
        f.col("JUROS").alias("VLR_JURO").cast("double"),
        f.col("DESCONTO").alias("VLR_DESC").cast("double"),
        f.col("VALOR_LIQUIDO_TITULO").alias("VLR_LIQ_TTLO").cast("double"),
        f.col("VALOR_RECEBIDO").alias("VLR_RCBD").cast("double"),
        f.col("MENS_VL_PROUNI").alias("VLR_MENS_PROUNI").cast("double"),
        f.col("DT_PAGAMENTO").alias("DAT_PGTO").cast("datetime"),
        f.col("DT_VENCIMENTO").alias("DAT_VCTO").cast("datetime"),
        f.col("TEMPO_PAGAMENTO").alias("TEMP_PGTO").cast("string"),
        f.col("TIPO_NOME_BAIXA").alias("TIP_NOME_BAXA").cast("string")
    ))
    return df_recebimento_ead