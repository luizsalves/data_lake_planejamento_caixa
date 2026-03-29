from pyspark.sql import functions as f
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    df_faturamento_presencial = inputs['df_faturamento_presencial']

    logging.info(
        "Executando transformações na tabela faturamento_presencial")

    df_faturamento_presencial = (df_faturamento_presencial.select(
        f.col("BASE").alias("IND_BASE").cast("string"),
        f.col("TIPO_BOLETO").alias("TIP_BLTO").cast("string"),
        f.col("RA").alias("COD_RA_ALNO").cast("double"),
        f.col("CODIGO_CURSO").alias("COD_CURS").cast("double"),
        f.col("CODIGO_UNIDADE").alias("COD_UNDE").cast("double"),
        f.col("NOME_UNIDADE").alias("NOM_UNDE").cast("string"),
        f.col("MARCA").alias("TIP_MRCA").cast("string"),
        f.col("REGIONAL").alias("TIP_RGNL").cast("string"),
        f.col("NOME_CURSO").alias("NOM_CURS").cast("string"),
        f.col("TIPO_CURSO").alias("TIP_CURS").cast("string"),
        f.col("PERIODO").alias("PRDO_LTVO").cast("string"),
        f.col("CODIGO_PERIODO_MATRICULA").alias("COD_PRDO_MATR").cast("double"),
        f.col("COD_SIT_ACAD_ATE_VCTO").alias("COD_STCO_ACDM_ATE_VCTO").cast("string"),
        f.col("DESC_SIT_ACAD_ATE_VCTO").alias("DESC_STCO_ACDM_ATE_VCTO").cast("string"),
        f.col("MES_COMP").alias("MES_COMP").cast("double"),
        f.col("ANO_COMP").alias("ANO_COMP").cast("double"),
        f.col("DT_PAGAMENTO_OLD").alias("DAT_PGTO_OLD").cast("datetime"),
        f.col("FLAG_DT_PAGAMENTO_OLD").alias("IND_DAT_PGTO_OLD").cast("string"),
        f.col("DT_PAGAMENTO").alias("DAT_PGTO").cast("datetime"),
        f.col("FLAG_DT_PAGAMENTO").alias("IND_DAT_PGTO").cast("string"),
        f.col("DT_BAIXA").alias("DAT_BAXA").cast("datetime"),
        f.col("TRARETDATAPROC").alias("DAT_TRNC_RETD_PROC").cast("datetime"),
        f.col("TRADATAACERTO").alias("DAT_ACTO_TRNC").cast("datetime"),
        f.col("TRADATAHORA").alias("DAT_HORA_TRNC").cast("datetime"),
        f.col("DT_VENCIMENTO").alias("DAT_VCTO").cast("datetime"),
        f.col("VALOR_LIQUIDO_TITULO").alias("VLR_LIQ_TTLO").cast("double"),
        f.col("VALOR_RECEBIDO").alias("VLR_RCBD").cast("double"),
        f.col("JUROS").alias("VLR_JURO").cast("double"),
        f.col("DESCONTO").alias("VLR_DESC").cast("double"),
        f.col("PTC_FORMA_PGTO").alias("PTC_FORMA_PGTO").cast("string"),
        f.col("PTC_TIPO_OUTROS").alias("PTC_TIPO_OUTROS").cast("string"),
        f.col("TRATIPO").alias("TIP_TRNC").cast("string"),
        f.col("TRANUM_ACERTO").alias("COD_TRANUM_ACERTO").cast("double"),
        f.col("TRANUM").alias("COD_TRANUM").cast("double"),
        f.col("DOCNUM").alias("COD_DOCNUM").cast("double"),
        f.col("SERDESC").alias("TIP_SERDESC").cast("string"),
        f.col("SERCOD").alias("COD_SERCOD").cast("double"),
        f.col("CONDESC").alias("TIP_CONDESC").cast("string"),
        f.col("CONCOD").alias("COD_CONCOD").cast("double")
    ))
    return df_faturamento_presencial