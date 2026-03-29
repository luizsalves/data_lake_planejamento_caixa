from pyspark.sql import functions as f
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    df_acordos_olimpo = inputs['df_acordos_olimpo']

    logging.info(
        "Executando transformações na tabela Payment_charge")

    df_acordos_olimpo = (df_acordos_olimpo.select(
        f.col("ACENUM").alias("NUM_ACRD").cast("double"),
        f.col("RA").alias("COD_RA_ALNO").cast("string"),
        f.col("CODIGO_CURSO").alias("COD_CURS").cast("string"),
        f.col("CODIGO_UNIDADE").alias("COD_UNDE").cast("string"),
        f.col("DT_TRNS").alias("DAT_TRNS").cast("string"),
        f.col("TIPO_CURSO").alias("TiP_CURS").cast("string"),
        f.col("DATA_ACERTO").alias("DAT_ACTO").cast("datetime"),
        f.col("TRANUM").alias("NUM_TRNC").cast("string"),
        f.col("DT_PAGAMENTO").alias("DAT_DT_PAG").cast("string"),
        f.col("VALOR_ENTRADA").alias("VLR_ENTR").cast("double"),
        f.col("VALOR_ENTRADA_CREDITO").alias("VLR_ENTR_CRED").cast("double"),
        f.col("TIPO_ENTRADA").alias("TP_ENTR").cast("string"),
        f.col("VALOR_PARCELAMENTO").alias("VLR_PRCL").cast("double"),
        f.col("VALOR_JUROS").alias("VLR_JURO").cast("double"),
        f.col("QTD_DE_PARCELAS").alias("QTD_PCLA").cast("double"),
        f.col("DATA_VCTO_ULTIMA_PARCELA").alias("DAT_VCTO_ULT_PCLA").cast("datetime"),
        f.col("TIPO_PARCELAMENTO").alias("TiP_PRCL").cast("string"),
        f.col("ACEHONORARIOALUNO").alias("NUM_ACRD_HNRO_ALNO").cast("double"),
        f.col("OUTROS_TIPOS").alias("OTRO_TIPO").cast("double"),
        f.col("DESCONTO_CHEQUE").alias("DESC_CHQE").cast("double"),
        f.col("DESCONTO_SERVICO").alias("DESC_SRVC").cast("double"),
        f.col("ACENUMCOBSYS").alias("NUM_ACRD_COBSYS").cast("double"),
        f.col("ACETIPO").alias("COD_TIP_ACRD").cast("string"),
        f.col("VLR_PRIMEIRA_PARCELA").alias("VLR_PRIM_PCLA").cast("double"),
        f.col("VLR_ULTIMA_PARCELA").alias("VLR_ULT_PCLA").cast("double")
    ))
    return df_acordos_olimpo