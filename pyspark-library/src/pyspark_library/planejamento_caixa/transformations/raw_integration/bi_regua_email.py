from pyspark.sql import functions as f
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_regua_email = inputs['df_bi_regua_email']

    logging.info("Executando transformações na tabela bi_regua_email")
    
    df_bi_regua_email = (df_bi_regua_email.select(
        f.col("ID_REGISTRO").cast("string").alias("COD_REGISTRO"""),
        f.col("NM_CLIENTE").cast("string").alias("NM_CLIENTE"),
        f.col("ID_CONTRATO_ORIGEM").cast("string").alias("COD_CONTRATO_ORIGEM"),
        f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO"),
        f.col("CPF_CNPJ").cast("string").alias("COD_CPF_CNPJ"),
        f.col("EMAIL").cast("string").alias("DSC_EMAIL"),
        f.col("TELEFONE_CELULAR").cast("string").alias("DSC_TELEFONE_CELULAR"),
        f.col("NM_CURSO").cast("string").alias("NOM_CURSO"),
        f.col("MARCA_CONTRATO").cast("string").alias("DSC_MARCA_CONTRATO"),
        f.col("DS_UNIDADE_POLO").cast("string").alias("DSC_UNIDADE_POLO"),
        f.col("SD_A_NEGATIVAR").cast("string").alias("VLR_SD_A_NEGATIVAR"),
        f.col("SD_NEGATIVADO").cast("string").alias("VLR_SD_NEGATIVADO"),
        f.col("SD_NEGATIVADO_TL").cast("string").alias("VLR_SD_NEGATIVADO_TL"),
        f.col("LIS_TITULOS_A_NEGAT").cast("string").alias("VLR_LIS_TITULOS_A_NEGAT"),
        f.col("LIS_TITULOS_NEGAT").cast("string").alias("DSC_LIS_TITULOS_NEGAT"),
        f.col("LIS_TITULOS_NEGAT_TL").cast("string").alias("DSC_LIS_TITULOS_NEGAT_TL"),
        f.col("FAIXA_ATRASO").cast("string").alias("DSC_FAIXA_ATRASO"),
        f.col("VL_TOTAL_DIVIDA").cast("string").alias("VLR_TOTAL_DIVIDA"),
        f.col("VL_COLCHAO_VENCER").cast("string").alias("VLR_COLCHAO_VENCER"),
        f.col("NR_PARCELA_COLCHAO").cast("string").alias("NUM_PARCELA_COLCHAO"),
        f.col("DT_VENCIMENTO_COLCHAO").cast("string").alias("DAT_VENCIMENTO_COLCHAO"),
        f.col("ID_FATURA").cast("string").alias("COD_FATURA"),
        f.col("VL_PAGAMENTO").cast("string").alias("VLR_PAGAMENTO"),
        f.col("DT_VENCIMENTO").cast("string").alias("DAT_VENCIMENTO"),
        f.col("NATUREZA_TITULO").cast("string").alias("NATUREZA_TITULO"),
        f.col("DESC_NATUREZA_TITULO").cast("string").alias("DESC_NATUREZA_TITULO"),
        f.col("FL_STATUS").cast("string").alias("FL_STATUS"),
        f.col("DT_PROCESSAMENTO").cast("string").alias("DAT_PROCESSAMENTO"),
        f.col("DT_CRIACAO").cast("string").alias("DAT_CRIACAO"),
        f.col("US_CRIACAO").cast("string").alias("NOM_US_CRIACAO"),
        f.col("DT_MODIFICACAO").cast("string").alias("DAT_MODIFICACAO"),
        f.col("US_MODIFICACAO").cast("string").alias("US_MODIFICACAO"),
        f.col("NIVEL").cast("string").alias("DSC_NIVEL")
    ))
    return df_bi_regua_email