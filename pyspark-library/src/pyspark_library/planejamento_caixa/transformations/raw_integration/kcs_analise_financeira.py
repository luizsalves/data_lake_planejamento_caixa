from pyspark.sql import functions as f
import logging

# TABELA Análise Financeira


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_kcs_analise_financeira = inputs['df_kcs_analise_financeira']

    logging.info("Executando transformações na tabela kcs_analise_financeira")

    df_kcs_analise_financeira = (df_kcs_analise_financeira.select(
        f.col("CreatedBy").alias("URL_INFO_USRO_CRCO").cast("STRING"),
        f.col("CreatedByName").alias("NOM_USRO_CRCO").cast("STRING"),
        f.col("CreatedOn").alias("DAT_PCRS").cast("STRING"),
        f.col("CreatedOnBehalfBy").alias("URL_INFO_CRCO_PARA").cast("STRING"),
        f.col("CreatedOnBehalfByName").alias("NOM_CRCO_PARA").cast("STRING"),
        f.col("ExchangeRate").alias("DSC_TAXA_CMBO").cast("STRING"),
        f.col("ImportSequenceNumber").alias("NUM_SQNC_IMPT").cast("STRING"),
        f.col("kcs_analise_financeira").alias("DSC_ANLS_FNCR").cast("STRING"),
        f.col("kcs_analise_financeiraId").alias(
            "URL_INFO_ANLS_FNCR").cast("STRING"),
        f.col("kcs_atendimento").alias("URL_INFO_ATNM").cast("STRING"),
        f.col("kcs_atendimentoName").alias("NOM_ATNM").cast("STRING"),
        f.col("kcs_competencia").alias("URL_INFO_CMPT").cast("STRING"),
        f.col("kcs_data_emissao").alias("DAT_EMSS").cast("STRING"),
        f.col("kcs_data_pagamento").alias("DAT_PGTO").cast("STRING"),
        f.col("kcs_data_vencimento_boleto").alias(
            "DAT_VCTO_BLTO").cast("STRING"),
        f.col("kcs_meio_pagamento").alias("ULR_INFO_MEIO_PGTO").cast("STRING"),
        f.col("kcs_meio_pagamentoName").alias("DSC_NOME_PGTO").cast("STRING"),
        f.col("kcs_referencia").alias("NUM_RFRN").cast("STRING"),
        f.col("kcs_tipo_baixa").alias("TIP_BAXA").cast("STRING"),
        f.col("kcs_tipo_baixaName").alias("NOM_TIPO_BAXA").cast("STRING"),
        f.col("kcs_valor_pago").alias("URL_INFO_VLR_PAGO").cast("STRING"),
        f.col("kcs_valor_pago_Base").alias("DSC_VLR_PAGO_BASE").cast("STRING"),
        f.col("ModifiedBy").alias("URL_INFO_USRO_MDFO").cast("STRING"),
        f.col("ModifiedByName").alias("NOM_USRO_MDFO").cast("STRING"),
        f.col("ModifiedOn").alias("DAT_MDFO").cast("STRING"),
        f.col("ModifiedOnBehalfBy").alias(
            "URL_INFO_USRO_MDFO_PARA").cast("STRING"),
        f.col("ModifiedOnBehalfByName").alias(
            "NOM_USRO_MDFO_PARA").cast("STRING"),
        f.col("OverriddenCreatedOn").alias("DAT_SBTD").cast("STRING"),
        f.col("OwnerId").alias("URL_INFO_PRPT").cast("STRING"),
        f.col("OwnerIdName").alias("NOM_PRPT").cast("STRING"),
        f.col("OwnerIdType").alias("TIP_COD_PRPT").cast("STRING"),
        f.col("OwningBusinessUnit").alias(
            "URL_INFO_PRPT_UNDE_NGCO").cast("STRING"),
        f.col("OwningBusinessUnitName").alias(
            "NOM_PRPT_UNDE_NGCO").cast("STRING"),
        f.col("OwningTeam").alias("NOM_PRPT_TEAM").cast("STRING"),
        f.col("OwningUser").alias("URL_INFO_USRO_PRPT").cast("STRING"),
        f.col("statecode").alias("COD_STTS_1").cast("STRING"),
        f.col("statecodeName").alias("NOM_STTS_1").cast("STRING"),
        f.col("statuscode").alias("COD_STTS_2").cast("STRING"),
        f.col("statuscodeName").alias("COD_STTS_NOME_2").cast("STRING"),
        f.col("TimeZoneRuleVersionNumber").alias(
            "HOR_VRSO_FUSO").cast("STRING"),
        f.col("TransactionCurrencyId").alias("URL_INFO_MOED").cast("STRING"),
        f.col("TransactionCurrencyIdName").alias(
            "NOM_MOED_TRNS").cast("STRING"),
        f.col("UTCConversionTimeZoneCode").alias(
            "COD_HRRO_UTC").cast("STRING"),
        f.col("VersionNumber").alias("NUM_VSRO").cast("STRING")
    ))
    return df_kcs_analise_financeira
