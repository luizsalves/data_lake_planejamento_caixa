from pyspark.sql import functions as f
from pyspark.sql import Window
from pyspark.sql.functions import *
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_recebimentos = inputs['df_bi_recebimentos']

    logging.info("Executando transformações na tabela bi_recebimentos")

    df_bi_recebimentos = (df_bi_recebimentos.select(
        f.col("ID_REGISTRO").cast("string").alias("COD_REGISTRO"),
        f.col("TP_MATRICULA").cast("string").alias("TIP_MATRICULA"),
        f.col("MARCA_CONTRATO").cast("string").alias("NOM_MARCA_CONTRATO"),
        f.col("ID_CLIENTE").cast("string").alias("COD_CLIENTE"),
        f.col("NM_CLIENTE").cast("string").alias("NOM_CLIENTE"),
        f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO"),
        f.col("CPF_CNPJ").cast("string").alias("NUM_CPF_CNPJ"),
        f.col("SCORE_GLOBAL").cast("string").alias("DSC_SCORE_GLOBAL"),
        f.col("SCORE_ENGAJAMENTO").cast("string").alias("DSC_SCORE_ENGAJAMENTO"),
        f.col("DESC_CLUSTER").cast("string").alias("DSC_CLUSTER"),
        f.col("PRODUTO_PEP").cast("string").alias("NOM_PRODUTO_PEP"),
        f.col("IC_FNU").cast("string").alias("DSC_IC_FNU"),
        f.col("IC_FIES").cast("string").alias("DSC_IC_FIES"),
        f.col("ID_TITULO").cast("string").alias("COD_TITULO"),
        f.col("NO_TITULO").cast("string").alias("NUM_NO_TITULO"),
        f.col("NATUREZA_TITULO").cast("string").alias("TIP_NATUREZA_TITULO"),
        f.col("DESC_NATUREZA_TITULO").cast("string").alias("DSC_NATUREZA_TITULO"),
        f.col("MES_COMPETENCIA").cast("string").alias("NUM_MES_COMPETENCIA"),
        f.col("ANO_COMPETENCIA").cast("string").alias("NUM_ANO_COMPETENCIA"),
        f.col("VL_LIQUIDO").cast("string").alias("VLR_LIQUIDO"),
        f.col("VL_SEM_DESC_PONTUAL").cast("string").alias("VLR_SEM_DESC_PONTUAL"),
        f.col("DT_VENCIMENTO").cast("string").alias("DAT_VENCIMENTO"),
        f.col("NO_PARCELA").cast("string").alias("NUM_PARCELA"),
        f.col("ID_PARCELAMENTO").cast("string").alias("COD_PARCELAMENTO"),
        f.col("DT_EMISSAO").cast("string").alias("DAT_EMISSAO"),
        f.col("NATUREZA_REMATRICULA").cast("string").alias("DSC_NATUREZA_REMATRICULA"),
        f.col("DT_PAGAMENTO").cast("string").alias("DAT_PAGAMENTO"),
        f.col("VL_PAGAMENTO").cast("string").alias("VLR_PAGAMENTO"),
        f.col("ST_TITULO").cast("string").alias("STA_TITULO"),
        f.col("TP_PAGAMENTO").cast("string").alias("TIP_PAGAMENTO"),
        f.col("TP_PARCELAMENTO").cast("string").alias("TIP_PARCELAMENTO"),
        f.col("QTDE_PARCELAS").cast("string").alias("QDE_PARCELAS"),
        f.col("VL_TOTAL").cast("string").alias("VLR_TOTAL"),
        f.col("VL_DIVIDA").cast("string").alias("VLR_DIVIDA"),
        f.col("VL_TITULO").cast("string").alias("VLR_TITULO"),
        f.col("VL_PARCELA").cast("string").alias("VLR_PARCELA"),
        f.col("VL_PRINCIPAL").cast("string").alias("VLR_PRINCIPAL"),
        f.col("VL_DESC_PRINCIPAL").cast("string").alias("VLR_DESC_PRINCIPAL"),
        f.col("VL_MULTA").cast("string").alias("VLR_MULTA"),
        f.col("VL_DESC_MULTA").cast("string").alias("VLR_DESC_MULTA"),
        f.col("VL_JUROS_MORA").cast("string").alias("VLR_JUROS_MORA"),
        f.col("VL_DESC_JUROS_MORA").cast("string").alias("VLR_DESC_JUROS_MORA"),
        f.col("VL_JUROS_FINANC").cast("string").alias("VLR_JUROS_FINANC"),
        f.col("VL_DESC_JUROS_FINANC").cast("string").alias("VLR_DESC_JUROS_FINANC"),
        f.col("VL_CORRECAO_MONETARIA").cast("string").alias("VLR_CORRECAO_MONETARIA"),
        f.col("ST_PROCESSAMENTO").cast("string").alias("STA_PROCESSAMENTO"),
        f.col("AGENCIA_EXTERNA").cast("string").alias("NOM_AGENCIA_EXTERNA"),
        f.col("GRUPO_USUARIO").cast("string").alias("NOM_GRUPO_USUARIO"),
        f.col("DESC_ATENDIMENTO").cast("string").alias("NOM_USUARIO_ACORDO"),
        f.col("T_01_CD_BANCO_COMPENSA").cast("string").alias("DSC_T_01_CD_BANCO_COMPENSA"),
        f.col("T_02_NO_LOTE_RETORNO").cast("string").alias("DSC_T_02_NO_LOTE_RETORNO"),
        f.col("T_03_TP_REGISTRO_RETORNO").cast("string").alias("DSC_T_03_TIP_REGISTRO_RETORNO"),
        f.col("T_04_NR_SEQ_LOTE_RETORNO").cast("string").alias("DSC_T_04_NR_SEQ_LOTE_RETORNO"),
        f.col("T_05_CD_SEGMENTO_DETALHE").cast("string").alias("DSC_T_05_CD_SEGMENTO_DETALHE"),
        f.col("VL_DESC_CORRECAO_MONETARIA").cast("string").alias("VLR_DESC_CORRECAO_MONETARIA"),
        f.col("FL_STATUS").cast("string").alias("IND_STATUS"),
        f.col("DT_PROCESSAMENTO").cast("string").alias("DAT_PROCESSAMENTO")
    ))
    
    # Consideramos somente titulos PAGOS ou seja recebidos no sistema RAID outros Status são recebidos fora do RAID
    df_bi_recebimentos = df_bi_recebimentos.filter(f.col('STA_TITULO')=='PAGO')
    
    #group by originais
    win = Window.partitionBy(f.col("COD_TITULO"),).orderBy(f.col("DAT_PROCESSAMENTO").desc())  
    df_bi_recebimentos = (df_bi_recebimentos
                            .withColumn("row", f.row_number().over(win))
                            .filter((f.col("row") == '1')))  
    
    return df_bi_recebimentos