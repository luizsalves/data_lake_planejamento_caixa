from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_acordos_promessas = inputs['df_bi_acordos_promessas']

    logging.info("Executando transformações na tabela bi_acordos_promessas")
    
    df_bi_acordos_promessas = (df_bi_acordos_promessas.select(
        f.col("ID_REGISTRO").cast("string").alias("COD_REGISTRO"),
        f.col("TP_MATRICULA").cast("string").alias("TIP_TP_MATRICULA"),
        f.col("MARCA_CONTRATO").cast("string").alias("DSC_MARCA_CONTRATO"),
        f.col("ID_CLIENTE").cast("string").alias("COD_CLIENTE"),
        f.col("NM_CLIENTE").cast("string").alias("NOM_NM_CLIENTE"),
        f.col("ID_CONTATO").cast("string").alias("COD_CONTATO"),
        f.col("CPF_CNPJ").cast("string").alias("DSC_CPF_CNPJ"),
        f.col("ID_PARCELAMENTO").cast("string").alias("COD_PARCELAMENTO"),
        f.col("TP_PARCELAMENTO").cast("string").alias("TIP_TP_PARCELAMENTO"),
        f.col("QTDE_PARCELAS").cast("string").alias("NUM_QTDE_PARCELAS"),
        f.col("VL_TOTAL").cast("string").alias("VLR_TOTAL"),
        f.col("VL_DIVIDA").cast("string").alias("VLR_DIVIDA"),
        f.col("SCORE_GLOBAL").cast("string").alias("DSC_SCORE_GLOBAL"),
        f.col("SCORE_ENGAJAMENTO").cast("string").alias("DSC_SCORE_ENGAJAMENTO"),
        f.col("DESC_CLUSTER").cast("string").alias("DSC_DESC_CLUSTER"),
        f.col("SITUACAO_CONTRATO").cast("string").alias("DSC_SITUACAO_CONTRATO"),
        f.col("VL_PRINCIPAL").cast("string").alias("VLR_PRINCIPAL"),
        f.col("VL_DESC_PRINCIPAL").cast("string").alias("VLR_DESC_PRINCIPAL"),
        f.col("VL_MULTA").cast("string").alias("VLR_MULTA"),
        f.col("VL_DESC_MULTA").cast("string").alias("VLR_DESC_MULTA"),
        f.col("VL_JUROS_MORA").cast("string").alias("VLR_JUROS_MORA"),
        f.col("VL_DESC_JUROS_MORA").cast("string").alias("VLR_DESC_JUROS_MORA"),
        f.col("VL_JUROS_FINANC").cast("string").alias("VLR_JUROS_FINANC"),
        f.col("VL_DESC_JUROS_FINANC").cast("string").alias("VLR_DESC_JUROS_FINANC"),
        f.col("VL_CORRECAO_MONETARIA").cast("string").alias("VLR_CORRECAO_MONETARIA"),
        f.col("VL_DESC_CORRECAO_MONETARIA").cast("string").alias("VLR_DESC_CORRECAO_MONETARIA"),
        f.col("AGENCIA_EXTERNA").cast("string").alias("DSC_AGENCIA_EXTERNA"),
        f.col("GRUPO_USUARIO").cast("string").alias("DSC_GRUPO_USUARIO"),
        f.col("DESC_ATENDIMENTO").cast("string").alias("DSC_ATENDIMENTO"),
        f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO"),
        f.col("DT_CANCELAMENTO").cast("string").alias("DAT_CANCELAMENTO"),
        f.col("ST_PARCELAMENTO").cast("string").alias("STA_PARCELAMENTO"),
        f.col("US_CRIACAO_PARCELAMENTO").cast("string").alias("NOM_US_CRIACAO_PARCELAMENTO"),
        f.col("DT_CRIACAO_PARCELAMENTO").cast("string").alias("DAT_CRIACAO_PARCELAMENTO"),
        f.col("ID_PAGAMENTO_ENTRADA").cast("string").alias("NUM_PAGAMENTO_ENTRADA"),
        f.col("DT_CRIACAO").cast("string").alias("DAT_CRIACAO"),
        f.col("US_CRIACAO").cast("string").alias("NOM_US_CRIACAO"),
        f.col("DT_MODIFICACAO").cast("string").alias("DAT_MODIFICACAO"),
        f.col("US_MODIFICACAO").cast("string").alias("DSC_US_MODIFICACAO"),
        f.col("NATUREZA_REMATRICULA").cast("string").alias("DSC_NATUREZA_REMATRICULA"),
        f.col("FL_STATUS").cast("string").alias("IND_FL_STATUS"),
        f.to_date(f.col("DT_PROCESSAMENTO"), "dd/MM/yyyy").alias("DAT_PROCESSAMENTO"),
        f.col("VL_TAXA_NEGOCIACAO").cast("string").alias("VLR_TAXA_NEGOCIACAO"),	
        f.col("VL_DESC_TAXA_NEGOCIACAO").cast("string").alias("VLR_DESC_TAXA_NEGOCIACAO"),	
        f.col("ST_CANCELAMENTO").cast("string").alias("STA_CANCELAMENTO")
    ))
    
    win = Window.partitionBy(f.col("COD_PARCELAMENTO")).orderBy(f.col("DAT_PROCESSAMENTO").desc())  
   
    df_bi_acordos_promessas = (df_bi_acordos_promessas
                                    .withColumn("row", f.row_number()
                                    .over(win))
                                    .filter((f.col("row") == '1')))  
	 
    df_bi_acordos_promessas = df_bi_acordos_promessas.select(f.col("*"), f.expr("CASE WHEN STA_PARCELAMENTO = 'Payment' THEN 'EM ABERTO' " + 
               "WHEN STA_PARCELAMENTO = 'Concluded' THEN 'PAGO'" +
			   "WHEN STA_PARCELAMENTO = 'Approved' THEN 'PROMESSA'" +
			   "WHEN STA_PARCELAMENTO = 'Cancelled' THEN 'CANCELADO' WHEN STA_PARCELAMENTO IS NULL THEN ''" +
               "ELSE STA_PARCELAMENTO END").alias("STA_PARCELAMENTO_NEW"))
  
    df_bi_acordos_promessas = df_bi_acordos_promessas.select(f.col("*"), f.expr("CASE WHEN DSC_ATENDIMENTO = 'raid-portal-aluno' THEN 'WEB' " + 
               "WHEN DSC_ATENDIMENTO = 'adm' THEN 'ATP Próprio/Demais canais'" +
               "ELSE DSC_ATENDIMENTO END").alias("NOM_USUARIO_ACORDO"))  
	
	
   #layout
    df_bi_acordos_promessas = df_bi_acordos_promessas.select('DAT_PROCESSAMENTO','COD_REGISTRO','TIP_TP_MATRICULA','DSC_MARCA_CONTRATO','COD_CLIENTE','NOM_NM_CLIENTE','COD_CONTATO','DSC_CPF_CNPJ','COD_PARCELAMENTO','TIP_TP_PARCELAMENTO','NUM_QTDE_PARCELAS','VLR_TOTAL','VLR_DIVIDA','DSC_SCORE_GLOBAL','DSC_SCORE_ENGAJAMENTO','DSC_DESC_CLUSTER','DSC_SITUACAO_CONTRATO','VLR_PRINCIPAL','VLR_DESC_PRINCIPAL','VLR_MULTA','VLR_DESC_MULTA','VLR_JUROS_MORA','VLR_DESC_JUROS_MORA','VLR_JUROS_FINANC','VLR_DESC_JUROS_FINANC','VLR_CORRECAO_MONETARIA','VLR_DESC_CORRECAO_MONETARIA','DSC_AGENCIA_EXTERNA','DSC_GRUPO_USUARIO','DSC_ATENDIMENTO','COD_CONTRATO','DAT_CANCELAMENTO','STA_PARCELAMENTO','NOM_US_CRIACAO_PARCELAMENTO','DAT_CRIACAO_PARCELAMENTO','NUM_PAGAMENTO_ENTRADA','DAT_CRIACAO','NOM_US_CRIACAO','DAT_MODIFICACAO','DSC_US_MODIFICACAO','DSC_NATUREZA_REMATRICULA','IND_FL_STATUS','VLR_TAXA_NEGOCIACAO','VLR_DESC_TAXA_NEGOCIACAO','STA_CANCELAMENTO')
    
    return df_bi_acordos_promessas