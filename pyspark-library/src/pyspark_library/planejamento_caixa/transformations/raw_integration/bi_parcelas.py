from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_parcelas = inputs['df_bi_parcelas']

    logging.info("Executando transformações na tabela bi_parcelas")
    
    df_bi_parcelas = (df_bi_parcelas.select(
        f.col("ID_REGISTRO").cast("string").alias("COD_REGISTRO"),
		f.col("ID_TITULO").cast("string").alias("COD_TITULO"),
		f.col("NO_TITULO").cast("string").alias("NUM_TITULO"),
		f.col("NATUREZA_TITULO").cast("string").alias("NATUREZA_TITULO"),
		f.col("DESC_NATUREZA_TITULO").cast("string").alias("DESC_NATUREZA_TITULO"),
		f.col("DT_PAGAMENTO").cast("string").alias("DAT_PAGAMENTO"),
		f.col("VL_PAGAMENTO").cast("string").alias("VLR_PAGAMENTO"),
		f.col("ST_TITULO").cast("string").alias("STA_TITULO"),
		f.col("ID_CLIENTE").cast("string").alias("COD_CLIENTE"),
		f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO"),
		f.col("ID_PARCELAMENTO").cast("string").alias("COD_PARCELAMENTO_PAR"),
		f.col("ID_PARCELA").cast("string").alias("COD_PARCELA"),
		f.col("ID_PAGAMENTO_ENTRADA").cast("string").alias("COD_PAGAMENTO_ENTRADA"),
		f.col("DT_VENCIMENTO").cast("string").alias("DAT_VENCIMENTO"),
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
		f.col("VL_DESC_CORRECAO_MONETARIA").cast("string").alias("VLR_DESC_CORRECAO_MONETARIA"),
		f.col("ST_PROCESSAMENTO").cast("string").alias("ST_PROCESSAMENTO"),
		f.col("DT_CRIACAO").cast("string").alias("DAT_CRIACAO"),
		f.col("US_CRIACAO").cast("string").alias("NOM_US_CRIACAO"),
		f.col("DT_MODIFICACAO").cast("string").alias("DAT_MODIFICACAO"),
		f.col("US_MODIFICACAO").cast("string").alias("NOM_US_MODIFICACAO"),
		f.col("FL_STATUS").cast("string").alias("IND_STATUS"),
		f.to_date(f.col("DT_PROCESSAMENTO"), "dd/MM/yyyy").alias("DAT_PROCESSAMENTO")
    ))
    
    #group parcelas
    win = Window.partitionBy(f.col("COD_PARCELAMENTO_PAR"),f.col("COD_PARCELA")).orderBy(f.col("DAT_PROCESSAMENTO").desc())  
    
    df_bi_parcelas = (df_bi_parcelas
                        .withColumn("row", f.row_number().over(win))
                        .filter((f.col("row") == '1')))  
                        
    df_bi_parcelas = df_bi_parcelas.select('COD_CONTRATO','COD_CLIENTE','COD_PARCELAMENTO_PAR','COD_PARCELA','DAT_PROCESSAMENTO','COD_TITULO','NUM_TITULO','DAT_PAGAMENTO','VLR_PAGAMENTO','DAT_VENCIMENTO','VLR_PARCELA')
    
    return df_bi_parcelas
    
    
    

