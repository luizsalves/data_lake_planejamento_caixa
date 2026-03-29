from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging



def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_bi_originais = inputs['df_bi_originais']

    logging.info("Executando transformações na tabela bi_originais")
    
    df_bi_originais = (df_bi_originais.select(
        f.col("ID_REGISTRO").cast("string ").alias("COD_REGISTRO"),
        f.col("ID_TITULO").cast("string").alias("COD_TITULO"),
        f.col("ID_CONTRATO").cast("string").alias("COD_CONTRATO_ORI"),
        f.col("ID_CLIENTE").cast("string").alias("COD_CLIENTE_ORI"),
        f.col("NO_TITULO").cast("string").alias("NUM_TITULO"),
        f.col("NATUREZA_TITULO").cast("string").alias("NOM_NATUREZA_TITULO"),
        f.col("DESC_NATUREZA_TITULO").cast("string").alias("DSC_NATUREZA_TITULO"),
        f.col("MES_COMPETENCIA").cast("string").alias("NUM_MES_COMPETENCIA"),
        f.col("ANO_COMPETENCIA").cast("string").alias("NUM_ANO_COMPETENCIA"),
        f.col("VL_LIQUIDO").cast("string").alias("VLR_LIQUIDO"),
        f.col("VL_SEM_DESC_PONTUAL").cast("string").alias("VLR_SEM_DESC_PONTUAL"),
        f.col("DT_VENCIMENTO").cast("string").alias("DAT_VENCIMENTO"),
        f.col("NO_PARCELA").cast("string").alias("NUM_PARCELA"),
        f.col("ID_PARCELAMENTO").cast("string").alias("COD_PARCELAMENTO_ORI"),
        f.col("DT_EMISSAO").cast("string").alias("DAT_EMISSAO"),
        f.col("NATUREZA_REMATRICULA").cast("string").alias("IND_NATUREZA_REMATRICULA"),
        f.col("DT_PAGAMENTO").cast("string").alias("DAT_PAGAMENTO"),
        f.col("VL_PAGAMENTO").cast("string").alias("VLR_PAGAMENTO"),
        f.col("ST_TITULO").cast("string").alias("STA_TITULO"),
        f.col("DT_CADASTRO").cast("string").alias("DAT_CADASTRO"),
        f.col("ST_PROCESSAMENTO").cast("string").alias("STA_PROCESSAMENTO"),
        f.col("DT_CRIACAO").cast("string").alias("DAT_CRIACAO"),
        f.col("US_CRIACAO").cast("string").alias("NOM_US_CRIACAO"),
        f.col("DT_MODIFICACAO").cast("string").alias("DAT_MODIFICACAO"),
        f.col("US_MODIFICACAO").cast("string").alias("NOM_US_MODIFICACAO"),
        f.col("NO_MANUTENCAO_NEGATIVACAO").cast("string").alias("NUM_MANUTENCAO_NEGATIVACAO"),
        f.col("FL_STATUS").cast("string").alias("IND_STATUS"),
        f.to_date(f.col("DT_PROCESSAMENTO"), "dd/MM/yyyy").alias("DAT_PROCESSAMENTO_ORI"),
        f.col("NM_GRUPO_TELA_REMAT").cast("string").alias("NOM_GRUPO_TELA_REMAT"),
        f.col("NR_CONTADOR_TELA_REMAT").cast("string").alias("NUM_CONTADOR_TELA_REMAT")
    ))
    
    #group by originais
    win = Window.partitionBy(f.col("COD_TITULO")).orderBy(f.col("DAT_PROCESSAMENTO_ORI").desc())  
    df_bi_originais = (df_bi_originais
                            .withColumn("row", f.row_number().over(win))
                            .filter((f.col("row") == '1')))  
    
    
    df_bi_originais = df_bi_originais.select('COD_TITULO','COD_CLIENTE_ORI','COD_CONTRATO_ORI','COD_PARCELAMENTO_ORI','NUM_MES_COMPETENCIA','NUM_ANO_COMPETENCIA','NUM_PARCELA','IND_NATUREZA_REMATRICULA','STA_TITULO','DAT_PROCESSAMENTO_ORI','NOM_GRUPO_TELA_REMAT','NUM_CONTADOR_TELA_REMAT','NOM_NATUREZA_TITULO','DSC_NATUREZA_TITULO','VLR_LIQUIDO','DAT_VENCIMENTO')
    
    return df_bi_originais