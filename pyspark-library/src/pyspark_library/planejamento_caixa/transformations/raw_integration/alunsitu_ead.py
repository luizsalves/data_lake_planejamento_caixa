from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_alunsitu_ead = inputs['df_alunsitu_ead']

    logging.info("Executando transformações na tabela alunsitu_ead")

    df_alunsitu_ead = (df_alunsitu_ead.select(
        f.col("CPFCGC_PES").alias("DOC_CPF_CGC_PES").cast("string"),
        f.col("RA").alias("COD_RA_ALNO").cast("string"),
        f.col("EMAT_CD").alias("COD_EMAT").cast("double"),
        f.col("CPF_ALUNO").alias("DOC_CPF_ALNO").cast("double"),
        f.col("PERIODO").alias("PRDO_LTVO").cast("double"),
        f.col("CODIGO_PERIODO_MATRICULA").alias("COD_PRDO_MATR").cast("string"),
        f.col("CODIGO_CURSO").alias("COD_CRSO").cast("string"),
        f.col("NOME_CURSO").alias("NOM_CRSO").cast("string"),
        f.col("REGIONAL").alias("TIP_RGNL").cast("string"),
        f.col("TIPO_EAD").alias("TIP_EAD").cast("string"),
        f.col("ETAPA_ATUAL_TURMA").alias("ETPA_ATUL_TRMA").cast("string"),
        f.col("DURACAO_CURSO").alias("DURC_CRSO").cast("string"),
        f.col("TURNO").alias("TRNO_MATR").cast("string"),
        f.col("CODIGO_SITUACAO_ACADEMICA").alias("COD_STCO_ACDM").cast("string"),
        f.col("DESCRICAO_SITUACAO_ACADEMICA").alias("DSC_STCO_ACDM").cast("string"),
        f.col("DATA_SITUACAO_ACADEMICA").alias("DAT_STCO_ACDM").cast("string"),
        f.col("FLAG_DATA_SITUACAO_ACADEMICA").alias("IND_DAT_STCO_ACDM").cast("string"),
        f.col("CODIGO_UNIDADE").alias("COD_UNDE").cast("double"),
        f.col("NOME_UNIDADE").alias("NOM_UNDE").cast("string"),
        f.col("UF").alias("SGL_UF").cast("string"),
        f.col("MARCA").alias("TIP_MRCA").cast("string"),
        f.col("TIPO_CURSO").alias("TIP_CRSO").cast("string"),
        f.col("UNIDADE_CANCELADA").alias("UNDE_CNCD").cast("string"),
        f.col("TIPO_POLO").alias("TIP_POLO").cast("string"),
        f.col("DATA_INICIO_CURSO").alias("DAT_INI_CRSO").cast("date"),
        f.col("DATA_FIM_CURSO").alias("DAT_FIM_CRSO").cast("date"),
        f.col("DT_FOTO").alias("DAT_FOTO").cast("date")
    ))
    
    
    #df_alunsitu_ead = (df.filter(~(f.col('DAT_STCO_ACDM').isin('18/12/0015','23/09/0020','10/12/0200','01/12/0206','05/12/0206','10/12/0206','14/02/0208','17/02/0208','02/09/0218','12/12/0220'))))
    
   #df_alunsitu_ead.withColumn("DAT_STCO_ACDM",f.to_date(f.col('DAT_STCO_ACDM'), "dd/MM/yyyy"))
    
    #group by originais
    win = Window.partitionBy(f.col("COD_UNDE_ALNO_ESPC")).orderBy(f.col("DAT_STCO_ACDM").desc())  
    df_alunsitu_ead = (df_alunsitu_ead
                            .withColumn("row", f.row_number().over(win))
                            .filter((f.col("row") == '1')))  
    
    #df_alunsitu_ead = df_alunsitu_ead.select('COD_TITULO','COD_CLIENTE_ORI','COD_CONTRATO_ORI','COD_PARCELAMENTO_ORI','NUM_MES_COMPETENCIA','NUM_ANO_COMPETENCIA','NUM_PARCELA','IND_NATUREZA_REMATRICULA','STA_TITULO','DAT_PROCESSAMENTO_ORI','NOM_GRUPO_TELA_REMAT','NUM_CONTADOR_TELA_REMAT','NOM_NATUREZA_TITULO','DSC_NATUREZA_TITULO','VLR_LIQUIDO','DAT_VENCIMENTO')
    
    df_alunsitu_ead =   (
                        df_alunsitu_ead
                        .withColumn("STCO_ACDM", 
                            f.when(f.col("COD_STCO_ACDM").isin('01','1','9','09','27'), 'ATIVO')
                            .when((f.col("COD_STCO_ACDM").isin('2','02','3','03','4','05','6','06','7','07','8','08','10','11','12','13','14','15','16','17','18','19','20','21','22','23','24','25','26','28','29','30','31','32','33','34','35','36','37')),"INATIVO")
                            .otherwise(f.lit('NAO ENCONTRATO'))
                                   )
                        )
    
    return df_alunsitu_ead