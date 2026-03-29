from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_alunsitu_presencial = inputs['df_alunsitu_presencial']

    logging.info("Executando transformações na tabela alunsitu_presencial")

    df_alunsitu_presencial = (df_alunsitu_presencial.select(
        f.col("CPFCGC_PES").cast("string").alias("DOC_CPF_CGC_PES"),
        f.col("RA").cast("string").alias("COD_RA_ALNO"),
        f.col("CPF_ALUNO").cast("double").alias("DOC_CPF_ALNO"),
        f.col("CODIGO_CURSO").cast("double").alias("COD_CRSO"),
        f.col("CODIGO_PERIODO_MATRICULA").cast("double").alias("COD_PRDO_MATR"),
        f.col("PERIODO").cast("string").alias("PRDO_LTVO"),
        f.col("CODIGO_TURMA").cast("string").alias("COD_TRMA"),
        f.col("CODIGO_GRADE").cast("string").alias("COD_GRDE"),
        f.col("NOME_CURSO").cast("string").alias("NOM_CURS"),
        f.col("ETAPA_ATUAL_TURMA").cast("string").alias("ETPA_ATUL_TRMA"),
        f.col("DURACAO_CURSO").cast("string").alias("DURC_CURS"),
        f.col("TURNO").cast("string").alias("TRNO_MATR"),
        f.col("CODIGO_SITUACAO_ACADEMICA").cast("string").alias("COD_STCO_ACDM"),
        #f.col("DATA_SITUACAO_ACADEMICA").cast("string").alias("DAT_STCO_ACDM"),
        f.to_date(f.col("DATA_SITUACAO_ACADEMICA"), "dd/MM/yyyy").alias("DAT_STCO_ACDM"),
        f.col("DESCRICAO_SITUACAO_ACADEMICA").cast("string").alias("DSC_STCO_ACDM"),
        f.col("CODIGO_UNIDADE").cast("string").alias("CODIGO_UNIDADE"),
        f.col("NOME_UNIDADE").cast("string").alias("COD_UNDE"),
        f.col("UF").cast("string").alias("NOM_UNDE"),
        f.col("REGIONAL").cast("string").alias("SGL_UF"),
        f.col("MARCA").cast("string").alias("TIP_MRCA"),
        f.col("TIPO_CURSO").cast("string").alias("TIP_CRSO"),
        f.col("DATA_INICIO_CURSO").cast("date").alias("DAT_INI_CURS"),
        f.col("DATA_FIM_CURSO").cast("date").alias("DAT_FIM_CURS"),
        f.col("DT_FOTO").cast("date").alias("DAT_FOTO")
        #f.col("DATA_INICIO_CURSO").cast("string").alias("DAT_INI_CURS"),
        #f.col("DATA_FIM_CURSO").cast("string").alias("DAT_FIM_CURS"),
        #f.col("DT_FOTO").cast("string").alias("DAT_PROC")
        #f.col("DATA_INICIO_CURSO").cast("string").alias("DAT_INI_CURS"),
        #f.col("DATA_FIM_CURSO").cast("string").alias("DAT_FIM_CURS"),
        #f.to_date(trim(f.col("DT_FOTO")), "dd/MM/yyyy").alias("DAT_PROC")
        #to_timestamp(f.col("DATA_INICIO_CURSO"),'MM-dd-yyyy HH:mm:ss.SSSS').alias("DAT_INI_CURS"),
        #to_timestamp(f.col("DATA_FIM_CURSO"),'MM-dd-yyyy HH:mm:ss.SSSS').alias("DAT_FIM_CURS"),
        #to_timestamp(f.col("DT_FOTO"),'MM-dd-yyyy HH:mm:ss.SSSS').alias("DAT_PROC")
    ))
    
    df_alunsitu_presencial = (df.filter(~(f.col('DAT_STCO_ACDM').isin('18/12/0015','23/09/0020','10/12/0200','01/12/0206','05/12/0206','10/12/0206','14/02/0208','17/02/0208','02/09/0218','12/12/0220'))))
    
    df_alunsitu_presencial.withColumn("DAT_STCO_ACDM",f.to_date(f.col('DAT_STCO_ACDM'), "dd/MM/yyyy"))
    
    
    #group by originais
    win = Window.partitionBy(f.col("COD_UNDE_ALNO_ESPC")).orderBy(f.col("DAT_STCO_ACDM").desc())  
    df_alunsitu_presencial = (df_alunsitu_presencial
                            .withColumn("row", f.row_number().over(win))
                            .filter((f.col("row") == '1')))  

    df_alunsitu_presencial = (
                        df_alunsitu_presencial
                        .withColumn("STCO_ACDM", 
                            f.when(f.col("COD_STCO_ACDM").isin('C','P'), 'ATIVO')
                            .when((f.col("COD_STCO_ACDM").isin('D','E','N','R','T','X','S','F','M','Err')),"INATIVO")
                            .otherwise(f.lit('NAO ENCONTRATO'))
                                   )
                   )
    
    return df_alunsitu_presencial