from pyspark.sql import functions as f
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_base_zeus = inputs['df_base_zeus']

    logging.info("Executando transformações na tabela base_zeus")
    
    df_base_zeus = (df_base_zeus.select(
        f.col("DATA_PROCESSO").cast("date").alias("DAT_PROCESSO"),
        #f.col("MODALIDADE").cast("string").alias("DSC_MODALIDADE"),
        #f.col("TIPO_EAD").cast("string").alias("TIP_EAD"),
        #f.col("MARCA").cast("string").alias("DSC_MARCA"),
        #f.col("CODIGO_UNIDADE").cast("string").alias("COD_UNIDADE"),
       # f.col("UF").cast("string").alias("DSC_UF"),
        #f.col("POLO_PROPRIO_PARCEIRO").cast("string").alias("DSC_POLO_PROPRIO_PARCEIRO"),
        f.col("NOME_CURSO").cast("string").alias("NOM_CURSO"),
        f.col("TIPO_CURSO").cast("string").alias("TIP_CURSO_ZEUS"),
        #f.col("FLAG_POS_GRADUACAO").cast("string").alias("IND_POS_GRADUACAO"),
        f.col("RA_COB").cast("string").alias("COD_RA_ZEUS"),
        f.col("CPF_ALUNO").cast("string").alias("COD_CPF_ALUNO"),
        #f.col("CODIGO_PERIODO_MATRICULA").cast("string").alias("COD_PERIODO_MATRICULA"),
        f.col("CODIGO_SITUACAO_ACADEMICA").cast("string").alias("COD_SITUACAO_ACADEMICA"),
        f.col("DESCRICAO_SITUACAO_ACADEMICA").cast("string").alias("DSC_SITUACAO_ACADEMICA"),
        f.col("DATA_SITUACAO_ACADEMICA").cast("string").alias("DAT_SITUACAO_ACADEMICA"),
       # f.col("ADIMPLENCIA").cast("string").alias("DSC_ADIMPLENCIA"),
        f.col("STATUS_OPERACAO").cast("string").alias("STA_OPERACAO_ZEUS"),
        #f.col("TIPO_OPERACAO").cast("string").alias("TIP_OPERACAO"),
        #f.col("TIPO_OPERACAO_DETALHADO").cast("string").alias("TIP_OPERACAO_DETALHADO"),
        #f.col("CLUSTER_REMATRICULA").cast("string").alias("DSC_CLUSTER_REMATRICULA"),
        #f.col("PEP_STATUS").cast("string").alias("DSC_PEP_STATUS"),
        #f.col("PRODUTO_PEP").cast("string").alias("DSC_PRODUTO_PEP"),
        #f.col("FORMA_PAGAMENTO").cast("string").alias("DSC_FORMA_PAGAMENTO"),
        #f.col("TIPO_MARCACAO_STATUS_OPERACAO").cast("string").alias("TIP_MARCACAO_STATUS_OPERACAO"),
        #f.col("DATA_FIM_CURSO").cast("date").alias("DAT_FIM_CURSO"),
        #f.col("DATA_INICIO_CURSO").cast("date").alias("DAT_INICIO_CURSO"),
        f.col("TIPO_ALUNO").cast("string").alias("TIP_ALUNO")
    ))

    
    #df_base_zeus = (df_base_zeus.select('COD_RA_ZEUS','TIP_CURSO_ZEUS','STA_OPERACAO_ZEUS'))
    
    
    df_base_zeus = df_base_zeus.withColumn("DSC_TIPO_CURSO_ZEUS", f.when(df_base_zeus.TIP_CURSO_ZEUS == "1","01-PRÉ-VESTIBULAR")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "2","02-CAPACITAÇÃO PROFISSIONAL")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "3","03-GRADUACÃO - EAD")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "4","04-PÓS-GRADUAÇÃO - EAD")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "5","05-EVENTOS")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "6","06-PALESTRAS")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "7","07-EXTENSÃO")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "8","08-MESTRADO PROFISSIONAL")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "9","09-CURSOS VIRTUAIS")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "10","10-CURSOS EXTINTOS")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "11","11-CURSOS CORPORATIVOS - EXTENSÃO")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "12","12-CURSOS CORPORATIVOS - PÓS GRADUAÇÃO")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "14","14-PÓS-GRADUAÇÃO WEB - EAD")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "20","20-CURSOS LIVRES")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "22","22-GRADUAÇÃO EAD UNIASSELVI")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "23","23-PÓS-GRADUAÇÃO PRESENCIAL")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "24","24-UNIVERSIDADE KROTON")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "28","28-CURSOS EXTERNOS")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "P","P-Curso de Graduação Modular")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "G","G-Curso de Graduação Regular")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "X","X-Curso de Extensão - Idiomas")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "E","E-Curso de Pós-Graduação")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "D","D-Curso de Disciplinas Isoladas")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "Y","Y-Curso de Estudo Dirigido")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "R","R-Curso de Residência Médica")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "C","C-Curso de Ciclo Básico")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "V","V-REVER*")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "I","I-Cursos de Graduação EAD")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "J","J-Curso de Pós-Graduação EAD")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "W","W-SemiPresencial")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS == "T","T-Pronatec")
                                 .when(df_base_zeus.TIP_CURSO_ZEUS.isNull() ,"")
                                 .otherwise(df_base_zeus.TIP_CURSO_ZEUS))
                                 
                                 
    df_base_zeus = df_base_zeus.dropDuplicates(['COD_RA_ZEUS'])

    return df_base_zeus