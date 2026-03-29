from pyspark.sql import functions as f
from pyspark.sql import Window


def execute(spark, inputs, parameters=None, dynamic_parameters=None):
    df = inputs['df_bi_carteira_cobranca']

    win = Window.partitionBy('COD_CONTRATO').orderBy(
        f.col("DAT_PROCESSAMENTO").desc())

    df = (df.select(
        f.row_number().over(win).alias("row"),
        'COD_CLIENTE',
        'NOM_CLIENTE',
        'COD_CONTRATO',
        'DSC_CPF_CNPJ',
        'LCL_CIDADE',
        'EST_UF',
        'DAT_NASCIMENTO',
        'END_LOGRADOURO',
        'END_COMPLEMENTO',
        'END_BAIRRO',
        'DSC_CEP',
        'EML_EMAIL',
        'DSC_TELEFONE_FIXO',
        'DSC_TELEFONE_CELULAR',
        'DAT_CADASTRO',
        'DSC_SEXO',
        'DSC_RG',
        'DSC_ESTADO_CIVIL',
        'NUM_SERIE_ACADEMICA',
        'COD_CD_CURSO',
        'NOM_CURSO',
        'TIP_CURSO',
        'CLS_PRODUTO_PEP',
        'DSC_IC_FNU',
        'DSC_IC_FIES',
        'DAT_INICIO_CURSO',
        'DAT_FIM_CURSO',
        'DAT_INICIO_MATRICULA',
        'DAT_FIM_MATRICULA',
        'NOM_NM_RESPONSAVEL',
        'DSC_CPF_RESPONSAVEL',
        'CLS_CLASSE_DEBITO',
        'CLS_SCORE_COLLECTION',
        'CLS_SCORE_GLOBAL',
        'CLS_CLUSTER',
        'DSC_ST_PEP',
        f.to_date(f.col('DAT_PROCESSAMENTO'), 'dd/MM/yyyy').alias('DAT_PROCESSAMENTO'),
        'COD_CONTRATO_ORIGEM')
        .filter('row == 1')
        .distinct()
        .withColumn('COD_CONTRATO', f.row_number().over(Window.orderBy((f.to_date(f.col('DAT_PROCESSAMENTO'), 'dd/MM/yyyy')))))
        .drop('row'))

    return (df.select('COD_CLIENTE',
                      'NOM_CLIENTE',
                      'COD_CONTRATO',
                      'DSC_CPF_CNPJ',
                      'LCL_CIDADE',
                      'EST_UF',
                      'DAT_NASCIMENTO',
                      'END_LOGRADOURO',
                      'END_COMPLEMENTO',
                      'END_BAIRRO',
                      'DSC_CEP',
                      'EML_EMAIL',
                      'DSC_TELEFONE_FIXO',
                      'DSC_TELEFONE_CELULAR',
                      'DAT_CADASTRO',
                      'DSC_SEXO',
                      'DSC_RG',
                      'DSC_ESTADO_CIVIL',
                      'NUM_SERIE_ACADEMICA',
                      'COD_CD_CURSO',
                      'NOM_CURSO',
                      'TIP_CURSO',
                      'CLS_PRODUTO_PEP',
                      'DSC_IC_FNU',
                      'DSC_IC_FIES',
                      'DAT_INICIO_CURSO',
                      'DAT_FIM_CURSO',
                      'DAT_INICIO_MATRICULA',
                      'DAT_FIM_MATRICULA',
                      'NOM_NM_RESPONSAVEL',
                      'DSC_CPF_RESPONSAVEL',
                      'CLS_CLASSE_DEBITO',
                      'CLS_SCORE_COLLECTION',
                      'CLS_SCORE_GLOBAL',
                      'CLS_CLUSTER',
                      'DSC_ST_PEP',
                      'DAT_PROCESSAMENTO',
                      'COD_CONTRATO_ORIGEM'))