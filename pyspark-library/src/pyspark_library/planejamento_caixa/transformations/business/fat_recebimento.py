from pyspark.sql import functions as f
from pyspark.sql.functions import *
from datetime import datetime

def join_recebimento(bi_recebimento, bi_acordos_promessas):
    bi_acordos_promessas = bi_acordos_promessas.filter(f.col("NUM_QTDE_PARCELAS") == 1 )
    
    df_bi_recebimento = (bi_recebimento.join(bi_acordos_promessas, 
                           bi_recebimento['cod_parcelamento'] == bi_acordos_promessas['cod_parcelamento'], "left"))
    return df_bi_recebimento.drop(bi_acordos_promessas['cod_parcelamento']).drop(bi_acordos_promessas['COD_CONTRATO'])
  
  
def join_carteira_cobranca(df_bi_recebimento, bi_carteira_cobranca):
    df_bi_recebimento = (df_bi_recebimento.join(bi_carteira_cobranca, 
                           df_bi_recebimento['COD_CONTRATO'] == bi_carteira_cobranca['COD_CONTRATO'], "left"))
    return df_bi_recebimento.drop(bi_carteira_cobranca['COD_CONTRATO']).drop(bi_carteira_cobranca['TIP_MATRICULA'])
  
  
def join_base_zeus(df_bi_recebimento, base_zeus):
    df_bi_recebimento =  (df_bi_recebimento.withColumn("COD_CPFCGC_PES", f.when(f.col("TIP_MATRICULA") == "PRESENCIAL",
                        f.concat(
                        f.lpad(f.col("COD_FILIAL"),3,'0'), f.lit(""), f.substring(f.col('COD_CONTRATO_ORIGEM'), 2, 15)))
                         .otherwise(f.concat(f.lit("EAD"),f.lit(""), f.col("COD_CONTRATO_ORIGEM")))))
    
    df_bi_recebimento = (df_bi_recebimento.join(base_zeus, 
                           df_bi_recebimento['COD_CPFCGC_PES'] == base_zeus['COD_RA_ZEUS'], "left"))
    return df_bi_recebimento.drop(base_zeus['COD_RA_ZEUS'])  


def join_titulos_vertia(df_bi_recebimento, bi_titulos_vertia):
    df_bi_recebimento = (df_bi_recebimento.join(bi_titulos_vertia,
                           f.ltrim(f.rtrim(df_bi_recebimento['COD_CPFCGC_PES'])) == f.ltrim(f.rtrim(bi_titulos_vertia['COD_CPFCGC_PES'])), "left"))
    return df_bi_recebimento.drop(bi_titulos_vertia['COD_CPFCGC_PES']).drop(bi_titulos_vertia["COD_CONTRATO"])  
  
 
def join_originais(df_bi_recebimento, bi_originais):    
    df_bi_recebimento = (df_bi_recebimento.join(bi_originais, 
                           (df_bi_recebimento['COD_PARCELAMENTO'] == bi_originais['COD_PARCELAMENTO_ORI']) &
                           (bi_originais['NOM_NATUREZA_TITULO'] == "MENSALIDADE") &
                           (bi_originais['IND_NATUREZA_REMATRICULA'] == "S"), "left"))
    return df_bi_recebimento.drop(bi_originais['COD_PARCELAMENTO_ORI'])
  

def join_bi_contrato(df_bi_recebimento, bi_contrato):
    df_bi_recebimento = (df_bi_recebimento.join(bi_contrato, 
                           df_bi_recebimento['COD_CONTRATO'] == bi_contrato['COD_CONTRATO'], "left"))
    return df_bi_recebimento.drop(bi_contrato['COD_CONTRATO'])   
    
    
def join_polos_unidades(df_bi_recebimento, polos_unidades, bi_carteira_cobranca):
    df_bi_recebimento = df_bi_recebimento.drop(bi_carteira_cobranca["COD_FILIAL"])
    df_bi_recebimento = (df_bi_recebimento.join(polos_unidades, 
                           (df_bi_recebimento['COD_FILIAL'] == polos_unidades['COD_CLBR']) &
                           (df_bi_recebimento['COD_FILIAL'] == polos_unidades['COD_OLMP']), "left"))
    
    return df_bi_recebimento.drop(polos_unidades['COD_OLMP']).drop(polos_unidades['COD_CLBR'])
  
      
def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):
    polos_unidades = inputs['df_polos_parceiros_e_proprios']
    bi_acordos_promessas = inputs['df_bi_acordos_promessas']
    bi_originais = inputs['df_bi_originais']
    bi_titulos_vertia = inputs['df_titulos_vertia']
    base_zeus = inputs['df_base_zeus']
    bi_recebimento = inputs['df_bi_recebimentos']
    bi_contrato = inputs['df_bi_contrato']
    bi_carteira_cobranca = inputs['df_bi_carteira_cobranca']
    
    
    df_bi_recebimento = join_recebimento(bi_recebimento, bi_acordos_promessas)
    df_bi_recebimento = join_carteira_cobranca(df_bi_recebimento, bi_carteira_cobranca)
    df_bi_recebimento = join_base_zeus(df_bi_recebimento, base_zeus)
    df_bi_recebimento = join_titulos_vertia(df_bi_recebimento, bi_titulos_vertia)
    df_bi_recebimento = join_originais(df_bi_recebimento, bi_originais)
    df_bi_recebimento = join_bi_contrato(df_bi_recebimento, bi_contrato)
    df_bi_recebimento = join_polos_unidades(df_bi_recebimento, polos_unidades, bi_carteira_cobranca)


    df_bi_recebimento = (df_bi_recebimento
    .drop(bi_contrato["NOM_MARCA_CONTRATO"])
    .drop(bi_originais["STA_TITULO"])
    .drop(bi_titulos_vertia["STA_TITULO"])
    .drop(bi_contrato["TIP_MATRICULA"])
    .drop(bi_titulos_vertia["DAT_PAGAMENTO"])
    )
    
    df_bi_recebimento = (df_bi_recebimento.filter(f.col("STA_TITULO") == "PAGO"))    


    df_bi_recebimento = (df_bi_recebimento
                            .withColumn("DSC_CANAL_REPORT",
                            f.when(f.ltrim(f.rtrim(f.col("NOM_USUARIO_ACORDO"))) == "raid-portal-aluno", "raid-portal-aluno")
                            .when((f.col("NOM_GRUPO_USUARIO").isNull()) & (f.ltrim(f.rtrim(f.col("NOM_USUARIO_ACORDO"))) == "adm"), "adm")
                            .otherwise(
                                f.col("NOM_USUARIO_ACORDO")
                        )))

    df_bi_recebimento = (df_bi_recebimento
                            .withColumn("NOM_CARTEIRA",
                            f.when(("TIP_MATRICULA" == f.lit("TIP_MATRICULA")) & (f.col("NOM_MARCA_CONTRATO").isin('ANHANGUERA','UNIDERP')), "AEDU PRESENCIAL")
                            .when(("TIP_MATRICULA" == f.lit("EAD")) & (f.col("NOM_MARCA_CONTRATO").isin('ANHANGUERA','UNIDERP')), "AEDU EAD")
                            .when(("TIP_MATRICULA" == f.lit("PRESENCIAL")) & (f.col("NOM_MARCA_CONTRATO").isin('FAMA','PITAGORAS','UNIC','UNIME','UNOPAR','UNIRONDON')), "DM PRESENCIAL")
                            .when(("TIP_MATRICULA" == f.lit("EAD")) & (f.col("TIP_MATRICULA").isin('UNIME','UNOPAR','PITAGORAS','UNIASSELVI','PITAGORAS','FAMA-MACAPA','UNIC','UNIRONDON')), "UNOPAR EAD")
                        ))

    df_bi_recebimento = (df_bi_recebimento.withColumn("NOM_CANAL_COMISSAO", f.lit("RAID_ATP_INTERVALOR")))

    df_bi_recebimento = (df_bi_recebimento.filter(
                        (f.lower(f.col("NOM_USUARIO_ACORDO")).like("%-mal%")) &
                        (f.lower(f.col("NOM_GRUPO_USUARIO")).like("%atp_malta%")) &
                        (f.col("DAT_PAGAMENTO") >= '2021-09-10')
                        ))

    df_bi_recebimento = (df_bi_recebimento.withColumn("CARTEIRA", f.lit("VERTIA")))

    df_bi_recebimento = (df_bi_recebimento.withColumn("NATUREZA_TITULO", f.lit("MENSALIDADE")))
    df_bi_recebimento = (df_bi_recebimento.withColumn("NATUREZA_REMATRICULA", f.lit("S")))

    df_bi_recebimento = df_bi_recebimento.filter(
                                                (f.col("NUM_DIAS_ATRASO").isNull())|
                                                (f.col("NUM_DIAS_ATRASO") == 0)
                                                )

    df_bi_recebimento = (df_bi_recebimento.select(
        df_bi_recebimento["NOM_CARTEIRA"],
        df_bi_recebimento["DSC_CANAL_REPORT"],
        bi_acordos_promessas["STA_PARCELAMENTO"],
        bi_acordos_promessas["VLR_PRINCIPAL"],
        bi_acordos_promessas["VLR_DESC_PRINCIPAL"],
        bi_acordos_promessas["VLR_MULTA"],
        bi_acordos_promessas["VLR_DESC_MULTA"],
        bi_acordos_promessas["VLR_JUROS_MORA"],
        bi_acordos_promessas["VLR_JUROS_FINANC"],
        bi_acordos_promessas["VLR_DESC_JUROS_FINANC"],
        bi_acordos_promessas["VLR_CORRECAO_MONETARIA"],
        bi_acordos_promessas["VLR_DESC_CORRECAO_MONETARIA"],
        base_zeus["TIP_CURSO_ZEUS"],
        bi_acordos_promessas["VLR_DESC_TAXA_NEGOCIACAO"],
        bi_acordos_promessas["VLR_TAXA_NEGOCIACAO"],
        bi_acordos_promessas["NUM_PAGAMENTO_ENTRADA"],
        bi_recebimento["VLR_PARCELA"],
        df_bi_recebimento["NUM_DIAS_ATRASO"],
        bi_acordos_promessas["COD_CLIENTE"],
        bi_acordos_promessas["COD_CONTATO"],
        df_bi_recebimento["COD_PARCELAMENTO"],
        df_bi_recebimento["TIP_MATRICULA"],
        bi_recebimento["NOM_PRODUTO_PEP"],
        bi_originais["COD_TITULO"],
        bi_recebimento["NOM_GRUPO_USUARIO"],
        bi_recebimento["NOM_USUARIO_ACORDO"],
        bi_originais["DAT_VENCIMENTO"],
        bi_originais["NUM_PARCELA"],
        bi_recebimento["DAT_PAGAMENTO"],
        bi_recebimento["VLR_PAGAMENTO"],
        bi_acordos_promessas["DSC_NATUREZA_REMATRICULA"],
        bi_recebimento["TIP_NATUREZA_TITULO"],
        bi_recebimento["DSC_NATUREZA_TITULO"],
        bi_originais["NUM_MES_COMPETENCIA"],
        bi_originais["NUM_ANO_COMPETENCIA"]
        ))


    return df_bi_recebimento