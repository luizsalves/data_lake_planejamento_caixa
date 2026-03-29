from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_seller = inputs["df_seller"]

    logging.info("Executando transformações na tabela seller_seller")

    df_seller = df_seller.select(
        f.col("id").cast("string").alias("cod_id"),
        f.col("name").cast("string").alias("nome"),
        f.col("cpf").cast("string").alias("cpf"),
        f.col("birth_date").cast("date").alias("data_nscm"),
        f.col("phone_country_code").cast("string").alias("cod_tlfn_pais"),
        f.col("phone_area_code").cast("string").alias("cod_tlfn_area"),
        f.col("phone_number").cast("string").alias("num_tlfn"),
        f.col("email").cast("string").alias("mail"),
        f.col("removed").cast("string").alias("ind_rmvd"),
        f.col("created_by").cast("string").alias("usr_crco"),
        f.col("created_date").cast("timestamp").alias("dat_crco"),
        f.col("last_modified_by").cast("string").alias("usr_ultm_mdfo"),
        f.col("last_modified_date").cast("timestamp").alias("dat_ultm_mdfo"),
        f.col("seller_unit_id").cast("string").alias("id_unde_vndd"),
        f.col("seller_category_id").cast("string").alias("id_ctgr_vndd"),
        f.col("coupon_code").cast("string").alias("cod_cupm"),
        f.col("external_id").cast("string").alias("id_extn"),
        f.col("sales_channel").cast("string").alias("cnl_vnda"),
    )

    return df_seller
