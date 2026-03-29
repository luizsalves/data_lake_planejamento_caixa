from pyspark.sql import functions as f
from pyspark.sql.functions import *
from pyspark.sql import Window
import logging


def execute(spark, inputs, parameters=None, dynamic_parameters=None, write=True):

    df_seller_cate = inputs["df_seller_cate"]

    logging.info("Executando transformações na tabela seller_seller_category")

    df_seller_cate = df_seller_cate.select(
        f.col("id").cast("STRING").alias("cod_id"),
        f.col("name").cast("STRING").alias("nome"),
        f.col("utm_source").cast("STRING").alias("fnte_utm"),
        f.col("utm_campaign").cast("STRING").alias("cmpn_utm"),
        f.col("utm_medium").cast("STRING").alias("mdia_utm"),
        f.col("coupon_prefix").cast("STRING").alias("prfx_utm"),
        f.col("removed").cast("STRING").alias("ind_rmvd"),
        f.col("created_by").cast("STRING").alias("usr_crco"),
        f.col("created_date").cast("TIMESTAMP").alias("dat_crco"),
        f.col("last_modified_by").cast("STRING").alias("usr_ultm_mdfo"),
        f.col("last_modified_date").cast("TIMESTAMP").alias("dat_ultm_mdfo"),
    )

    return df_seller_cate
