bi_ciclo_remat = {
    "DatasetName": "BI_CICLO_REMAT",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.dim_ciclo_remat",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "df_ciclo_remat",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "CICLO_REMAT",
                },
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}