ciclo_remat = {
    "DatasetName": "CICLO_REMAT",
    "Active": True,
    #"SourceSystem": "RAID",
    "NumOfDpus": 8,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "spark_pyutil_functions.datamask",
                "Parameters": [
                    {
                        "MaskFields": []
                    }
                ],
            },
            "Input": [
                {
                    "Delete": False,
                    "ReadFormat": "csv",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        {"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 1,
                }
            ],
            "Output": {"Coalesce": 18},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.ciclo_remat",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_ciclo_remat",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "CICLO_REMAT"
                }
            ],
            #"Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_TITULO"], "Coalesce": 1},
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}
