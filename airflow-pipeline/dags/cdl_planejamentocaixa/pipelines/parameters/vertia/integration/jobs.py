titulos_vertia = {
    "DatasetName": "TITULOS_VERTIA",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.titulos_vertia",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_titulos_vertia",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "TITULOS_VERTIA"
                }
            ],
            #"Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_TITULO"], "Coalesce": 1},
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}
