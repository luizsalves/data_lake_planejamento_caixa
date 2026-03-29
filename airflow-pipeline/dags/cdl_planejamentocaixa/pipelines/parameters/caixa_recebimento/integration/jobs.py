bi_recebimentos = {
    "DatasetName": "BI_RECEBIMENTOS",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_recebimentos",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_recebimentos",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_RECEBIMENTOS"
                }
            ],
            #"Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_TITULO"], "Coalesce": 1},
            "Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}
