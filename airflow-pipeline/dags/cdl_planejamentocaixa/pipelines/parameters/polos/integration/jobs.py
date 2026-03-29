polos_parceiros_e_proprios = {
    "DatasetName": "POLOS_PARCEIROS_E_PROPRIOS",
    "Active": True,
    #"SourceSystem": "RAID",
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
            "Output": {"Coalesce": 1},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.polos_parceiros_e_proprios",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_polos_parceiros_e_proprios",
                'Delete': False,
                'ReadFormat': 'csv',
                'RepartitionValue': 100,
                'DatasetName': "POLOS_PARCEIROS_E_PROPRIOS"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}