bi_contrato = {
    "DatasetName": "BI_CONTRATO",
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
                    "RepartitionValue": 100,
                }
            ],
            "Output": {"Coalesce": 12},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_contrato",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_contratos",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_CONTRATO"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

bi_carteira_cobranca = {
    "DatasetName": "BI_CARTEIRA_COBRANCA",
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
                    "RepartitionValue": 100,
                }
            ],
            "Output": {"Coalesce": 12},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_carteira_cobranca",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_carteira_cobranca",
                'Delete': False,
                'ReadFormat': 'csv',
                'RepartitionValue': 100,
                'DatasetName': "BI_CARTEIRA_COBRANCA"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}


bi_originais = {
    "DatasetName": "BI_ORIGINAIS",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_originais",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_originais",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_ORIGINAIS"
                }
            ],
            #"Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_TITULO"], "Coalesce": 1},
            "Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}

bi_acordos_promessas = {
    "DatasetName": "BI_ACORDOS_PROMESSAS",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_acordos_promessas",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_acordos_promessas",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_ACORDOS_PROMESSAS"
                }
            ],
            #"Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_PARCELAMENTO"], "Coalesce": 1},
            "Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}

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


#BASE VEM DO SHAREPOINT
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

bi_parcelas = {
    "DatasetName": "BI_PARCELAS",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_parcelas",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_parcelas",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_PARCELAS"
                }
            ],
            "Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_PARCELAMENTO_PAR","COD_PARCELA"], "Coalesce": 1},
            #"Output": {'MergeType': 'Replace/Partition', "Coalesce": 1}
        },
    ],
}