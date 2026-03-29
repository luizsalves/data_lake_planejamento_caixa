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
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_CARTEIRA_COBRANCA"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

bi_isencao_credito_maior_debito = {
    "DatasetName": "BI_ISENCAO_CREDITO_MAIOR_DEBITO",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_isencao_credito_maior_debito",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_isencao_credito_maior_debito",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_ISENCAO_CREDITO_MAIOR_DEBITO"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

bi_isencao_matricula_nao_paga = {
    "DatasetName": "BI_ISENCAO_MATRICULA_NAO_PAGA",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_isencao_matricula_nao_paga",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_isencao_matricula_nao_paga",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_ISENCAO_MATRICULA_NAO_PAGA"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

bi_pep = {
    "DatasetName": "BI_PEP",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_pep",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_pep",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_PEP"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

bi_pma = {
    "DatasetName": "BI_PMA",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_pma",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_pma",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_PMA"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

bi_negativados = {
    "DatasetName": "BI_NEGATIVADOS",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_negativados",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_bi_negativados",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BI_NEGATIVADOS"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

#bi_parcelas = {
#     "DatasetName": "BI_PARCELAS",
#     "Active": True,
#     #"SourceSystem": "RAID",
#     "NumOfDpus": 8,
#     "Stages": [
#         {
#             "ExternalFunction": {
#                 "Module": "spark_pyutil_functions.datamask",
#                 "Parameters": [
#                     {
#                         "MaskFields": []
#                     }
#                 ],
#             },
#             "Input": [
#                 {
#                     "Delete": False,
#                     "ReadFormat": "csv",
#                     "ReadOptions": [
#                         {"OptionName": "header", "OptionValue": "true"},
#                         {"OptionName": "delimiter", "OptionValue": ";"},
#                     ],
#                     "RepartitionValue": 100,
#                 }
#             ],
#             "Output": {"Coalesce": 12},
#         },
#         {
#             "ExternalFunction": {
#                 "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.bi_parcelas",
#                 "Parameters": [],
#             },
#             "Input": [
#                 {
#                 'InputAlias': "df_bi_parcelas",
#                 'Delete': False,
#                 'ReadFormat': 'parquet',
#                 'RepartitionValue': 100,
#                 'DatasetName': "BI_PARCELAS"
#                 }
#             ],
#             "Output": {"MergeType": "Replace", "Coalesce": 1},
#         },
#     ],
# }

isencao_raid = {
    "DatasetName": "ISENCAO_RAID",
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
                    "ReadFormat": "parquet",
                    "ReadOptions": [
                        {"OptionName": "header", "OptionValue": "true"},
                        #{"OptionName": "delimiter", "OptionValue": ";"},
                    ],
                    "RepartitionValue": 100,
                }
            ],
            "Output": {"Coalesce": 12},
        },
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.isencao_raid",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_isencao_raid",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "ISENCAO_RAID"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}

base_zeus = {
    "DatasetName": "BASE_ZEUS",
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
                "Module": "pyspark_library.planejamento_caixa.transformations.raw_integration.base_zeus",
                "Parameters": [],
            },
            "Input": [
                {
                'InputAlias': "df_base_zeus",
                'Delete': False,
                'ReadFormat': 'parquet',
                'RepartitionValue': 100,
                'DatasetName': "BASE_ZEUS"
                }
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        },
    ],
}