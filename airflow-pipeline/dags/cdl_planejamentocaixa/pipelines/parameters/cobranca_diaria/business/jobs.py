cd_carteira = {
    "DatasetName": "cd_carteira",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.cd_carteira",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "bi_carteira_cobranca",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_CARTEIRA_COBRANCA",
                },
                {
                    "InputAlias": "bi_isencao_credito_maior_debito",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_ISENCAO_CREDITO_MAIOR_DEBITO",
                },
                {
                    "InputAlias": "bi_isencao_matricula_nao_paga",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_ISENCAO_MATRICULA_NAO_PAGA",
                },
                {
                    "InputAlias": "bi_pep",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_PEP",
                },
                {
                    "InputAlias": "bi_pma",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_PMA",
                },
                {
                    "InputAlias": "bi_negativados",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BI_NEGATIVADOS",
                },
                {
                    "InputAlias": "isencao_raid",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ISENCAO_RAID",
                },
                {
                    "InputAlias": "base_zeus",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "BASE_ZEUS",
                }
            ],
            #"Output": {"MergeType": "Replace", "Coalesce": 1},
            #"Output": {"MergeType": "Upsert/Delta", "Coalesce": 1}
            "Output": {"MergeType": "Upsert/Delta","MergeKeys": ["COD_CONTRATO","DAT_PROCESSAMENTO"], "Coalesce": 1},
        }
    ],
}

analitic_cd_carteira = {
    "DatasetName": "analitic_cd_carteira",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.analitic_cd_carteira",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "cd_carteira",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "cd_carteira",
                }
                
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}

analitic_cd_carteira_00001 = {
    "DatasetName": "analitic_cd_carteira_00001",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.analitic_cd_carteira_00001",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "cd_carteira",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "cd_carteira",
                }
                
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}

analitic_cd_carteira_00002 = {
    "DatasetName": "analitic_cd_carteira_00002",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.analitic_cd_carteira_00002",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "cd_carteira",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "cd_carteira",
                }
                
            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}