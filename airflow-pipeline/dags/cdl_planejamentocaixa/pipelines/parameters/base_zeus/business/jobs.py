base_zeus = {
    "DatasetName": "base_zeus",
    "Active": True,
    "NumOfDpus": 4,
    "Stages": [
        {
            "ExternalFunction": {
                "Module": "pyspark_library.planejamento_caixa.transformations.business.base_zeus",
                "Parameters": [],
            },
            "Input": [
                {
                    "InputAlias": "acordos_olimpo",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ACORDOS_OLIMPO",
                },
                {
                    "InputAlias": "alunsitu_ead",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ALUNSITU_EAD",
                },
                {
                    "InputAlias": "alunsitu_presencial",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "ALUNSITU_PRESENCIAL",
                },
                {
                    "InputAlias": "recebimento_presencial",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "RECEBIMENTO_PRESENCIAL",
                },
                {
                    "InputAlias": "recebimento_ead",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "RECEBIMENTO_EAD",
                },
                {
                    "InputAlias": "faturamento_presencial",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FATURAMENTO_PRESENCIAL",
                },
                {
                    "InputAlias": "faturamento_ead",
                    "Delete": False,
                    "ReadFormat": "parquet",
                    "RepartitionValue": 40,
                    "DatasetName": "FATURAMENTO_EAD",
                }

            ],
            "Output": {"MergeType": "Replace", "Coalesce": 1},
        }
    ],
}
