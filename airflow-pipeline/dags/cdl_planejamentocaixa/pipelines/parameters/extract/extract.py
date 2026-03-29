import os
import boto3
from cdl_planejamentocaixa.pipelines.parameters.extract.list_path_external_bucket import *


def data_outher_bucket():
    aws_access_key_id = os.getenv("AWS_ACCESS_KEY_ID")
    aws_secret_access_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    aws_session_token = os.getenv("AWS_SESSION_TOKEN")
    aws_region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")

    if not aws_access_key_id or not aws_secret_access_key:
        raise ValueError("Variáveis AWS_ACCESS_KEY_ID e AWS_SECRET_ACCESS_KEY não definidas.")

    session = boto3.Session(
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key,
        aws_session_token=aws_session_token,
        region_name=aws_region,
    )

    s3 = session.resource("s3")

    for list_bucket in LIST_EXTERNAL_BUCKET:
        srcbucket = s3.Bucket(list_bucket["srcbucket"])
        destbucket = s3.Bucket(list_bucket["destbucket"])

        for srcbucket_object in srcbucket.objects.filter(Prefix=f'{list_bucket["path_folder"]}/'):
            name_file = srcbucket_object.key.split("/")[-1]
            name_file_key = f"{list_bucket['name_folder'].upper()}/{name_file}"

            copy_source = {
                "Bucket": list_bucket["srcbucket"],
                "Key": srcbucket_object.key,
            }

            destbucket.copy(copy_source, name_file_key)