import os
import boto3
from botocore.config import Config
from .session import read_env

def client(root):
    read_env(root)
    return boto3.client('s3',endpoint_url=os.getenv('MINIO_ENDPOINT','http://127.0.0.1:9000'),
        aws_access_key_id=os.environ['MINIO_ROOT_USER'],aws_secret_access_key=os.environ['MINIO_ROOT_PASSWORD'],
        region_name='us-east-1',config=Config(signature_version='s3v4',s3={'addressing_style':'path'}))
