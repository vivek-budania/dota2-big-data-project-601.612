import os,pathlib
from pyspark.sql import SparkSession

def read_env(root):
    p=root/'.env'
    if p.exists():
        for line in p.read_text().splitlines():
            if line and not line.startswith('#'):
                k,v=line.split('=',1);os.environ.setdefault(k,v)

def create(root, name, s3=False):
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1');read_env(root)
    events=root/'artifacts/events';events.mkdir(parents=True,exist_ok=True)
    b=(SparkSession.builder.master(os.getenv('SPARK_MASTER','local[4]')).appName(name)
       .config('spark.driver.memory',os.getenv('SPARK_DRIVER_MEMORY','4g'))
       .config('spark.sql.shuffle.partitions','64').config('spark.sql.adaptive.enabled','true')
       .config('spark.ui.enabled','true').config('spark.ui.bindAddress',os.getenv('SPARK_UI_BIND_ADDRESS','127.0.0.1'))
       .config('spark.eventLog.enabled','true').config('spark.eventLog.compress','false')
       .config('spark.eventLog.dir',str(events)))
    if os.getenv('SPARK_DRIVER_HOST'):
        b=b.config('spark.driver.host',os.environ['SPARK_DRIVER_HOST'])
    if os.getenv('SPARK_DRIVER_BIND_ADDRESS'):
        b=b.config('spark.driver.bindAddress',os.environ['SPARK_DRIVER_BIND_ADDRESS'])
    if s3:
        if os.getenv('BETTY_S3_JARS_PRELOADED')!='1':
            b=b.config('spark.jars.packages','org.apache.hadoop:hadoop-aws:3.4.1')
        for k,v in {'endpoint':os.getenv('MINIO_ENDPOINT','http://127.0.0.1:9000'), 'endpoint.region':'us-east-1',
                    'path.style.access':'true','connection.ssl.enabled':'false',
                    'access.key':os.environ['MINIO_ROOT_USER'],'secret.key':os.environ['MINIO_ROOT_PASSWORD'],
                    'aws.credentials.provider':'org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider'}.items():
            b=b.config('spark.hadoop.fs.s3a.'+k,v)
    s=b.getOrCreate();s.sparkContext.setLogLevel('WARN');return s
