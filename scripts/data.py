"""Fetch, verify and upload the complete pinned core input. Never commit raw data."""
import argparse,concurrent.futures,hashlib,json,pathlib,sys
import requests
ROOT=pathlib.Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
(ROOT/'evidence').mkdir(parents=True,exist_ok=True)
p=argparse.ArgumentParser();p.add_argument('action',choices=['download','verify','upload']);a=p.parse_args();m=json.loads((ROOT/'config/data-manifest.json').read_text())
def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(8*1024*1024),b''):h.update(block)
    return h.hexdigest()
def get(e):
    f=ROOT/'data'/e['path'];valid=f.exists() and f.stat().st_size==e['bytes'] and sha(f)==e['sha256']
    if not valid and a.action=='download':
        f.parent.mkdir(parents=True,exist_ok=True);tmp=f.with_suffix('.partial')
        with requests.get(e['url'],stream=True,timeout=120) as r:
            r.raise_for_status()
            with tmp.open('wb') as s:
                for block in r.iter_content(1024*1024):s.write(block)
        assert tmp.stat().st_size==e['bytes'] and sha(tmp)==e['sha256'],e['path'];tmp.replace(f);valid=True
    if not valid:raise RuntimeError('Missing or incorrect source file: '+str(f))
    return e
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:entries=list(pool.map(get,m['files']))
print('Verified',len(entries),'source files;',sum(x['bytes'] for x in entries),'bytes')
if a.action=='upload':
    from betty.storage import client
    from botocore.exceptions import ClientError
    c=client(ROOT)
    try:c.head_bucket(Bucket='betty')
    except ClientError as e:
        if e.response['Error']['Code'] not in ['404','NoSuchBucket']:raise
        c.create_bucket(Bucket='betty')
    def put(e):
        key='raw/'+e['path']
        try:
            h=c.head_object(Bucket='betty',Key=key)
            if h['ContentLength']==e['bytes'] and h.get('Metadata',{}).get('sha256')==e['sha256']:return
        except ClientError as error:
            if error.response['Error']['Code'] not in ['404','NoSuchKey']:raise
        c.upload_file(str(ROOT/'data'/e['path']),'betty',key,ExtraArgs={'Metadata':{'sha256':e['sha256']}})
        h=c.head_object(Bucket='betty',Key=key);assert h['ContentLength']==e['bytes'] and h['Metadata']['sha256']==e['sha256']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:list(pool.map(put,entries))
    remote={o['Key']:o['Size'] for page in c.get_paginator('list_objects_v2').paginate(Bucket='betty',Prefix='raw/') for o in page.get('Contents',[])}
    assert remote=={'raw/'+e['path']:e['bytes'] for e in entries},'Unexpected or missing raw objects'
    print('All source objects verified in s3a://betty/raw')
    (ROOT/'evidence/storage-upload.json').write_text(json.dumps({'objects':len(entries),'bytes':m['bytes'],'destination':'s3a://betty/raw','verification':'source SHA-256, uploaded content length and stored SHA-256 metadata'},indent=2))
else:
    import pyarrow.parquet as pq
    files=list((ROOT/'data/ticks').glob('*.parquet'));rows=sum(pq.ParquetFile(f).metadata.num_rows for f in files)
    ids=pq.read_table(ROOT/'data/matches.parquet',columns=['match_id']).column('match_id').to_pylist()
    assert rows==m['expected_tick_rows'];assert len(ids)==len(set(ids))==m['expected_matches']
    result={'tick_files':len(files),'tick_rows':rows,'metadata_rows':len(ids),'unique_matches':len(set(ids)),'source_bytes':m['bytes']}
    (ROOT/'evidence/data-verification.json').write_text(json.dumps(result,indent=2));print(json.dumps(result,indent=2))
