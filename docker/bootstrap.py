"""One-time Docker preparation: verified connectors and unchanged raw Parquet."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import requests

ROOT = Path('/opt/betty')


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def jars():
    dest = Path('/opt/spark/extra-jars')
    dest.mkdir(parents=True, exist_ok=True)
    (ROOT / 'artifacts/events').mkdir(parents=True, exist_ok=True)
    for spec in json.loads((ROOT / 'docker/jars.json').read_text()):
        target = dest / spec['filename']
        if target.exists() and digest(target) == spec['sha256']:
            print('PASS connector:', spec['filename'], '(already verified)', flush=True)
            continue
        cached = Path('/seed-jars') / spec['cached_name']
        if cached.exists() and digest(cached) == spec['sha256']:
            shutil.copyfile(cached, target)
        else:
            with requests.get(spec['url'], stream=True, timeout=120) as r:
                r.raise_for_status()
                with target.open('wb') as f:
                    for block in r.iter_content(1024 * 1024):
                        f.write(block)
        if digest(target) != spec['sha256']:
            raise RuntimeError('Connector checksum failed: ' + spec['filename'])
        print('PASS connector:', spec['filename'], flush=True)


def seed():
    subprocess.run([sys.executable, str(ROOT / 'scripts/data.py'), 'verify'], check=True)
    subprocess.run([sys.executable, str(ROOT / 'scripts/data.py'), 'upload'], check=True)
    sys.path.insert(0, str(ROOT / 'src'))
    from betty.storage import client
    c = client(ROOT)
    manifest = json.loads((ROOT / 'config/data-manifest.json').read_text())
    files = [e for e in manifest['files'] if e['path'].startswith('ticks/')][:20]
    files.append(next(e for e in manifest['files'] if e['path'] == 'matches.parquet'))
    for spec in files:
        c.copy_object(Bucket='betty', Key='demo-slice/' + spec['path'],
                      CopySource={'Bucket': 'betty', 'Key': 'raw/' + spec['path']})
    marker = {'revision': manifest['revision'], 'raw_objects': len(manifest['files']),
              'raw_bytes': manifest['bytes'], 'ticks_expected': manifest['expected_tick_rows'],
              'matches_expected': manifest['expected_matches']}
    c.put_object(Bucket='betty', Key='control/input-ready.json', Body=json.dumps(marker).encode())
    print('PASS full raw data and separately labeled 20-shard rehearsal input ready.', flush=True)


if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('action', choices=['jars', 'seed'])
    a = p.parse_args()
    {'jars': jars, 'seed': seed}[a.action]()
