#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname "$0")/.."
python3 - <<'PY'
from pathlib import Path
import secrets
root=Path.cwd()
target=root/'.env'
if not target.exists():
    text=(root/'.env.example').read_text().replace('MINIO_ROOT_PASSWORD=\n','MINIO_ROOT_PASSWORD='+secrets.token_hex(24)+'\n')
    target.write_text(text)
    target.chmod(0o600)
    print('PASS project Docker .env created; password kept private.')
else:
    print('PASS existing Docker .env retained.')
(root.parent/'docker-runtime/evidence').mkdir(parents=True,exist_ok=True)
(root.parent/'docker-runtime/artifacts').mkdir(parents=True,exist_ok=True)
(root.parent/'.cache/ivy/jars').mkdir(parents=True,exist_ok=True)
print('PASS output directories ready. Course lab settings and native .env unchanged.')
PY
