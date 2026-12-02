"""Copy project inputs to a Docker-accessible folder without copying credentials."""
import argparse
from pathlib import Path
import shutil

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('destination', type=Path)
args = parser.parse_args()
destination = args.destination.resolve()
if destination == root or root in destination.parents:
    parser.error('Choose a staging directory outside the repository')
for name in ['src', 'scripts', 'config', 'docker', 'data', '.cache/ivy/jars']:
    shutil.copytree(root/name, destination/name, dirs_exist_ok=True,
                    ignore=shutil.ignore_patterns('.env', '__pycache__', '*.pyc'))
# Only runnable code is needed in containers, not saved benchmark evidence.
for side in ('before', 'after'):
    target = destination / 'phase3' / side
    target.mkdir(parents=True, exist_ok=True)
    shutil.copy2(root / 'phase3' / side / 'dota2_project.py', target / 'dota2_project.py')
for name in ['evidence', 'artifacts']:
    (destination/'docker-runtime'/name).mkdir(parents=True, exist_ok=True)
print('Staged project files at', destination)
