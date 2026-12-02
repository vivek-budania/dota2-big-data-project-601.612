"""Run the saved before or after Spark implementation from your terminal.

    python3 main.py before 3
    python3 main.py after 3

This launcher does not change the query calculations or recorded benchmark results.
"""
import argparse
from datetime import datetime
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
JARS = ','.join('/opt/spark/extra-jars/' + name for name in (
    'hadoop-aws-3.4.1.jar', 'bundle-2.24.6.jar', 'wildfly-openssl-1.1.3.Final.jar'))


def run_before(question):
    run_query('before', question)


def run_after(question):
    run_query('after', question)


def run_query(version, question):
    subprocess.run(['docker', 'info', '--format', '{{.ServerVersion}}'], check=True,
                   stdout=subprocess.DEVNULL)
    workspace = Path(os.environ.get('BETTY_BIND_ROOT', '/private/tmp/betty-docker-phase3'))
    subprocess.run([sys.executable, str(ROOT/'docker/stage_workspace.py'), str(workspace)], check=True)
    env = os.environ.copy()
    env['BETTY_BIND_ROOT'] = str(workspace)
    env['COMPOSE_FILE'] = str(ROOT/'docker/compose.yaml') + ':' + str(ROOT/'docker/compose.staged.yaml')
    compose = ['docker', 'compose', '--project-directory', str(ROOT/'docker')]
    subprocess.run(compose + ['up', '-d', '--wait'], env=env, cwd=ROOT, check=True)
    run = datetime.now().strftime(f'live-q{question}-{version}-%Y%m%d-%H%M%S-%f')
    saved = ROOT/'docker-runtime/live'/run
    saved.mkdir(parents=True)
    command = compose + ['exec', '-T', 'spark-master', '/opt/spark/bin/spark-submit',
        '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
        '--driver-memory', '768m', '--executor-memory', '1g', '--total-executor-cores', '2',
        '--conf', 'spark.executor.cores=2', '--jars', JARS,
        f'/opt/betty/phase3/{version}/dota2_project.py', '--part', str(question), '--run', run]
    (saved/'command.json').write_text(json.dumps(command, indent=2))
    print(f'\nQ{question} — {version.upper()} | full input | 1 GiB executor | 2 cores', flush=True)
    print('While running: http://localhost:4040 → Stages', flush=True)
    # Prevent idle sleep on macOS. Startup and evidence collection are outside query timing.
    prefix = ['caffeinate', '-i'] if sys.platform == 'darwin' else []
    subprocess.run(prefix + command, env=env, cwd=ROOT, check=True)
    subprocess.run(compose + ['exec', '-T', 'spark-master', 'python3',
        '/opt/betty/docker/collect_evidence.py', '--run', run, '--question', f'q{question}'],
        env=env, cwd=ROOT, check=True)
    output = workspace/'docker-runtime/evidence'/run/f'q{question}'
    shutil.copytree(output, saved, dirs_exist_ok=True)
    result = json.loads((saved/'result.json').read_text())
    reference_path = ROOT/'phase3'/'before'/'results'/f'q{question}'/'run-1'/'result.json'
    reference = json.loads(reference_path.read_text())['result']
    key = {1:'deficit', 2:'disagreement_matches', 3:'duration_band', 4:'hero'}[question]
    expected = sorted(reference, key=lambda r:r[key])
    actual = sorted(result['result'], key=lambda r:r[key])
    assert len(expected) == len(actual)
    for left, right in zip(expected, actual):
        assert left.keys() == right.keys()
        for field, value in left.items():
            assert (math.isclose(value, right[field], rel_tol=1e-10, abs_tol=1e-10)
                    if isinstance(value, float) else value == right[field]), field
    assert result['clock_check_passed'] and result['result_checks_passed']
    metrics = json.loads((saved/'metrics.json').read_text())['totals']
    target = json.loads((saved/'screenshot-target.json').read_text())['url']
    print(f'\nQ{question} {version.upper()} — answers match the benchmark baseline')
    print(f"This run: {result['seconds']:.2f} seconds")
    print(f"Shuffle writes: {metrics['shuffle_write_bytes']/1e9:.3f} GB")
    print(f"Disk spill: {metrics['disk_spill_bytes']/1e9:.3f} GB")
    print('Slowest stage (remains available after completion):', target)
    print('Saved evidence:', saved)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('version', choices=['before', 'after'])
    parser.add_argument('question', type=int, choices=[1, 2, 3, 4])
    args = parser.parse_args()
    try:
        (run_before if args.version == 'before' else run_after)(args.question)
    except subprocess.CalledProcessError as error:
        print('Run stopped. Check the error above; make sure Docker Desktop is running.', file=sys.stderr)
        sys.exit(error.returncode or 1)
