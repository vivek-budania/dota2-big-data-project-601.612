"""Save executed plans, task/stage metrics, and original Spark event logs."""
import argparse
import collections
import json
from pathlib import Path
import statistics
import zipfile

ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
parser.add_argument('--question', required=True)
args = parser.parse_args()
output = ROOT / 'evidence' / args.run / args.question
result = json.loads((output / 'result.json').read_text())
events = ROOT / 'artifacts/events' / ('eventlog_v2_' + result['application_id'])
groups = collections.defaultdict(set)
executions = collections.defaultdict(set)
stages = {}
plans = {}

for filename in sorted(events.glob('events*')):
    for line in filename.open():
        event = json.loads(line)
        kind = event['Event']
        if kind == 'SparkListenerJobStart':
            properties = event.get('Properties') or {}
            group = properties.get('spark.jobGroup.id')
            groups[group].update(event['Stage IDs'])
            if properties.get('spark.sql.execution.id') is not None:
                executions[group].add(int(properties['spark.sql.execution.id']))
        elif kind == 'SparkListenerStageCompleted':
            info = event['Stage Info']
            key = (info['Stage ID'], info['Stage Attempt ID'])
            stage = stages.setdefault(key, {})
            stage.update(stage_id=key[0], attempt_id=key[1], name=info['Stage Name'],
                         submitted_ms=info['Submission Time'],
                         completed_ms=info['Completion Time'],
                         tasks=info['Number of Tasks'], failure=info.get('Failure Reason'))
        elif kind == 'SparkListenerTaskEnd':
            key = (event['Stage ID'], event['Stage Attempt ID'])
            stage = stages.setdefault(key, {})
            info = event['Task Info']
            launched = info['Launch Time']
            stage['first_task_ms'] = min(stage.get('first_task_ms', launched), launched)
            metrics = event.get('Task Metrics', {})
            for name, value in {
                'input_bytes': metrics.get('Input Metrics', {}).get('Bytes Read', 0),
                'shuffle_read_bytes': (
                    metrics.get('Shuffle Read Metrics', {}).get('Remote Bytes Read', 0) +
                    metrics.get('Shuffle Read Metrics', {}).get('Local Bytes Read', 0)),
                'shuffle_write_bytes': metrics.get('Shuffle Write Metrics', {}).get('Shuffle Bytes Written', 0),
                'memory_spill_bytes': metrics.get('Memory Bytes Spilled', 0),
                'disk_spill_bytes': metrics.get('Disk Bytes Spilled', 0),
            }.items():
                stage[name] = stage.get(name, 0) + value
            if event.get('Task End Reason', {}).get('Reason') == 'Success':
                duration = info['Finish Time'] - launched
                stage.setdefault('task_ms', []).append(duration)
                if duration > stage.get('task_max_ms', -1):
                    stage.update(task_max_ms=duration, longest_task_id=info['Task ID'],
                                 longest_task_index=info['Index'],
                                 longest_task_executor=info['Executor ID'])
        elif kind.endswith(('SparkListenerSQLAdaptiveExecutionUpdate', 'SparkListenerSQLExecutionStart')):
            if 'physicalPlanDescription' in event:
                plans[event['executionId']] = event['physicalPlanDescription']

selected = []
for key, stage in sorted(stages.items()):
    if key[0] not in groups[args.question] or 'completed_ms' not in stage or stage.get('failure'):
        continue
    if 'first_task_ms' not in stage:
        continue
    stage['wall_ms'] = stage['completed_ms'] - stage['submitted_ms']
    stage['before_first_task_ms'] = max(0, stage['first_task_ms'] - stage['submitted_ms'])
    stage['duration_ms'] = stage['completed_ms'] - stage['first_task_ms']
    durations = stage.pop('task_ms', [])
    if durations:
        stage['task_median_ms'] = statistics.median(durations)
        stage['successful_task_attempts'] = len(durations)
    selected.append(stage)
assert selected, 'No completed stages found in the query job group'
slowest = max(selected, key=lambda stage: stage['duration_ms'])
longest = max((stage for stage in selected if 'task_max_ms' in stage),
              key=lambda stage: stage['task_max_ms'])
selection = 'maximum duration from first task launch to stage completion within the timed query job group'
report = {
    'stage_selection': selection,
    'stages': selected,
    'slowest_stage': slowest,
    'slowest_task': {
        'stage_id': longest['stage_id'], 'stage_attempt_id': longest['attempt_id'],
        'task_id': longest['longest_task_id'], 'task_index': longest['longest_task_index'],
        'executor_id': longest['longest_task_executor'], 'duration_ms': longest['task_max_ms'],
    },
    'totals': {name: sum(stage.get(name, 0) for stage in selected) for name in [
        'input_bytes', 'shuffle_read_bytes', 'shuffle_write_bytes',
        'memory_spill_bytes', 'disk_spill_bytes']},
}
(output / 'metrics.json').write_text(json.dumps(report, indent=2))
(output / 'executed-plans.txt').write_text('\n\n'.join(
    plans[number] for number in sorted(executions[args.question]) if number in plans))
url = (f'http://127.0.0.1:18080/history/{result["application_id"]}/stages/stage/'
       f'?id={slowest["stage_id"]}&attempt={slowest["attempt_id"]}')
(output / 'screenshot-target.json').write_text(json.dumps({
    'url': url, 'stage_id': slowest['stage_id'], 'selection': selection}, indent=2))
with zipfile.ZipFile(output / 'event-log.zip', 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
    for filename in events.iterdir():
        if filename.is_file() and not filename.name.startswith('.'):
            archive.write(filename, str(Path(events.name) / filename.name))
print(args.question, 'slowest stage', slowest['stage_id'],
      'duration seconds', slowest['duration_ms'] / 1000,
      'longest task', report['slowest_task']['task_id'], url)
