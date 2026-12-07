"""Run inside a disposable official hassfest container; source arrives on stdin."""
import json
from pathlib import Path
import subprocess
import sys

root = Path('/github/workspace')
for name, source in json.load(sys.stdin)['files'].items():
    path = root / name
    if '..' in path.parts or not path.is_relative_to(root):
        raise ValueError('Invalid source path')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source)
commands = [
    ['python3', '-m', 'script.hassfest', '--action', 'validate',
     '--integration-path', str(root / 'custom_components/announcement_stream')],
    ['ruff', 'check', '--select', 'F,E9', str(root / 'custom_components')],
]
results = []
for command in commands:
    result = subprocess.run(command, cwd='/usr/src/homeassistant', capture_output=True, text=True)
    results.append(dict(command=command, exit_code=result.returncode,
                        stdout=result.stdout, stderr=result.stderr))
print(json.dumps(results))
sys.exit(int(any(r['exit_code'] for r in results)))
