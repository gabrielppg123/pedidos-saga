"""Isolated fresh-data integration test for Pedidos Saga (Python 3.10+)."""
import datetime as dt
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid

ROOT = Path.cwd().resolve()
APPS = ['order-service', 'orchestrator-service', 'product-validation-service', 'payment-service', 'inventory-service']
SERVICES = APPS + ['order-db', 'product-db', 'payment-db', 'inventory-db', 'kafka', 'redpanda-console']
COUNTS = dict(zip(APPS, [1, 4, 2, 2, 2]))
PORTS = {27017: 37017, 15434: 25434, 5433: 15433, 5434: 15435, 2181: 12181, 9092: 19092, 9081: 19081, 3000: 13000, 9080: 19080, 8090: 18090, 8091: 18091, 8092: 18092}


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def call(args, cwd=ROOT, timeout=180):
    result = subprocess.run(args, cwd=cwd, capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=timeout)
    if result.returncode:
        raise RuntimeError(f'Command failed: {args[0]} {args[1]} (exit {result.returncode}); inspect locally, no raw output printed.')
    return result.stdout


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    source = ROOT / 'docker-compose.yml'
    setup_path = ROOT / 'scripts/configurar_local.py'
    regression_path = ROOT / 'scripts/regressao_saga.py'
    require(all(p.is_file() for p in (source, setup_path, regression_path)), 'Run in Apps; docker-compose.yml, scripts/configurar_local.py and scripts/regressao_saga.py are required.')
    # Stop original containers separately to avoid doubling Docker memory usage.
    running = call(['docker', 'ps', '--filter', 'label=com.docker.compose.project=pedidos-saga', '--format', '{{.Names}}']).splitlines()
    require(not running, 'Original project is still running. Stop it normally before the isolated test.')
    project = 'saga-fresh-' + uuid.uuid4().hex[:12]
    folder = Path(tempfile.mkdtemp(prefix=project + '-'))
    report = ROOT / 'docs/evidence/fresh-installation' / dt.datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    report.mkdir(parents=True, exist_ok=False)
    print('Isolated project: ' + project, flush=True)
    print('Temporary configuration: ' + str(folder), flush=True)
    print('Evidence: ' + str(report.relative_to(ROOT)), flush=True)
    names = set(call(['docker', 'ps', '-a', '--format', '{{.Names}}']).splitlines())
    volumes = set(call(['docker', 'volume', 'ls', '--format', '{{.Name}}']).splitlines())
    require(not any(n.startswith(project) for n in names | volumes), 'Unexpected existing isolated resources.')
    text = source.read_text(encoding='utf-8-sig')
    text, n = re.subn(r'(?m)^name: pedidos-saga\s*$', 'name: ' + project, text)
    require(n == 1, 'Unexpected Compose project name.')
    text, n = re.subn(r'(?m)^(\s+container_name: )([\w-]+)$', lambda m: m[1] + project + '-' + m[2], text)
    require(n == 11, 'Unexpected number of container names.')
    text, n = re.subn(r'127\.0\.0\.1:(\d+):(\d+)', lambda m: f'127.0.0.1:{PORTS[int(m[1])]}:{m[2]}', text)
    require(n == len(PORTS), 'Unexpected number of port mappings.')
    text = text.replace('EXTERNAL://localhost:9092', 'EXTERNAL://localhost:19092')
    for app in APPS:
        text, n = re.subn(r"(?m)^    build: '\./" + re.escape(app) + r"'$", '    image: pedidos-saga-' + app + ':latest', text)
        require(n == 1, 'Unexpected build definition: ' + app)
        call(['docker', 'image', 'inspect', 'pedidos-saga-' + app + ':latest'])
    compose_file = folder / 'docker-compose.yml'
    compose_file.write_text(text, encoding='utf-8')
    setup = load_module('saga_local_setup', setup_path)
    # Reuse the actual setup code; redirect its resource namespace only.
    setup.ROOT = folder
    setup.PROJECT = project
    setup.CONTAINERS = [project + '-' + name for name in setup.CONTAINERS]
    setup.main()
    compose = ['docker', 'compose', '--project-name', project, '--env-file', str(folder / '.env'), '--file', str(compose_file)]
    cfg = json.loads(call(compose + ['config', '--format', 'json'], folder))
    require(cfg['name'] == project and set(cfg['services']) == set(SERVICES), 'Isolated configuration mismatch.')
    require(all(s['container_name'].startswith(project + '-') for s in cfg['services'].values()), 'Container namespace mismatch.')
    require(set(cfg['volumes']) == {'order-data', 'product-data', 'payment-data', 'inventory-data', 'kafka-data'}, 'Volume set mismatch.')
    require(all(v['name'] == project + '_' + k for k, v in cfg['volumes'].items()), 'Volume namespace mismatch.')
    require(all(p.get('host_ip') == '127.0.0.1' and int(p['published']) in PORTS.values() for s in cfg['services'].values() for p in s.get('ports', [])), 'Port isolation mismatch.')
    require(all(v['name'].startswith(project + '_') for v in cfg['networks'].values()), 'Network namespace mismatch.')
    for service in cfg['services'].values():
        require(all(m['type'] == 'volume' and m['source'] in cfg['volumes'] for m in service.get('volumes', [])), 'Unexpected volume or bind mount.')
    for app in APPS:
        require(cfg['services'][app]['image'] == 'pedidos-saga-' + app + ':latest', 'Image mismatch.')
    call(compose + ['up', '-d', '--no-build', 'order-db', 'product-db', 'payment-db', 'inventory-db', 'kafka', 'redpanda-console'], folder)
    print('Fresh infrastructure started. Checking database and Kafka readiness...', flush=True)
    deadline = time.monotonic() + 240
    infra = ['order-db', 'product-db', 'payment-db', 'inventory-db', 'kafka']
    while True:
        ready = True
        for service in infra:
            name = project + '-' + service
            if service == 'order-db':
                cmd = ['mongosh', '--quiet', '--eval', 'db.adminCommand({ping:1})']
            elif service == 'kafka':
                cmd = ['sh', '-c', 'p=$(find /opt -name kafka-topics.sh -type f | head -n 1); test -n "$p" && sh "$p" --bootstrap-server kafka:29092 --list']
            else:
                cmd = ['sh', '-c', 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB" -h 127.0.0.1']
            try:
                output = call(['docker', 'exec', name] + cmd, timeout=15)
                if service == 'order-db':
                    ready = ready and bool(re.search(r'ok\s*:\s*1', output))
            except (RuntimeError, subprocess.TimeoutExpired):
                ready = False
        if ready:
            break
        require(time.monotonic() < deadline, 'Infrastructure readiness timeout.')
        time.sleep(3)
    call(compose + ['up', '-d', '--no-build', '--no-deps'] + APPS, folder)
    print('Checking all five Spring Boot applications and 11 Kafka assignments...', flush=True)
    deadline = time.monotonic() + 360
    while True:
        ready = []
        for app in APPS:
            logs = call(compose + ['logs', '--no-color', app], folder)
            require('APPLICATION FAILED TO START' not in logs, 'Spring Boot startup failed: ' + app)
            if re.search(r'Started \w+Application in ', logs) and len(set(re.findall(r'partitions assigned: \[([^\]]+)\]', logs))) >= COUNTS[app]:
                ready.append(app)
        if len(ready) == 5:
            break
        require(time.monotonic() < deadline, 'Application readiness timeout; ready: ' + ', '.join(ready))
        time.sleep(5)
    print('5/5 applications started; 11/11 consumer assignments observed.', flush=True)
    regression = load_module('saga_regression', regression_path)
    regression.BASE = 'http://127.0.0.1:13000'
    def inventory():
        out = call(['docker', 'exec', project + '-inventory-db', 'sh', '-c', 'psql -X -v ON_ERROR_STOP=1 -At -F , -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT product_code, available FROM public.inventory ORDER BY product_code"'])
        rows = [line.split(',') for line in out.splitlines() if line.strip()]
        result = {k: int(v) for k, v in rows}
        require(len(result) == len(rows), 'Duplicate product codes in fresh inventory.')
        return result
    regression.inventory = inventory
    require(inventory() == {'BOOKS': 2, 'COMIC_BOOKS': 4, 'MOVIES': 5, 'MUSIC': 9}, 'Fresh inventory seed mismatch.')
    require(regression.api('/events/all') == [], 'Fresh event database is not empty.')
    print('Fresh stock seed and empty event database verified.', flush=True)
    regression.run(report)
    require(len(regression.api('/events/all')) == 7, 'Unexpected final event count.')
    # Explicitly scoped cleanup: only resources of the generated project.
    call(compose + ['down', '--volumes'], folder)
    call(['docker', 'volume', 'rm', project + '_kafka-data'])
    (folder / '.env').unlink()
    compose_file.unlink()
    folder.rmdir()
    (report / 'installation-summary.json').write_text(json.dumps({'result': 'PASS', 'applications': 5, 'consumerAssignments': 11, 'functionalScenarios': 9, 'freshDatabases': True, 'isolatedCleanup': True, 'images': 'previously built', 'setup': 'original setup logic with isolated namespace'}, indent=2)+'\n', encoding='utf-8')
    print('FRESH INSTALLATION: PASS | isolated resources removed | original project untouched.', flush=True)


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print('FRESH INSTALLATION STOPPED: ' + (str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__), file=sys.stderr)
        print('Isolated resources may remain for diagnosis. Do not rerun or prune volumes.', file=sys.stderr)
        sys.exit(1)
