"""Configure local credentials without printing secrets. Python 3.10+."""
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
from urllib.parse import quote

ROOT = Path(__file__).resolve().parent.parent
PROJECT = 'pedidos-saga'
DATABASES = {'product-db': ('PRODUCT', 'product-validation-service'),
             'payment-db': ('PAYMENT', 'payment-service'),
             'inventory-db': ('INVENTORY', 'inventory-service')}
CONTAINERS = ['order-db', 'order-service', 'kafka'] + list(DATABASES) + [v[1] for v in DATABASES.values()]
KEYS = ['MONGO_ROOT_USERNAME', 'MONGO_ROOT_PASSWORD', 'MONGO_DB_URI',
        'PRODUCT_DB_USER', 'PRODUCT_DB_PASSWORD', 'PAYMENT_DB_USER', 'PAYMENT_DB_PASSWORD',
        'INVENTORY_DB_USER', 'INVENTORY_DB_PASSWORD', 'KAFKA_VOLUME_NAME']


def docker(*args):
    result = subprocess.run(['docker', *args], capture_output=True, text=True, encoding='utf-8', errors='replace', cwd=ROOT)
    if result.returncode:
        raise RuntimeError(f'Docker command failed ({args[0]}). Check Docker Desktop and container names locally.')
    return result.stdout


def inspect(name):
    obj = json.loads(docker('inspect', name))[0]
    if obj['Config'].get('Labels', {}).get('com.docker.compose.project') != PROJECT:
        raise RuntimeError(f'Container {name} belongs to another project.')
    return obj


def env_of(obj):
    return dict(item.split('=', 1) for item in obj['Config']['Env'] if '=' in item)


def check(values):
    for key in KEYS:
        val = values.get(key)
        if not val or any(c in val for c in "\r\n\x00'\\"):
            raise RuntimeError(f'Missing or unsupported characters in {key}. No values printed or files overwritten.')
        if key in os.environ and os.environ[key] != val:
            raise RuntimeError(f'Shell variable {key} conflicts with .env; clear it before continuing.')
    if not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]*', values['KAFKA_VOLUME_NAME']):
        raise RuntimeError('Invalid Kafka volume name.')


def load_env(path):
    values = {}
    for line in path.read_text(encoding='utf-8-sig').splitlines():
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        m = re.fullmatch(r"([A-Z_0-9]+)='([^']*)'", line)
        if not m or m[1] in values:
            raise RuntimeError('Existing .env has an unsupported format; it was not modified.')
        values[m[1]] = m[2]
    check(values)
    return values


def recover():
    mongo = env_of(inspect('order-db'))
    order = env_of(inspect('order-service'))
    values = {'MONGO_ROOT_USERNAME': mongo.get('MONGO_INITDB_ROOT_USERNAME'),
              'MONGO_ROOT_PASSWORD': mongo.get('MONGO_INITDB_ROOT_PASSWORD'),
              'MONGO_DB_URI': order.get('MONGO_DB_URI')}
    for db, (prefix, app) in DATABASES.items():
        db_env, app_env = env_of(inspect(db)), env_of(inspect(app))
        for db_key, app_key, suffix in [('POSTGRES_USER', 'DB_USER', 'USER'), ('POSTGRES_PASSWORD', 'DB_PASSWORD', 'PASSWORD')]:
            if not db_env.get(db_key) or db_env[db_key] != app_env.get(app_key):
                raise RuntimeError(f'Credentials differ between {db} and {app}; no changes made.')
            values[f'{prefix}_DB_{suffix}'] = db_env[db_key]
    mounts = [m for m in inspect('kafka')['Mounts'] if m['Destination'] == '/var/lib/kafka' and m['Type'] == 'volume']
    if len(mounts) != 1:
        raise RuntimeError('Kafka volume could not be identified safely.')
    values['KAFKA_VOLUME_NAME'] = mounts[0]['Name']
    check(values)
    return values


def fresh():
    values = {'MONGO_ROOT_USERNAME': 'saga_admin', 'MONGO_ROOT_PASSWORD': secrets.token_hex(24),
              'KAFKA_VOLUME_NAME': f'{PROJECT}_kafka-data'}
    values['MONGO_DB_URI'] = 'mongodb://' + quote(values['MONGO_ROOT_USERNAME'], safe='') + ':' + quote(values['MONGO_ROOT_PASSWORD'], safe='') + '@order-db:27017/admin?authSource=admin'
    for prefix, _ in DATABASES.values():
        values[f'{prefix}_DB_USER'] = 'saga_' + prefix.lower()
        values[f'{prefix}_DB_PASSWORD'] = secrets.token_hex(24)
    check(values)
    return values


def main():
    path = ROOT / '.env'
    names = set(docker('ps', '-a', '--format', '{{.Names}}').splitlines())
    present = names.intersection(CONTAINERS)
    volumes = set(docker('volume', 'ls', '--format', '{{.Name}}').splitlines())
    if present and present != set(CONTAINERS):
        raise RuntimeError('Only part of the original environment exists; refusing to guess credentials.')
    if path.exists():
        values = load_env(path)
        if present and any(values[k] != v for k, v in recover().items()):
            raise RuntimeError('Existing .env differs from the original containers; it was preserved.')
        if values['KAFKA_VOLUME_NAME'] not in volumes:
            raise RuntimeError('Configured Kafka volume is missing; refusing to silently replace it.')
        print('Existing .env and Kafka volume preserved.')
        return
    if present:
        values = recover()
        if values['KAFKA_VOLUME_NAME'] not in volumes:
            raise RuntimeError('Original Kafka volume is missing.')
        mode = 'Original credentials and Kafka volume recovered.'
    else:
        expected = {f'{PROJECT}_{x}-data' for x in ['order', 'product', 'payment', 'inventory', 'kafka']}
        if expected.intersection(volumes):
            raise RuntimeError('Existing project volumes found without .env or containers; refusing to guess credentials.')
        values = fresh()
        docker('volume', 'create', values['KAFKA_VOLUME_NAME'])
        mode = 'New local credentials and Kafka volume created.'
    content = '# Local configuration. Never commit this file.\n' + ''.join(f"{k}='{values[k]}'\n" for k in KEYS)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'w', encoding='utf-8', newline='\n') as f:
        f.write(content)
    print(mode)
    print('.env ready. No credentials displayed; no containers restarted.')


if __name__ == '__main__':
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        # Never print raw Docker output, environment dictionaries or parsing errors.
        print(str(exc) if isinstance(exc, RuntimeError) else 'Configuration failed. Check local files and Docker.')
        raise SystemExit(1)
