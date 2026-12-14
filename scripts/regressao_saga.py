"""Functional regression for Pedidos Saga. Run from the Apps directory."""
import datetime as dt
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, ProxyHandler

BASE = 'http://127.0.0.1:3000'
HTTP = build_opener(ProxyHandler({}))
ORC = 'ORCHESTRATOR'
PROD = 'PRODUCT_VALIDATION_SERVICE'
PAY = 'PAYMENT_SERVICE'
INV = 'INVENTORY_SERVICE'
OK = 'SUCCESS'
FAIL = 'FAIL'
PENDING = 'ROLLBACK_PENDING'


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def api(path, body=None):
    data = None if body is None else json.dumps(body).encode('utf-8')
    request = Request(BASE + path, data=data, headers={'Content-Type': 'application/json'})
    with HTTP.open(request, timeout=15) as response:
        return json.load(response)


def inventory():
    sql = 'SELECT product_code, available FROM public.inventory ORDER BY product_code;'
    result = subprocess.run([
        'docker', 'exec', '-i', 'inventory-db', 'sh', '-c',
        'psql -X -v ON_ERROR_STOP=1 -At -F , -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
    ], input=sql+'\n', text=True, capture_output=True, check=True, timeout=30)
    rows = [line.split(',') for line in result.stdout.splitlines() if line.strip()]
    values = {code: int(quantity) for code, quantity in rows}
    require(len(values) == len(rows), 'Duplicate inventory product codes')
    return values


def item(code, value, quantity):
    return {'product': {'code': code, 'unitValue': value}, 'quantity': quantity}


def wait_final(order_id):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            event = api('/events?' + urlencode({'orderId': order_id}))
        except HTTPError as exc:
            if exc.code != 404:
                raise
            event = None
        if isinstance(event, dict) and event.get('source') == ORC and event.get('status') in (OK, FAIL):
            history = event.get('eventHistory') or []
            if history and history[-1].get('source') == ORC and history[-1].get('status') == event['status'] and history[-1].get('message', '').startswith('Saga finished'):
                return event
        time.sleep(0.5)
    raise RuntimeError('No final event for order ' + order_id)


def save(folder, name, value):
    (folder / (name + '.json')).write_text(json.dumps(value, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')


def run(folder):
    result = []
    events = {}
    stock = inventory()
    save(folder, 'estoque-inicial', stock)
    require(stock.get('MUSIC', 0) >= 2 and stock.get('COMIC_BOOKS', 0) >= 1, 'Insufficient initial stock for success cases; no new orders sent')
    require(stock['MUSIC'] < 100 and stock['COMIC_BOOKS'] < 100, 'Stock is too high for the intended failure cases; no new orders sent')
    success = [(ORC, OK), (PROD, OK), (PAY, OK), (INV, OK), (ORC, OK)]
    invalid = [(ORC, OK), (PROD, PENDING), (PROD, FAIL), (ORC, FAIL)]
    payment_fail = [(ORC, OK), (PROD, OK), (PAY, PENDING), (PAY, FAIL), (PROD, FAIL), (ORC, FAIL)]
    inventory_fail = [(ORC, OK), (PROD, OK), (PAY, OK), (INV, PENDING), (INV, FAIL), (PAY, FAIL), (PROD, FAIL), (ORC, FAIL)]
    cases = [
        ('TC01', [item('MUSIC', 50, 1)], OK, 50, 1, success, None, {'MUSIC': -1}),
        ('TC02', [item('MUSIC', 50, 1), item('COMIC_BOOKS', 30, 1)], OK, 80, 2, success, None, {'MUSIC': -1, 'COMIC_BOOKS': -1}),
        ('TC03', [item('PRODUTO_INEXISTENTE', 50, 1)], FAIL, None, 0, invalid, 'Product does not exists in database!', {}),
        ('TC04', [item('MUSIC', 0, 1)], FAIL, 0, 1, payment_fail, 'The minimum amount available is 0.01', {}),
        ('TC05', [item('MUSIC', 50, 100)], FAIL, 5000, 100, inventory_fail, 'Product is out of stock!', {}),
        ('TC06', [item('MUSIC', 50, 1), item('COMIC_BOOKS', 30, 100)], FAIL, 3050, 101, inventory_fail, 'Product is out of stock!', {}),
        ('TC07', [], FAIL, None, 0, invalid, 'Product list is empty!', {}),
    ]
    for name, products, status, amount, count, history, reason, delta in cases:
        before = inventory()
        save(folder, name+'-estoque-antes', before)
        request = {'products': products}
        save(folder, name+'-requisicao', request)
        order = api('/orders', request)
        save(folder, name+'-pedido', order)
        event = wait_final(order['id'])
        save(folder, name+'-evento', event)
        after = inventory()
        save(folder, name+'-estoque-depois', after)
        require(event['orderId'] == order['id'] and event['transactionId'] == order['transactionalId'], name+' correlation mismatch')
        require(event['status'] == status, name+' unexpected status')
        require(event['payload']['totalAmount'] == amount and event['payload']['totalItems'] == count, name+' unexpected totals')
        require([(e['source'], e['status']) for e in event['eventHistory']] == history, name+' unexpected event history')
        if reason:
            require(any(reason in e['message'] for e in event['eventHistory']), name+' unexpected failure reason')
        expected = before.copy()
        for code, change in delta.items():
            expected[code] += change
        require(after == expected, name+' unexpected persisted inventory')
        events[name] = event
        result.append({'test': name, 'result': 'PASS', 'sagaStatus': status, 'inventoryVerified': True})
        save(folder, 'resumo', result)
        print(name+' PASS | Saga '+status+' | inventory OK', flush=True)
    found = api('/events?' + urlencode({'transactionId': events['TC01']['transactionId']}))
    save(folder, 'TC08-consulta', found)
    require(found == events['TC01'], 'TC08 event mismatch')
    result.append({'test': 'TC08', 'result': 'PASS'})
    save(folder, 'resumo', result)
    print('TC08 PASS | transactionId lookup', flush=True)
    all_events = api('/events/all')
    ids = {e['id'] for e in events.values()}
    selected = [e for e in all_events if e['id'] in ids]
    save(folder, 'TC09-eventos', selected)
    require(len(selected) == 7 and {e['id']: e for e in selected} == {e['id']: e for e in events.values()}, 'TC09 event list mismatch')
    result.append({'test': 'TC09', 'result': 'PASS'})
    save(folder, 'resumo', result)
    save(folder, 'estoque-final', inventory())
    print('TC09 PASS | 7 events (2 SUCCESS, 5 FAIL)', flush=True)
    print('REGRESSION: 9/9 PASS', flush=True)


def main():
    require(Path('docker-compose.yml').is_file() and Path('docs/evidence').is_dir(), 'Run from the Apps directory')
    folder = Path('docs/evidence/regression') / dt.datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    folder.mkdir(parents=True, exist_ok=False)
    print('Evidence: '+str(folder), flush=True)
    try:
        run(folder)
    except Exception as exc:
        # Do not print HTTP bodies or database stderr, which may contain sensitive data.
        if isinstance(exc, RuntimeError):
            message = str(exc)
        else:
            message = type(exc).__name__
        print('REGRESSION STOPPED: '+message, file=sys.stderr)
        print('Partial evidence retained. Do not rerun before reviewing the failure.', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
