"""Compare a fixed synthetic ledger snapshot with the latest Silver state."""
import csv
from local_etl import ROOT, connect, run


def differences(db):
    with (ROOT / 'data/control_ledger.csv').open() as source:
        expected = {r['transaction_id']: (r['account_id'], r['transaction_type'],
                    r['business_date'], int(r['amount_cents'])) for r in csv.DictReader(source)}
    actual = {key: tuple(values) for key, *values in db.execute(
        'SELECT id, entity, category, business_date, amount_cents FROM silver')}
    return {key: (expected.get(key), actual.get(key))
            for key in sorted(expected.keys() | actual.keys())
            if expected.get(key) != actual.get(key)}


if __name__ == '__main__':
    with connect(':memory:') as db:
        for name in ('full', 'incremental'):
            run(db, ROOT / f'data/{name}.csv')
        issues = differences(db)
        if issues:
            raise SystemExit(issues)
        print('All ledger entries match Silver.')
