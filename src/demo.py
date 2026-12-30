"""Deterministic local reference model. No cloud credentials or external dependencies."""
import argparse
import json
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

def load(folder, name):
    return [json.loads(line) for p in sorted((folder / name).glob('*.json'))
            for line in p.read_text(encoding='utf-8').splitlines() if line.strip()]

def valid_customer(r):
    return bool(str(r.get('customer_id') or '').strip() and str(r.get('segment') or '').strip() and isinstance(r.get('sequence'), int)
                and r['sequence'] > 0 and r.get('effective_at'))

def valid_tx(r):
    try:
        a = Decimal(str(r.get('amount')))
        return bool(str(r.get('transaction_id') or '').strip() and str(r.get('customer_id') or '').strip() and str(r.get('branch_id') or '').strip()
                    and r.get('event_at') and isinstance(r.get('sequence'), int)
                    and r['sequence'] > 0 and a.is_finite() and a > 0
                    and a == a.quantize(Decimal('0.01')) and a < Decimal('10000000000000000')
                    and r.get('currency') == 'INR')
    except (InvalidOperation, ValueError, TypeError):
        return False

def latest_versions(rows, key):
    by_version = {}
    for row in rows:
        k = (row[key], row['sequence'])
        if k in by_version and by_version[k] != row:
            raise ValueError(f'Conflicting payload for {k}; source contract violation')
        by_version[k] = row
    return sorted(by_version.values(), key=lambda r: (r[key], r['sequence']))

def run(folder=ROOT / 'sample_data'):
    customers, txs, controls = (load(folder, n) for n in ('customers','transactions','controls'))
    cv = latest_versions([r for r in customers if valid_customer(r)], 'customer_id')
    tv = latest_versions([r for r in txs if valid_tx(r)], 'transaction_id')
    history = []
    groups = defaultdict(list)
    for r in cv: groups[r['customer_id']].append(r)
    for versions in groups.values():
        for i, row in enumerate(versions):
            history.append({**row, 'valid_from_sequence': row['sequence'],
                            'valid_to_sequence': versions[i+1]['sequence'] if i+1<len(versions) else None})
    facts = list({r['transaction_id']:r for r in tv}.values())
    totals = defaultdict(lambda: [0, Decimal('0.00')])
    for r in facts:
        k = (r['event_at'][:10], r['branch_id'], r['currency'])
        totals[k][0] += 1
        totals[k][1] += Decimal(str(r['amount']))
    gold = [{'date':k[0], 'branch_id':k[1], 'currency':k[2], 'count':v[0], 'amount':str(v[1].quantize(Decimal('0.01')))} for k,v in sorted(totals.items())]
    expected = {}
    for r in controls:
        k = (r['date'],r['branch_id'],r['currency'])
        if k in expected and expected[k] != (r['count'], Decimal(r['amount'])):
            raise ValueError(f'Conflicting controls for {k}')
        expected[k] = (r['count'],Decimal(r['amount']))
    recon = []
    for k in sorted(set(expected)|set(totals)):
        actual = tuple(totals[k]) if k in totals else None
        exp = expected.get(k)
        recon.append({'date':k[0],'branch_id':k[1],'currency':k[2],
                      'status':'PASS' if actual == exp else 'FAIL',
                      'expected_count':exp[0] if exp else None,'actual_count':actual[0] if actual else None,
                      'expected_amount':str(exp[1]) if exp else None,'actual_amount':str(actual[1]) if actual else None})
    return {'bronze_counts':{'customers':len(customers),'transactions':len(txs)},
            'customer_history':history,'transactions':facts,'quarantine_customers':[r for r in customers if not valid_customer(r)],
            'quarantine_transactions':[r for r in txs if not valid_tx(r)],'gold_daily_branch':gold,'reconciliation':recon}

if __name__ == '__main__':
    p=argparse.ArgumentParser(); p.add_argument('--input',type=Path,default=ROOT/'sample_data'); p.add_argument('--output',type=Path,default=ROOT/'out'/'demo.json'); args=p.parse_args()
    result=run(args.input); args.output.parent.mkdir(parents=True,exist_ok=True); args.output.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'bronze':result['bronze_counts'],'customer_versions':len(result['customer_history']),'silver_transactions':len(result['transactions']),'quarantined':len(result['quarantine_transactions'])+len(result['quarantine_customers']),'reconciliation':result['reconciliation']},indent=2))
    raise SystemExit(any(r['status']!='PASS' for r in result['reconciliation']))
