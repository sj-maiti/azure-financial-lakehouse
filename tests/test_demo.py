import json
import shutil
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from src.demo import run, latest_versions, valid_tx

class FinancialLakehouseTests(unittest.TestCase):
    def setUp(self): self.result=run()
    def test_counts(self):
        self.assertEqual(self.result['bronze_counts'],{'customers':6,'transactions':7})
        self.assertEqual(len(self.result['transactions']),4)
    def test_late_scd2(self):
        h=[r for r in self.result['customer_history'] if r['customer_id']=='C001']
        self.assertEqual([(r['segment'],r['valid_from_sequence'],r['valid_to_sequence']) for r in h], [('RETAIL',1,2),('GOLD',2,3),('PREMIUM',3,None)])
    def test_correction(self):
        self.assertEqual(next(r for r in self.result['transactions'] if r['transaction_id']=='T001')['amount'],'125.00')
    def test_quarantine(self):
        self.assertEqual(len(self.result['quarantine_customers']),1)
        self.assertEqual(len(self.result['quarantine_transactions']),1)
        self.assertFalse(valid_tx({'amount':'NaN'}))
    def test_reconciliation(self): self.assertEqual([r['status'] for r in self.result['reconciliation']],['PASS']*3)
    def test_replay(self):
        with TemporaryDirectory() as temp:
            p=Path(temp)/'data'; shutil.copytree(Path(__file__).resolve().parents[1]/'sample_data',p)
            shutil.copyfile(p/'transactions'/'batch_01.json',p/'transactions'/'replay.json')
            other=run(p); self.assertEqual(other['gold_daily_branch'],self.result['gold_daily_branch']); self.assertEqual(other['reconciliation'],self.result['reconciliation'])
    def test_control_mismatch(self):
        with TemporaryDirectory() as temp:
            p=Path(temp)/'data'; shutil.copytree(Path(__file__).resolve().parents[1]/'sample_data',p)
            f=p/'controls'/'expected.json'; rows=[json.loads(x) for x in f.read_text().splitlines()]; rows[0]['amount']='999.00'; f.write_text('\n'.join(map(json.dumps,rows)))
            self.assertIn('FAIL',[r['status'] for r in run(p)['reconciliation']])
    def test_conflicting_versions(self):
        with self.assertRaises(ValueError): latest_versions([{'id':'x','sequence':1,'v':1},{'id':'x','sequence':1,'v':2}],'id')

if __name__=='__main__': unittest.main()
