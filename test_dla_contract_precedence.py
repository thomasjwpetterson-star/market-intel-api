"""Execute the actual Gold DLA exclusion predicate against identity negatives."""
import pathlib,re,unittest
import duckdb

class DlaContractPrecedence(unittest.TestCase):
 def test_actual_gold_predicate_and_original_modification_regression(self):
  text=pathlib.Path(__file__).with_name('athena_01_global_spend_transactions.sql').read_text()
  predicate=text.rsplit('WHERE u.contract_id = ',1)[1].split('\n    )',1)[0]
  c=duckdb.connect();c.execute('CREATE MACRO REGEXP_LIKE(s,p) AS regexp_matches(s,p)')
  c.execute('CREATE TABLE usa_dla_contracts(contract_id VARCHAR)');c.execute("INSERT INTO usa_dla_contracts VALUES ('SPE4A526F4380'),('SPE7LX26F345W')")
  candidates=['SPE4A526F4380','SPE4A526F4380P00001',' spe4a526f4380p00001 ','SPE7LX26F345WP00001','SPE4A526F4381P00001','SPE4A526F4380X00001','SPE4A526F4380P000010','SPE4A526F4380-P00001']
  c.execute('CREATE TABLE dla(contract_number VARCHAR)');c.executemany('INSERT INTO dla VALUES (?)',[(x,) for x in candidates])
  rows=dict(c.execute('SELECT h.contract_number,NOT EXISTS(SELECT 1 FROM usa_dla_contracts u WHERE u.contract_id = '+predicate+') admitted FROM dla h').fetchall())
  for x in candidates[:4]:self.assertFalse(rows[x],x)
  for x in candidates[4:]:self.assertTrue(rows[x],x)
  original=c.execute("SELECT NOT EXISTS(SELECT 1 FROM usa_dla_contracts u WHERE u.contract_id='SPE4A526F4380P00001')").fetchone()[0]
  self.assertTrue(original,'Original exact-string rule must reproduce the verified leak')

if __name__=='__main__':unittest.main()
