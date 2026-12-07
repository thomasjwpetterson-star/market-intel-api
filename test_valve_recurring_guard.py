"""Execute the actual new/changed-native carry predicate, not a regex copy."""
import sys,unittest,json,csv
from pathlib import Path
from decimal import Decimal
from datetime import date
import duckdb,pyarrow as pa
sys.path.append('/private/tmp/mimir-source-repair-final-reader-20261205/installed-consumers/engine-updated')
from scheduled_new_record_technology import base_carry_sql
from valve_decision_relation import parquet_bytes
import pyarrow.parquet as pq
import io

class Guard(unittest.TestCase):
 def test_actual_carry_retains_reviewed_prior_and_hardware_but_holds_new_projects(self):
  a=json.loads(Path('/private/tmp/mimir-valve-classification-repair-20261207/FINITE_AUTHORITY_LOCAL.json').read_bytes())
  template=dict(a['corrections'][0]['before']);columns=list(template)
  cases=[('new-mixed','REPAIR PUMP AND VALVES','Z2ED',None),
   ('new-work','REMANUFACTURE OF VALVE ASSEMBLY','4810',None),
   ('install-kit','INSTALLATION OF VALVE REPAIR KIT','J999',None),
   ('new-kit','VALVE REPAIR KIT','4820','flow.valves.parts'),
   ('new-valve','VALVE,GATE','4820','flow.valves.gate'),
   ('annual-generic','EXERCISE OPTIONS 1-4','2915',None),
   ('reviewed-work','REPAIR VALVE','Z2ED','flow.valves')]
  rows=[]
  for ident,text,psc,expected in cases:
   r=dict(template,native_record_id=ident,source_record_id=ident,psc=psc,description=text,
      product_technology=expected or 'flow.valves',work_type=None,review_basis='AWARD_YEAR',
      allocation_id='A',scope_sha256='a'*64,platform_ids=['F_16'],net_usd=Decimal('-20.00'),
      original_projected_usd=Decimal('-20.00'),exact_source_extension_usd=Decimal('-20.00'))
   r['origin_grain']='AWARD_YEAR'if ident in ('annual-generic','reviewed-work')else'NATIVE_ACTION'
   r['action_date']=date.fromisoformat(r['action_date']);rows.append(r)
  fields=parquet_bytes(a,columns)[2]
  schema=pa.schema([pa.field(f.name.removeprefix('prior_'),f.type)for f in fields[:30]])
  con=duckdb.connect();con.register('all_source',pa.Table.from_pylist(rows,schema=schema))
  con.execute("CREATE TABLE prior AS SELECT * FROM all_source WHERE native_record_id='reviewed-work'")
  sql=base_carry_sql('SELECT * FROM all_source','SELECT * FROM prior')
  # Only the function name differs between DuckDB and Trino.
  result=con.execute(sql.replace('regexp_like(','regexp_matches(')).fetch_arrow_table().to_pylist()
  self.assertEqual(len(result),len(rows))
  for row,original,(_,_,_,expected)in zip(sorted(result,key=lambda r:r['native_record_id']),sorted(rows,key=lambda r:r['native_record_id']),sorted(cases)):
   self.assertEqual(row['product_technology'],expected)
   if expected is None:self.assertEqual(row['review_basis'],'HOLD_UNREVIEWED_NATIVE_SCOPE')
   for k in columns:
    if k not in ('product_technology','work_type','review_basis','evidence_sha256'):self.assertEqual(row[k],original[k],k)
if __name__=='__main__':unittest.main()
