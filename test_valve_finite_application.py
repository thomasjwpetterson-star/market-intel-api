"""Real captured population plus application/provenance mutation negatives."""
import unittest,json,hashlib,csv,io,sys
from pathlib import Path
from copy import deepcopy
from decimal import Decimal
import duckdb,pyarrow.parquet as pq
from native_classification_corrections import canonical,validate,controlled_apply,correction_sql,preflight_sql,final_application_sql
from valve_review_evidence import verify,decode_csv
from valve_decision_relation import parquet_bytes

P=Path('/private/tmp/mimir-valve-classification-repair-20261207')
class FiniteApplication(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.a=json.loads((P/'FINITE_AUTHORITY_LOCAL.json').read_bytes())
  names=['selected-head.json','prior-native.json','prior-engine-authority.json',
      'prior-current-hold-certificate.json','PROTECTED_TYPED_ORIGINS.json',
      'CURRENT_VALVE_PREIMAGES.csv','CURRENT_REVIEW_AWARD_HISTORIES.csv','OFFICIAL_PROJECT_REVIEW_INPUT.json']
  cls.bodies={hashlib.sha256((P/n).read_bytes()).hexdigest():(P/n).read_bytes()for n in names}
  cls.current=decode_csv((P/'CURRENT_VALVE_PREIMAGES.csv').read_bytes());cls.columns=list(cls.current[0])
 def read(self,pin):
  raw=self.bodies[pin['sha256']];self.assertEqual(hashlib.sha256(raw).hexdigest(),pin['sha256']);return raw
 def test_complete_pinned_review_reconstructs(self):
  self.assertEqual(verify(self.a,self.read)['decisions'],2218)
 def test_money_identity_and_all_unselected_fields_conserved(self):
  out=controlled_apply(self.current,self.a,self.columns)
  ds={d['before']['native_record_id']:d for d in self.a['corrections']}
  self.assertEqual(len(out),len(self.current))
  for b,n in zip(self.current,out):
   d=ds.get(b['native_record_id'])
   for k in b:
    if k not in ('product_technology','work_type','review_basis','evidence_sha256')or not d:self.assertEqual(b[k],n[k],k)
  self.assertEqual(sum(Decimal(r['net_usd'])for r in out),sum(Decimal(r['net_usd'])for r in self.current))
  self.assertTrue(any(Decimal(d['before']['net_usd'])<0 for d in self.a['corrections']))
 def test_wrong_parent_finance_source_and_origin_reject(self):
  for field in ('expected_parent_head','official_project_histories_pin'):
   a=deepcopy(self.a);a[field]['sha256']='0'*64
   with self.assertRaises((ValueError,KeyError)):verify(a,self.read)
  a=deepcopy(self.a);a['financial_source_sha256']='0'*64
  with self.assertRaises(ValueError):verify(a,self.read)
  a=deepcopy(self.a);a['source_review_hold_resolution']['protected_native_ids']=[]
  with self.assertRaises(ValueError):verify(a,self.read)
 def test_unknown_hold_amount_scope_target_and_operation_reject(self):
  held=next(i for i,d in enumerate(self.a['corrections'])if d['operation']=='RESOLVE_REVIEWED_SOURCE_HOLD_TO_OWN_PRODUCT')
  for field,value in [('review_basis','HOLD_USER_REVIEW'),('net_usd','999999'),('scope_sha256','other')]:
   a=deepcopy(self.a);a['corrections'][held]['before'][field]=value
   with self.assertRaises(ValueError):verify(a,self.read)
  for field,value in [('operation','UNREVIEWED'),('target',{'product_technology':'flow.valves_UNREVIEWED','work_type':None})]:
   a=deepcopy(self.a);a['corrections'][held][field]=value
   with self.assertRaises(ValueError):validate(a,self.columns)
 def test_missing_negative_counterpart_rejects(self):
  a=deepcopy(self.a)
  negative=next(d for d in a['corrections']if d['target']['product_technology']and Decimal(d['before']['net_usd'])<0
      and any(x['before']['source_record_id']==d['before']['source_record_id']
          and x['target']['product_technology']and Decimal(x['before']['net_usd'])>0 for x in a['corrections']))
  a['corrections'].remove(negative)
  a['source_review_hold_resolution']['reviewed_keys']=[r for r in a['source_review_hold_resolution']['reviewed_keys']if r['native_record_id']!=negative['before']['native_record_id']]
  with self.assertRaises(ValueError):verify(a,self.read)
 def test_actual_sql_projects_exact_rows_once_and_mutation_gate_detects(self):
  a=deepcopy(self.a);raw,digest,fields=parquet_bytes(a,self.columns)
  table='market_valve_scope_decisions_'+digest[:20]
  pin={'key':'governance/market_intelligence/candidates/valve-scope-repair-20261207/decisions/part.parquet','version':'v1','sha256':hashlib.sha256(raw).hexdigest()}
  a['decision_relation']={'table':table,'payload_sha256':digest,'records':2218,'objects':[pin]}
  con=duckdb.connect();con.execute('CREATE SCHEMA market_intel_platform_candidate')
  import pyarrow as pa
  # Source types are derived from the exact same declared Parquet schema.
  records=[]
  from datetime import date
  for r in self.current:
   x=dict(r)
   for k in ('net_usd','original_projected_usd','exact_source_extension_usd'):x[k]=Decimal(x[k])
   if x['action_date']:x['action_date']=date.fromisoformat(x['action_date'])
   records.append(x)
  schema=pa.schema([pa.field(f.name.removeprefix('prior_'),f.type)for f in fields[:30]])
  con.register('source_arrow',pa.Table.from_pylist(records,schema=schema));con.execute('CREATE TABLE source AS SELECT * FROM source_arrow')
  decision=pq.read_table(io.BytesIO(raw));con.register('decision_arrow',decision)
  path='s3://a-and-d-intel-lake-newaccount/'+pin['key']
  con.execute('CREATE TABLE market_intel_platform_candidate.'+table+' AS SELECT *,? AS "$path" FROM decision_arrow',[path])
  checks=con.execute(preflight_sql('SELECT * FROM source',self.columns,a)).fetchall()
  self.assertEqual(len(checks),2218);self.assertTrue(all(n==1 for _,n in checks))
  con.execute('CREATE TABLE output AS '+correction_sql('SELECT * FROM source',self.columns,a))
  checks=con.execute(final_application_sql('SELECT * FROM output',self.columns,a)).fetchall()
  self.assertTrue(all(n==1 for _,n in checks));self.assertEqual(con.execute('SELECT count(*) FROM output').fetchone()[0],26368)
  self.assertEqual(con.execute('SELECT sum(net_usd),sum(abs(net_usd)) FROM output').fetchone(),con.execute('SELECT sum(net_usd),sum(abs(net_usd)) FROM source').fetchone())
  unchanged=','.join(k for k in self.columns if k not in ('product_technology','work_type','review_basis','evidence_sha256'))
  self.assertEqual(con.execute('SELECT '+unchanged+' FROM source EXCEPT ALL SELECT '+unchanged+' FROM output').fetchall(),[])
  con.execute('UPDATE output SET net_usd=net_usd+1 WHERE native_record_id=?',[a['corrections'][0]['before']['native_record_id']])
  self.assertTrue(any(n!=1 for _,n in con.execute(final_application_sql('SELECT * FROM output',self.columns,a)).fetchall()))
if __name__=='__main__':unittest.main()
