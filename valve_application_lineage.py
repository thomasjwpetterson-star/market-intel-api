"""Validate a finite classification successor without erasing its allocation history."""
import csv,io,json,hashlib
from decimal import Decimal
from pathlib import Path
from native_classification_corrections import require,canonical,validate

def same(a,b):
 return (a['key'],a.get('version',a.get('s3_version_id')),a['sha256'])==(
     b['key'],b.get('version',b.get('s3_version_id')),b['sha256'])

def peel(read_bytes,native,ledger,unique):
 """Return authenticated pre-classification endpoints; unchanged for older data.

 The current endpoints remain in use for serving and conservation. Returned
 endpoints are only for validating the unchanged original/finite repair chain.
 """
 def get(p):return json.loads(read_bytes(p))
 p=native.get('reviewed_valve_scope_application')if native else ledger.get('reviewed_valve_scope_application')
 if p is None:return native,ledger,unique,None
 proof=get(p);inputs=proof['inputs'];a=get(inputs['reviewed_classification_authority'])
 old_native=get(inputs['prior_native']);old_ledger=get(inputs['prior_financial']);old_unique=get(inputs['prior_unique_assignment'])
 parent=get(inputs['parent_head'])
 require(proof['status']=='VERIFIED_PRIVATE_FINITE_VALVE_CLASSIFICATION_APPLICATION_V1'
     and proof['candidate_only']is True and proof['production_changed']is False
     and proof['source_financial_measures_unchanged']is True
     and same(ledger['reviewed_valve_scope_application'],p)
     and same(unique['reviewed_valve_scope_application'],p)
     and proof['new_financial_inventory']==ledger['inventory']
     and proof['new_unique_inventory']==unique['inventory']
     and same(ledger['previous_verified_ledger'],inputs['prior_financial'])
     and same(unique['previous_verified_ledger'],inputs['prior_unique_assignment'])
     and same(old_native['reviewed_carry'],inputs['prior_financial'])
     and same(old_native['native_assignment_ledger'],inputs['prior_unique_assignment'])
     and same(parent['native_pipeline'],inputs['prior_native'])
     and same(a['expected_parent_head'],inputs['parent_head'])
     and a['financial_source_sha256']==inputs['prior_financial']['sha256']
     and a['main_sha256']==proof['main']['sha256']==ledger['main']['sha256']==old_ledger['main']['sha256'],
     'Finite valve proof changed its authority, accepted parent or financial/native endpoints')
 for field in ('approved_release_repairs','reviewed_allocated_carry_application','approved_funding_allocation'):
  if old_native.get(field):
   require(same(ledger[field],old_ledger[field])if field in old_ledger else True,
       'Classification changed a prior financial authority: '+field)
   if native:require(same(native[field],old_native[field]),'Classification removed prior authority: '+field)
 for name,expected in inputs['classification_projection_sources'].items():
  require(name in ('native_classification_corrections.py','reviewed_native_classification_projection.py',
      'valve_scope_policy.py','valve_review_evidence.py','valve_decision_relation.py')
      and hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()==expected,
      'Finite classification source module changed: '+name)
 rows=proof['controls_rows'];old={(r['source_kind'],str(r['fiscal_year'])):r for r in old_ledger['controls_rows']}
 require(len(rows)==len(old)==25 and rows==ledger['controls_rows']
     and list(csv.DictReader(io.StringIO(read_bytes(proof['controls_pin']).decode('utf-8-sig'))))==rows,
     'Finite classification control bytes differ')
 for r in rows:
  b=old[r['source_kind'],str(r['fiscal_year'])]
  require(r['issues']==r['source_issues']==r['financial_issues']=='0'
      and r['native_records']==r['unique_ids']==b['native_records']and r['allocation_rows']==b['allocation_rows']
      and all(Decimal(r[k])==Decimal(b[k])for k in ('signed_usd','absolute_usd','market_usd','platform_usd')),
      'Finite classification lost money, native keys, splits or unrelated mappings')
 expected_ids={d['decision_id']for d in a['corrections']}
 checked_unique=None
 for role in ('unique','financial'):
  checked=list(csv.DictReader(io.StringIO(read_bytes(proof['preflight_'+role]).decode('utf-8-sig'))))
  require(len(checked)==len(expected_ids)and {r['decision_id']for r in checked}==expected_ids
      and all(r['matches']=='1'for r in checked),'Finite correction lost an exact source preimage')
  if role=='unique':checked_unique=checked
 validate(a,list(a['corrections'][0]['before']))
 from replay_canonical_mapping_tags import pinned_relation
 from replay_thursday_first_tier_lenses import LEDGER_FIELDS
 from reviewed_native_classification_projection import projection_preflight_sql,verify_projection_record
 original=pinned_relation(old_unique['table'],old_unique['inventory']['objects'])
 sql=projection_preflight_sql(original,LEDGER_FIELDS,a)
 verify_projection_record(proof['approved_prior_classification_projection'],
     inputs['reviewed_classification_authority'],inputs['prior_native'],inputs['prior_unique_assignment'],
     sql,checked_unique,a)
 return old_native,old_ledger,old_unique,proof

def original_repair_endpoints(read_bytes,native,ledger,unique):
 """Check original repair → allocated carry → optional valve correction chain."""
 get=lambda p:json.loads(read_bytes(p))
 native,ledger,unique,valve=peel(read_bytes,native,ledger,unique)
 p=native.get('reviewed_allocated_carry_application')if native else ledger.get('reviewed_allocated_carry_application')
 if p is None:return native,ledger,unique,valve,None
 proof=get(p);old_ledger=get(proof['inputs']['financial']);old_unique=get(proof['inputs']['unique'])
 require(proof['status']=='VERIFIED_PRIVATE_FINITE_ALLOCATED_CARRY_APPLICATION'
     and proof['candidate_only']is True and proof['production_changed']is False
     and proof['new_financial_inventory']==ledger['inventory']
     and proof['new_unique_inventory']==unique['inventory']
     and same(proof['original_release_repair'],ledger['approved_release_repairs'])
     and len(proof['controls_rows'])==25
     and all(r['issues']==r['source_issues']==r['financial_issues']=='0'for r in proof['controls_rows']),
     'Prior finite allocation application no longer binds both current endpoints')
 return native,old_ledger,old_unique,valve,proof
