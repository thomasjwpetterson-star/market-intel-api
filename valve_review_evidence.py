"""Reconstruct finite review from authenticated current source and signed rows."""
import csv,io,json,hashlib
from collections import defaultdict
from decimal import Decimal
from native_classification_corrections import KEY,canonical,require,normalized_row,validate
from valve_scope_policy import propose,normal,is_valve

PROTECTED_KINDS=('UNATTRIBUTED_NATIVE_PROVENANCE_REVIEW','CURRENT_REISSUE_NO_AUTOMATIC_TAG',
    'VALVE_TECHNOLOGY_NEGATIVE','SOURCE_LINE_EXCLUDED_FROM_ADDITIVE_LEDGER')
def identity(p):return p['key'],p.get('version',p.get('s3_version_id')),p['sha256']
def decode_csv(raw):
 rows=[]
 for r in csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))):
  r={k:(None if v==''else v)for k,v in r.items()}
  r=normalized_row(r);r['rounding_adjustment_cents']=int(r['rounding_adjustment_cents']);rows.append(r)
 return rows

def verify(a,read):
 """read(pin) must authenticate the exact S3 version, size and SHA."""
 approval=a['source_review_hold_resolution'];parent=json.loads(read(a['expected_parent_head']))
 native=json.loads(read(parent['native_pipeline']))
 require(parent['status']=='ACCEPTED_PRIVATE_CANONICAL_ASSIGNMENT_HEAD'
     and parent['main']['sha256']==a['main_sha256']
     and native['reviewed_carry']['sha256']==a['financial_source_sha256'],
     'Review is not rooted in the accepted current financial source')
 old_engine=json.loads(read(parent['engine_projection']['engine_authority']))
 require(identity(old_engine['hold_certificate'])==identity(approval['hold_certificate_pin']),
     'Review changed the accepted hold authority')
 cert=json.loads(read(approval['hold_certificate_pin']))
 require(cert['status']=='VERIFIED_CURRENT_ENGINE_HOLD_INVENTORY_V1'
     and cert['inputs']['financial']['sha256']==a['financial_source_sha256']
     and cert['inputs']['main']['sha256']==a['main_sha256']
     and identity(cert['typed_origin_intake']['pin'])==identity(approval['protected_origin_pin']),
     'Current holds, source and origin roots differ')
 origins=json.loads(read(approval['protected_origin_pin']));protected=set()
 for g in origins['groups']:
  if g['constraint_kind']in PROTECTED_KINDS:
   for row in g['original_rows']:
    for k in ('native_record_id','old_native_id','reviewed_old_native_id'):
     if row.get(k):protected.add(row[k])
 require(sorted(protected)==approval['protected_native_ids'],'Protected original decisions changed')
 current=decode_csv(read(approval['current_preimages_pin']))
 by_key={tuple(str(r[k])for k in KEY):r for r in current}
 require(len(by_key)==len(current),'Current source capture repeats an allocation')
 validate(a,list(current[0]))
 history=defaultdict(list)
 for r in csv.DictReader(io.StringIO(read(approval['signed_histories_pin']).decode('utf-8-sig'))):
  history[r['source_record_id']].append(r)
 official=json.loads(read(a['official_project_histories_pin']))
 expected={tuple(str(d['before'][k])for k in KEY):d for d in a['corrections']}
 held_keys={k for k,d in expected.items()if d['operation']=='RESOLVE_REVIEWED_SOURCE_HOLD_TO_OWN_PRODUCT'}
 require(held_keys=={tuple(str(r[k])for k in KEY)for r in approval['reviewed_keys']},
     'Hold review key population changed')
 for k,d in expected.items():
  b=d['before'];require(k in by_key and by_key[k]==b,'Review differs from the pinned current source row')
  require(b['native_record_id']not in protected,'A separately mandated hold cannot be resolved')
  require(d['own_scope_evidence']['before_sha256']==hashlib.sha256(canonical(b)).hexdigest(),
      'Decision preimage attestation changed')
  if d['operation']=='CORRECT_PRODUCT_TO_OWN_WORK':
   matches=[r for r in official[b['source_record_id']]['results']if r['id']=='CONT_TX_'+b['native_record_id']]
   require(len(matches)==1 and matches[0]['action_date']==b['action_date']
       and Decimal(str(matches[0]['federal_action_obligation']))==Decimal(b['net_usd'])
       and normal(matches[0]['description'])==normal(b['description']),
       'Official funded project action differs')
  else:
   require(history[b['source_record_id']],'Own product review lacks its complete signed source history')
   # Never select only a positive part of an otherwise unresolved signed scope.
   for h in history[b['source_record_id']]:
    if int(h['fiscal_year'])!=b['fiscal_year']or Decimal(h['net_usd'])>=0:continue
    if is_valve(h['product_technology']):continue
    hk=tuple(str(h[x])for x in KEY)
    require(hk in expected and expected[hk]['target']['product_technology'],
        'An unreviewed negative counterpart remains outside the addition authority')
 return {'decisions':len(expected),'resolved_source_holds':len(held_keys),
     'protected_native_ids':len(protected),'source_financial_fields_unchanged':True}
