"""Candidate-only exact native classification replacement; no financial writes."""
from copy import deepcopy
from decimal import Decimal
import hashlib,json,re
from pathlib import Path
KEY=('source_kind','source_record_id','fiscal_year','native_record_id','allocation_id')
MUTABLE=('product_technology','work_type','review_basis','evidence_sha256')
def canonical(v):return json.dumps(v,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
def require(ok,msg):
 if not ok:raise ValueError(msg)
def normalized_row(row):
 r=deepcopy(row);r.pop('inspected_object_path',None);r['fiscal_year']=int(r['fiscal_year'])
 if isinstance(r.get('platform_ids'),str):
  try:r['platform_ids']=json.loads(r['platform_ids'])
  except json.JSONDecodeError:
   raw=r['platform_ids'];require(re.fullmatch(r'\[[A-Za-z0-9_, ]*\]',raw) is not None,'Malformed platform array')
   r['platform_ids']=[x.strip() for x in raw[1:-1].split(',') if x.strip()]
 return r
def literal(v):
 if v is None:return 'CAST(NULL AS varchar)'
 if isinstance(v,list):return 'CAST(ARRAY['+','.join(literal(x) for x in v)+'] AS ARRAY(varchar))'
 if isinstance(v,int):return str(v)
 return "'"+str(v).replace("'","''")+"'"
def validate(a,columns):
 require(a.get('status')=='APPROVED_EXACT_NATIVE_CLASSIFICATION_CORRECTIONS_V1' and a.get('candidate_only') is True and a.get('production_changed') is False,'Unapproved candidate authority')
 require(a.get('allowed_fields')==list(MUTABLE),'Classification-only fields required')
 ds=a.get('corrections');require(isinstance(ds,list) and ds,'Missing corrections');seen=set()
 approval=a.get('source_review_hold_resolution',{})
 reviewed_keys={tuple(str(x[k])for k in KEY)for x in approval.get('reviewed_keys',[])}
 protected=set(approval.get('protected_native_ids',[]))
 policy_sha=(hashlib.sha256(Path(__file__).with_name('valve_scope_policy.py').read_bytes()).hexdigest()
     if a.get('valve_scope_policy_sha256')or approval else None)
 for d in ds:
  b=d['before'];t=d['target'];key=tuple(str(b[k]) for k in KEY)
  require(key not in seen,'Duplicate decision key');seen.add(key)
  require(set(b)==set(columns),'Incomplete full source preimage')
  require(set(t)=={'product_technology','work_type'},'Unexpected financial or identity target')
  if a.get('valve_scope_policy_sha256'):
   require(d.get('operation')in ('ASSIGN_OWN_PRODUCT','RESOLVE_REVIEWED_SOURCE_HOLD_TO_OWN_PRODUCT',
       'CORRECT_PRODUCT_TO_OWN_WORK'),'Unknown correction operation')
  held=(b.get('review_basis') or '').startswith('HOLD_')
  require(b.get('scope_sha256') and (not held or d.get('operation')=='RESOLVE_REVIEWED_SOURCE_HOLD_TO_OWN_PRODUCT'),
          'Held scope requires separate authority')
  if held:
   from valve_scope_policy import propose
   require(approval.get('status')=='APPROVED_EXACT_CURRENT_SOURCE_REVIEW_HOLD_RESOLUTIONS'
       and approval.get('current_financial_sha256')==a['financial_source_sha256']
       and approval.get('policy_source_sha256')==policy_sha
       and key in reviewed_keys
       and b['native_record_id']not in protected
       and approval.get('current_preimages_pin')and approval.get('signed_histories_pin')
       and approval.get('protected_origin_pin')and approval.get('hold_certificate_pin')
       and b['source_kind']=='PRIME_AWARD' and b['review_basis']=='HOLD_UNREVIEWED_NATIVE_SCOPE'
       and b['product_technology']is None and b['work_type']is None,
       'Source review hold resolution lacks its exact independent approval')
   own=propose(b['description'],b['psc'])
   evidence=d.get('own_scope_evidence',{})
   require(evidence.get('before_sha256')==hashlib.sha256(canonical(b)).hexdigest()
       and evidence.get('native_record_id')==b['native_record_id']
       and evidence.get('scope_sha256')==b['scope_sha256'],
       'Own-scope review does not bind the complete current preimage')
   require(own.disposition in ('OWN_VALVE_PRODUCT','OWN_VALVE_PARTS') and own.product==t['product_technology'],
       'Held source lacks an independently reviewed own valve object')
  if d.get('operation')in ('ASSIGN_OWN_PRODUCT','RESOLVE_REVIEWED_SOURCE_HOLD_TO_OWN_PRODUCT'):
   require(b['product_technology'] is None and b['work_type'] is None and t['product_technology'] and t['work_type'] is None,'Addition needs an unassigned own-product preimage')
  else:
   require(b['product_technology'] or b['work_type'],'No existing classification')
  if a.get('valve_scope_policy_sha256'):
   from valve_scope_policy import propose,is_valve
   require(a['valve_scope_policy_sha256']==policy_sha,
       'Valve policy source drift')
   own=propose(b['description'],b['psc'])
   if d['operation']=='CORRECT_PRODUCT_TO_OWN_WORK':
    require(is_valve(b['product_technology'])and own.disposition in ('MIXED_OR_OTHER_PROJECT','VALVE_RELATED_WORK')
        and t['product_technology']is None and own.work==t['work_type'],'Work correction exceeds its own source object')
   else:
    require(own.disposition in ('OWN_VALVE_PRODUCT','OWN_VALVE_PARTS')and own.product==t['product_technology'],
        'Own product addition lacks its direct source noun')
  require(bool(t['product_technology']) != bool(t['work_type']),'Select one own product or work')
  require(Decimal(b['net_usd'])==Decimal(b['original_projected_usd'])==Decimal(b['exact_source_extension_usd']),'Unexpected funded extent')
  require(any(b[k]!=t[k] for k in t),'No-op decision')
 return ds
def match_sql(alias,b):
 checks=[]
 for col,v in b.items():
  expr=literal(v)
  if col in ('net_usd','original_projected_usd','exact_source_extension_usd'):expr='CAST('+literal(v)+' AS DECIMAL(38,14))'
  elif col=='action_date' and v is not None:expr='DATE '+literal(v)
  elif col=='rounding_adjustment_cents' and v is not None:expr=str(int(v))
  checks.append(f'{alias}.{col} IS NOT DISTINCT FROM {expr}')
 return '('+' AND '.join(checks)+')'
def field_literal(col,v):
 if col in ('net_usd','original_projected_usd','exact_source_extension_usd'):return 'CAST('+literal(v)+' AS DECIMAL(38,14))'
 if col=='action_date' and v is not None:return 'DATE '+literal(v)
 if col=='rounding_adjustment_cents' and v is not None:return str(int(v))
 return literal(v)
def decisions_sql(columns,a):
 ds=validate(a,columns);values=[]
 if a.get('decision_relation'):
  relation=a['decision_relation'];payload=[{'before':d['before'],'target':d['target'],'decision_id':d['decision_id']}for d in ds]
  sha=hashlib.sha256(canonical(payload)).hexdigest()
  require(relation.get('payload_sha256')==sha and relation.get('table')=='market_valve_scope_decisions_'+sha[:20]
      and relation.get('records')==len(ds)and relation.get('objects'),
      'Bound decision relation differs from the approved full rows')
  paths=[]
  for item in relation['objects']:
   require(item['key'].startswith('governance/market_intelligence/candidates/valve-scope-repair-20261207/')
      and re.fullmatch('[a-f0-9]{64}',item['sha256']) and item.get('version')not in (None,'null')
      and not any(x in item['key']for x in ("'",'\n','\r')),'Invalid exact decision object pin')
   paths.append("'s3://a-and-d-intel-lake-newaccount/"+item['key']+"'")
  names=['prior_'+col for col in columns]+['target_product','target_work','decision_id']
  return 'SELECT '+','.join(names)+' FROM market_intel_platform_candidate.'+relation['table']+' WHERE "$path" IN ('+','.join(paths)+')'
 for d in ds:
  vals=[field_literal(col,d['before'][col]) for col in columns]
  vals += [literal(d['target']['product_technology']),literal(d['target']['work_type']),literal(d['decision_id'])]
  values.append('('+','.join(vals)+')')
 names=['prior_'+col for col in columns]+['target_product','target_work','decision_id']
 return 'SELECT * FROM (VALUES '+','.join(values)+') AS decisions('+','.join(names)+')'

def verify_decision_relation(s3,glue,a):
 """Verify small Parquet relation bytes and every decoded source/target value."""
 if not a.get('decision_relation'):return True
 import io,datetime
 import pyarrow.parquet as pq
 relation=a['decision_relation'];records=[]
 for pin in relation['objects']:
  r=s3.get_object(Bucket='a-and-d-intel-lake-newaccount',Key=pin['key'],VersionId=pin['version'],ExpectedBucketOwner='868631722720')
  raw=r['Body'].read(2000001)
  require(len(raw)<=2000000 and r['VersionId']==pin['version']and hashlib.sha256(raw).hexdigest()==pin['sha256'],
      'Decision relation object content changed')
  current=s3.head_object(Bucket='a-and-d-intel-lake-newaccount',Key=pin['key'],ExpectedBucketOwner='868631722720')
  require(current['VersionId']==pin['version'],'Athena would read a replacement decision object')
  records.extend(pq.read_table(io.BytesIO(raw)).to_pylist())
 expected={d['decision_id']:d for d in a['corrections']}
 require(len(records)==len(expected)and len({r['decision_id']for r in records})==len(expected),'Decision relation lost or duplicated a row')
 for record in records:
  require(record['decision_id']in expected,'Unknown decision row')
  d=expected[record['decision_id']]
  for col,value in d['before'].items():
   actual=record['prior_'+col]
   if col in ('net_usd','original_projected_usd','exact_source_extension_usd'):
    require(actual is not None and Decimal(actual)==Decimal(value),'Decision source cents changed')
   elif col=='action_date'and value is not None:require(str(actual)==value,'Decision action date changed')
   else:require(actual==value,'Decision preimage changed: '+col)
  require(record['target_product']==d['target']['product_technology']and record['target_work']==d['target']['work_type'],
      'Decision target changed')
 table=glue.get_table(DatabaseName='market_intel_platform_candidate',Name=relation['table'])['Table']
 fields={k:table[k]for k in ('Name','TableType','Parameters','StorageDescriptor')};fields['PartitionKeys']=table.get('PartitionKeys',[])
 require(not fields['PartitionKeys']and table.get('VersionId')==relation['catalogue_version_id']
     and hashlib.sha256(canonical(fields)).hexdigest()==relation['catalogue_sha256'],
      'Decision relation catalogue definition changed')
 return True
def decision_join(columns):return ' AND '.join('n.'+col+' IS NOT DISTINCT FROM d.prior_'+col for col in columns)
def correction_sql(source,columns,a):
 sha=hashlib.sha256(canonical(a)).hexdigest();fields=[]
 for col in columns:
  if col not in MUTABLE:fields.append('n.'+col);continue
  v='d.target_product' if col=='product_technology' else 'd.target_work' if col=='work_type' else literal('VERIFIED_EXACT_NATIVE_CLASSIFICATION_CORRECTION') if col=='review_basis' else literal(sha)
  fields.append('CASE WHEN d.decision_id IS NOT NULL AND ('+decision_join(columns)+') THEN '+v+' ELSE n.'+col+' END AS '+col)
 return 'SELECT '+','.join(fields)+' FROM ('+source+') n LEFT JOIN ('+decisions_sql(columns,a)+') d ON '+' AND '.join('n.'+k+'=d.prior_'+k for k in KEY)
def preflight_sql(source,columns,a):
 return 'SELECT d.decision_id,count_if(n.native_record_id IS NOT NULL AND ('+decision_join(columns)+')) matches FROM ('+decisions_sql(columns,a)+') d LEFT JOIN ('+source+') n ON '+' AND '.join('n.'+k+'=d.prior_'+k for k in KEY)+' GROUP BY 1 ORDER BY 1'
def controlled_apply(rows,a,columns):
 ds=validate(a,columns);sha=hashlib.sha256(canonical(a)).hexdigest();out=deepcopy(rows);seen=set()
 for r in out:
  k=tuple(str(r[x]) for x in KEY);require(k not in seen,'Duplicate source key');seen.add(k)
 for d in ds:
  selected=[r for r in out if r==d['before']];require(len(selected)==1,'Exact source preimage missing or repeated')
  selected[0].update(d['target'],review_basis='VERIFIED_EXACT_NATIVE_CLASSIFICATION_CORRECTION',evidence_sha256=sha)
 return out
def control_sql(before,after,columns,a):
 expected=correction_sql(before,columns,a);same=' AND '.join('e.'+f+' IS NOT DISTINCT FROM a.'+f for f in columns);join=' AND '.join('e.'+f+'=a.'+f for f in KEY)
 return f'''WITH expected AS ({expected}),actual AS ({after})
 SELECT coalesce(e.source_kind,a.source_kind) source_kind,coalesce(e.fiscal_year,a.fiscal_year) fiscal_year,
 count(*) full_join_rows,count(DISTINCT ROW(a.source_record_id,a.native_record_id)) native_records,count(DISTINCT ROW(a.source_record_id,a.native_record_id)) unique_ids,count(DISTINCT ROW(a.source_record_id,a.native_record_id,a.allocation_id)) allocation_rows,
 sum(e.net_usd) before_signed_usd,sum(a.net_usd) signed_usd,sum(abs(e.net_usd)) before_absolute_usd,sum(abs(a.net_usd)) absolute_usd,
 count_if(e.native_record_id IS NULL OR a.native_record_id IS NULL OR NOT ({same})) issues,
 count_if(starts_with(a.review_basis,'HOLD_')) all_active_hold_records
 FROM expected e FULL JOIN actual a ON {join} GROUP BY 1,2 ORDER BY 1,2'''

def final_application_sql(source,columns,a):
 """Check final unique and allocated facts after every other repair stage."""
 ds=decisions_sql(columns,a);evidence=hashlib.sha256(canonical(a)).hexdigest();checks=[]
 for col in columns:
  value='d.target_product'if col=='product_technology'else'd.target_work'if col=='work_type'else literal('VERIFIED_EXACT_NATIVE_CLASSIFICATION_CORRECTION')if col=='review_basis'else literal(evidence)if col=='evidence_sha256'else'd.prior_'+col
  checks.append('n.'+col+' IS NOT DISTINCT FROM '+value)
 return 'SELECT d.decision_id,count_if(n.native_record_id IS NOT NULL AND ('+' AND '.join(checks)+')) matches FROM ('+ds+') d LEFT JOIN ('+source+') n ON '+' AND '.join('n.'+k+'=d.prior_'+k for k in KEY)+' GROUP BY 1 ORDER BY 1'
