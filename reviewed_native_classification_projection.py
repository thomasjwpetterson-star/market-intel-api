"""One reviewed prior-native correction before normal current-Main carry.

Source amounts still come from current Main through the existing carry_sql.
This module neither infers aliases nor selects a head or publication pointer.
"""
from hashlib import sha256
from pathlib import Path
from native_classification_corrections import validate,correction_sql,preflight_sql,canonical,require

def same_pin(a,b):
 def key(p):return (p['key'],p.get('s3_version_id',p.get('version')),p['sha256'])
 return key(a)==key(b)

def validate_source_context(authority,prior,old_unique,old_checkpoint,checkpoint,parent,columns,dictionary):
 validate(authority,columns)
 require(parent['status']=='ACCEPTED_PRIVATE_CANONICAL_ASSIGNMENT_HEAD' and same_pin(authority['expected_parent_head'],parent['pin']) and
         same_pin(parent['native_pipeline'],prior['pin']) and
         same_pin(parent['unique_native_assignment'],old_unique['pin']) and
         same_pin(prior['native_assignment_ledger'],old_unique['pin']) and
         prior['main']['sha256']==old_unique['main']['sha256']==parent['main']['sha256']==authority['main_sha256'] and
         prior['reviewed_carry']['sha256']==authority['financial_source_sha256'],
         'Correction does not start at the exact reviewed prior native/financial source')
 require(same_pin(parent['technology_checkpoint'],prior['durable_technology_checkpoint']) and
         same_pin(checkpoint['previous_verified_checkpoint'],prior['durable_technology_checkpoint']),
         'Correction checkpoint does not extend the exact selected registry')
 for field,value in old_checkpoint.items():
  if field not in ('pin','previous_verified_checkpoint','additional_decisions'):
   require(checkpoint.get(field)==value,'Correction removed or changed a prior registry field: '+field)
 old=old_checkpoint['additional_decisions'];new=checkpoint['additional_decisions']
 require(new[:len(old)]==old and len(new)==len(old)+1 and
         new[-1]['method']=='EXACT_NATIVE_CLASSIFICATION_SUPERSESSION_AND_OWN_PRODUCT_ADDITIONS_V1' and
         new[-1]['pin']['sha256']==sha256(canonical(authority)).hexdigest(),
         'The only registry addition must be the reviewed classification authority')
 nodes={n['id']:n for n in dictionary['nodes']}
 for d in authority['corrections']:
  for field,facet in [('product_technology','product_or_technology'),('work_type','service_work')]:
   value=d['target'][field]
   require(value is None or value in nodes and nodes[value]['facet']==facet,'Unknown or mistyped correction node')
 return True

def verify_preflight(rows,authority):
 expected={d['decision_id'] for d in authority['corrections']}
 require(len(rows)==len(expected) and {r['decision_id'] for r in rows}==expected and all(int(r['matches'])==1 for r in rows),
         'Every exact full preimage must occur once in the actual prior native layer')

def projection_sql(source,columns,authority):return correction_sql(source,columns,authority)
def projection_preflight_sql(source,columns,authority):return preflight_sql(source,columns,authority)

def projection_record(authority_pin,preflight_pin,prior_pin,prior_unique_pin,query_id,sql):
 return {'status':'VERIFIED_REVIEWED_PRIOR_NATIVE_CLASSIFICATION_PROJECTION',
         'authority':authority_pin,'actual_preflight':preflight_pin,
         'preflight_query_id':query_id,'preflight_sql_sha256':sha256(sql.encode()).hexdigest(),
         'prior_native':prior_pin,'prior_unique_assignment':prior_unique_pin,
         'current_Main_supplies_all_source_financial_fields':True,
         'applied_before_reviewed_source_identity_translation':True,
         'unknown_or_changed_scopes_require_review':True,
         'source_sha256':sha256(Path(__file__).read_bytes()).hexdigest(),
         'contract_sha256':sha256(Path(__file__).with_name('native_classification_corrections.py').read_bytes()).hexdigest(),
         'candidate_only':True,'production_changed':False}

def verify_projection_record(record,authority_pin,prior_pin,prior_unique_pin,sql,rows,authority):
 require(record==projection_record(authority_pin,record['actual_preflight'],prior_pin,
            prior_unique_pin,record['preflight_query_id'],sql),
         'Classification projection differs from its exact authority, source, SQL or installed code')
 require(record['actual_preflight']['key'].endswith('/'+record['preflight_query_id']+'.csv'),
         'Classification preflight result does not belong to its query')
 verify_preflight(rows,authority)
