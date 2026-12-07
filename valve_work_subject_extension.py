"""Exact reviewed valve-work subjects; preserve prior subject authority in full."""
import hashlib,json
from pathlib import Path
from decimal import Decimal
from same_main_market_lineage import require,read_pinned
FIELDS=('source_kind','source_record_id','fiscal_year','native_record_id','scope_sha256','parent_award_key','work_type','net_usd','technology_subject')
KEY=FIELDS[:4]
def canonical(value):return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
def normalized(row):
 out={k:row[k]for k in FIELDS};out['fiscal_year']=int(out['fiscal_year']);out['net_usd']=format(Decimal(str(out['net_usd'])),'.2f');return out
def reviewed_additions(review,classification):
 require(review['classification_authority']['sha256']==hashlib.sha256(canonical(classification)).hexdigest(),
  'Work review selects a different classification authority')
 require(review['status']=='REVIEWED_EXACT_DEDICATED_VALVE_WORK_ADDITIONS_NOT_YET_APPLIED'
  and review['candidate_only']is True and review['production_changed']is False and review['automatic_approval']is False,
  'Missing finite own-work review')
 byid={d['decision_id']:d for d in classification['corrections']};out=[];seen=set()
 for d in review['decisions']:
  a=byid[d['decision_id']]
  require(a['operation']=='CORRECT_PRODUCT_TO_OWN_WORK'and a['before']==d['source']and a['target']==d['after']
   and d['source_description_sha256']==hashlib.sha256(a['before']['description'].encode()).hexdigest(),
   'Work review is not the exact source-bound applied decision')
  if d['subject']is None:
   require(d['status']=='EXCLUDED_UNPRICED_MIXED_OR_OTHER_WORK','Excluded scope gained a subject');continue
  require(d['status']=='APPROVED_DEDICATED_VALVE_WORK_SUBJECT','Unapproved work subject')
  s=normalized(d['subject']);key=tuple(s[k]for k in KEY)
  require(key not in seen and all(s[k]==a['before'][k]for k in (*KEY,'scope_sha256','parent_award_key'))
   and s['net_usd']==a['before']['net_usd']and s['work_type']==a['target']['work_type']
   and a['target']['product_technology']is None and not str(a['before']['review_basis']).startswith('HOLD_')
   and s['technology_subject'].startswith('flow.valves')
   and s['technology_subject']in (a['before']['product_technology'],'flow.valves'),
   'Dedicated work scope, source cents, subtype, hold or identity changed')
  seen.add(key);out.append(s)
 require(len(out)==review['added_subject_rows']>0 and out==[normalized(s)for s in review['subjects']]
  and str(sum((Decimal(s['net_usd'])for s in out),Decimal(0)))==review['added_subject_signed_usd'],
  'Work review rows or signed total changed')
 return out

def combine(prior,additions):
 prior=[normalized(r)for r in prior];additions=[normalized(r)for r in additions]
 keys=[tuple(r[k]for k in KEY)for r in prior+additions]
 require(len(keys)==len(set(keys)),'Subject addition duplicates a prior or current native scope')
 return prior+additions

def verify(s3,parent,native):
 pin=native.get('approved_valve_work_subject_delta');require(pin is not None,'Missing additive valve-work proof')
 proof=json.loads(read_pinned(s3,pin))
 require(proof['source_dependency_sha256']=={Path(__file__).name:hashlib.sha256(Path(__file__).read_bytes()).hexdigest()},'Installed valve-work proof validator source changed')
 previous=json.loads(read_pinned(s3,proof['inputs']['previous_native']))
 old=json.loads(read_pinned(s3,proof['inputs']['previous_authority']));new=json.loads(read_pinned(s3,native['approved_work_subject_authority']))
 review=json.loads(read_pinned(s3,proof['inputs']['work_review']));classification=json.loads(read_pinned(s3,proof['inputs']['classification_authority']))
 additions=reviewed_additions(review,classification)
 bound=json.loads(read_pinned(s3,native['approved_native_work_subjects']))
 require(proof['status']=='VERIFIED_PRIVATE_FINITE_VALVE_WORK_SUBJECT_ADDITIONS_V1'
  and proof['main']==native['main']==previous['main']==new['main']
  and proof['inputs']['selected_subject_authority']==parent['approved_work_subject_authority']
  and proof['inputs']['previous_authority']==previous['approved_work_subject_authority']
  and previous['native_assignment_ledger']==native['native_assignment_ledger']
  and previous['reviewed_carry']==native['reviewed_carry']
  and new['inputs']['current_binding']==native['approved_native_work_subjects']==proof['new_binding']
  and new['inputs']['current_native_ledger']==native['native_assignment_ledger']
  and new['inputs']['previous_authority']==proof['combined_authority']
  and proof['new_authority']==native['approved_work_subject_authority']
  and bound['inputs']['authority']==proof['combined_authority']
  and bound['inputs']['opening']==native['native_assignment_ledger']
  and int(old['source_rows'])==int(proof['prior_subject_rows'])
  and len(additions)==int(proof['added_subject_rows'])
  and int(new['source_rows'])==int(bound['subject_rows'])==int(old['source_rows'])+len(additions)
  and proof['candidate_only']is True and proof['production_changed']is False,
  'Valve-work addition changed prior authority, native source or financial facts')
 combined=json.loads(read_pinned(s3,proof['combined_authority']))
 require(combined['inputs']['previous_authority']==proof['inputs']['previous_authority']
  and combined['inputs']['work_review']==proof['inputs']['work_review']
  and combined['inputs']['classification_authority']==proof['inputs']['classification_authority']
  and combined['prior_rows_sha256']==proof['prior_rows_sha256']
  and combined['additions_sha256']==hashlib.sha256(canonical(additions)).hexdigest()==proof['additions_sha256']
  and int(combined['source_rows'])==int(new['source_rows']), 'Subject union source recipe changed')
 from bind_scheduled_work_subjects import check_controls
 from replay_canonical_mapping_tags import assert_versions
 check_controls(bound['controls'],combined)
 for doc in (old,combined,bound,new):assert_versions(s3,doc['objects'])
 return proof
