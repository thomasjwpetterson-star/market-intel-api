"""Private, exact-Main product rule for genuinely new native prime actions.

The rule changes only product_technology and its review provenance. Market,
platform, financial allocation, source identity and amounts stay untouched.
"""

from hashlib import sha256
from pathlib import Path

from publisher_po_heading_sql import decisions_sql as reviewed_decisions_sql
from same_main_market_lineage import S3_BUCKET, require
from same_main_market_serving_queries import table
from replay_thursday_first_tier_lenses import LEDGER_FIELDS
from same_main_native_market_facts import join


HERE = Path(__file__).resolve().parent
RULE_FILES = ('publisher_po_heading_sql.py', 'publisher_po_heading_rule.py',
              'publisher-po-heading-product-rules.json')


def verify_authority(authority):
    require(authority['status']=='TESTED_PRIVATE_NEW_RECORD_PO_PSC_TECHNOLOGY_EVALUATOR_CANDIDATE_V2'
            and authority['candidate_only'] is True and authority['production_changed'] is False
            and authority['archive']['sha256']=='66036d7c6b0c9d8c87a5999fbab1db2eccf215813b4cc2c5c0612b600537a534',
            'Unexpected new-record technology authority')
    expected={f['path']:f['sha256'] for f in authority['files']}
    for name in RULE_FILES:
        require(sha256((HERE/name).read_bytes()).hexdigest()==expected[name],
                'New-record technology rule bytes differ from reviewed packet: '+name)



def decisions_sql(native,current_main_source):
    """Render the exact reviewed predicate with the required Athena token boundary.

    The original rule files remain hash-verified by verify_authority. This
    closed technical normalization changes no pair, predicate or row scope.
    """
    sql=reviewed_decisions_sql(native,current_main_source)
    needle="c.context_rows=1AND c.agency="
    require(sql.count(needle)==1,"Reviewed SQL renderer boundary changed; qualify a new renderer")
    return sql.replace(needle,"c.context_rows=1 AND c.agency=",1)


def context_sql(binding):
    """Read the verified current Main transaction objects, including agency."""
    fields=('source_system','award_key','transaction_key','year','sub_agency',
            'psc','action_description','spend_amount')
    parts=[]
    for item in binding['bindings']:
        paths=[]
        for pin in item['pins']:
            key=pin.get('s3_key') or pin['key']
            require(pin['s3_version_id']!='null' and key.startswith(item['location'].removeprefix(f's3://{S3_BUCKET}/').rstrip('/')+'/')
                    and not any(ch in key for ch in "'\r\n"),
                    'Unpinned or foreign current Main transaction object')
            paths.append("'s3://"+S3_BUCKET+"/"+key+"'")
        require(paths,'Empty current Main transaction binding')
        parts.append(f'SELECT {",".join(fields)} FROM {table(item["table"])} WHERE "$path" IN ({",".join(paths)})')
    require(parts,'Missing current Main transaction binding')
    return ' UNION ALL '.join(parts)


def base_carry_sql(current,prior):
    from scheduled_market_reviewed_carry import SOURCE_FIELDS
    from valve_scope_policy import incoming_project_sql
    annual=("n.origin_grain='AWARD_YEAR' AND (n.product_technology='flow.valves' "
            "OR starts_with(n.product_technology,'flow.valves.'))")
    # An annual amount is never action-level product authority. Exact scoped
    # prior decisions still win; new own-object decisions use their separately
    # reviewed source-heading rule after this conservative base projection.
    unsafe='p.native_record_id IS NULL AND ('+incoming_project_sql('n')+' OR ('+annual+'))'
    source_sha=sha256(HERE.joinpath('valve_scope_policy.py').read_bytes()).hexdigest()
    fields=[]
    for f in LEDGER_FIELDS:
        if f in SOURCE_FIELDS:value='n.'+f
        else:
            new=('CAST(NULL AS varchar)'if f in ('product_technology','work_type')else
                 "'HOLD_UNREVIEWED_NATIVE_SCOPE'"if f=='review_basis'else
                 "'"+source_sha+"'"if f=='evidence_sha256'else'n.'+f)
            fallback=(f'CASE WHEN {unsafe} THEN {new} ELSE n.{f} END'
                      if f in ('product_technology','work_type','review_basis','evidence_sha256')else'n.'+f)
            value=f'CASE WHEN p.native_record_id IS NOT NULL THEN p.{f} ELSE {fallback} END'
        fields.append(value+' AS '+f)
    fields=','.join(fields)
    scope='n.scope_sha256=p.scope_sha256 AND n.parent_award_key IS NOT DISTINCT FROM p.parent_award_key'
    # A source correction can move a native action to another award key or FY.
    # Its literal native ID then remains under review, even if the full current
    # key does not match the prior ledger. DISTINCT prevents a historical ID
    # appearing in multiple prior years from multiplying current money rows.
    prior_ids=f'SELECT DISTINCT source_kind,native_record_id FROM ({prior})'
    return (f'SELECT {fields},prior_any.native_record_id IS NULL AS is_new_native '
            f'FROM ({current}) n LEFT JOIN ({prior}) p ON {join("n","p")} AND {scope} '
            f'LEFT JOIN ({prior_ids}) prior_any ON n.source_kind=prior_any.source_kind '
            'AND n.native_record_id=prior_any.native_record_id')


def decision_input_sql(base,action_exceptions=None):
    """Expose independent product eligibility without erasing buyer authority."""
    fields=[]
    for field in LEDGER_FIELDS:
        value=("CASE WHEN b.review_basis='INHERITED_REVIEWED_WHOLE_AWARD_MARKET' "
               "THEN 'HOLD_UNREVIEWED_NATIVE_SCOPE' ELSE b.review_basis END"
               if field=='review_basis' else 'b.'+field)
        fields.append(value+' AS '+field)
    blocked=(f' AND NOT EXISTS (SELECT 1 FROM ({action_exceptions}) x WHERE {join("b","x")})'
             if action_exceptions else '')
    return (f'SELECT {",".join(fields)} FROM ({base}) b WHERE b.is_new_native'
            +blocked)


def decision_sql(current,prior,raw_context,action_exceptions=None):
    decisions=decisions_sql(decision_input_sql(base_carry_sql(current,prior),action_exceptions),
                            raw_context)
    # Athena can publish a zero-decision run without an empty CTAS manifest.
    # This typed sentinel is excluded from every reader and control query.
    sentinel=("SELECT CAST(NULL AS varchar) source_kind,CAST(NULL AS varchar) source_record_id,"
              "CAST(NULL AS integer) fiscal_year,CAST(NULL AS varchar) native_record_id,"
              "CAST(NULL AS varchar) scope_sha256,CAST(NULL AS varchar) parent_award_key,"
              "CAST(0 AS decimal(38,2)) net_usd,CAST(NULL AS varchar) target_product,"
              "CAST(NULL AS varchar) own_heading,'NO_DECISION_SENTINEL' decision_rule")
    return decisions+' UNION ALL '+sentinel


def evaluated_sql(current,prior,raw_context,rule_sha,action_exceptions=None,decision_relation=None):
    """Keep exactly one base row; a rule is an optional product overlay."""
    require(len(rule_sha)==64 and all(c in '0123456789abcdef' for c in rule_sha),
            'Missing immutable rule checksum')
    base=base_carry_sql(current,prior)
    decisions=(decision_relation if decision_relation is not None else
               decisions_sql(decision_input_sql('SELECT * FROM base',action_exceptions),
                             'SELECT * FROM raw_context'))
    fields=[]
    for field in LEDGER_FIELDS:
        if field=='product_technology':
            value='coalesce(d.target_product,b.product_technology)'
        elif field=='review_basis':
            value=("CASE WHEN d.native_record_id IS NOT NULL AND "
                   "b.review_basis IS DISTINCT FROM 'INHERITED_REVIEWED_WHOLE_AWARD_MARKET' "
                   "THEN d.decision_rule ELSE b.review_basis END")
        elif field=='evidence_sha256':
            value=(f"CASE WHEN d.native_record_id IS NOT NULL AND "
                   "b.review_basis IS DISTINCT FROM 'INHERITED_REVIEWED_WHOLE_AWARD_MARKET' "
                   f"THEN '{rule_sha}' ELSE b.evidence_sha256 END")
        else:
            value='b.'+field
        fields.append(value+' AS '+field)
    raw_cte=f',raw_context AS ({raw_context})' if decision_relation is None else ''
    return (f'WITH base AS ({base}){raw_cte},decisions AS ({decisions}) '
            f'SELECT {",".join(fields)} FROM base b LEFT JOIN decisions d ON {join("b","d")} '
            'AND b.scope_sha256=d.scope_sha256 '
            'AND b.parent_award_key IS NOT DISTINCT FROM d.parent_award_key '
            'AND b.net_usd=d.net_usd')
