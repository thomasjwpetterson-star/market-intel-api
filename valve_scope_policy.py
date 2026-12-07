"""Own-object valve review policy. Proposals never alter money or approve holds.

PSC is a review signal. A history-level valve tag is not a priced valve extent.
The same policy is used by finite reviews and the recurring residual queue.
"""
from __future__ import annotations
from dataclasses import dataclass,asdict
import re

POLICY_VERSION='valve-own-funded-scope-v1'
VALVE_ROOT='flow.valves'
VALVE_CODES=frozenset(('4810','4820'))
ABBREVIATED_OBJECTS={('PARTS KIT BALL VAL','4820'):'flow.valves.parts',
                     ('PARTS KIT CHECK VAL','4820'):'flow.valves.parts'}
SUBTYPES=(('RELIEF|SAFETY','relief'),('REGULAT','regulating'),('DIRECTION|SERVO','directional'),
          ('SHUT.?OFF|ISOLATION','shutoff'),('SOLENOID','solenoid'),('BUTTERFLY','butterfly'),
          ('DIAPHRAGM','diaphragm'),('CHECK|NON.?RETURN','check'),('GATE','gate'),
          ('BALL','ball'),('GLOBE','globe'),('NEEDLE','needle'),('PLUG','plug'),('MOTOR OPERATED|MOTORIZED','motor-operated'))

@dataclass(frozen=True)
class Proposal:
    disposition:str
    product:str|None=None
    work:str|None=None
    reason:str=''
    valve_related:bool=False
    automatic_approval:bool=False

def normal(text):
    text=re.sub(r'^\s*\d+!','',text or '').upper()
    return ' '.join(re.sub(r'[^A-Z0-9/]+',' ',text).split())

def is_valve(value):return value==VALVE_ROOT or (value or '').startswith(VALVE_ROOT+'.')

def propose(description,psc=''):
    """Describe evidence treatment; the caller must bind an approved full preimage."""
    t=normal(description);code=(psc or '').strip().upper()
    if (t,code) in ABBREVIATED_OBJECTS:
        return Proposal('OWN_VALVE_PARTS',product=ABBREVIATED_OBJECTS[t,code],
            reason='EXACT_REVIEWED_PART_NOUN_ABBREVIATION',valve_related=True)
    valve=bool(re.search(r'\bVALVES?\b|\bVALV\b|\bVLV\b',t))
    # Parts are own purchased objects; repair kits are not repair services.
    parts=bool(re.search(r'\b(?:PARTS? KIT|REPAIR KIT|SERVICE KIT|BODY|BODIES|HOUSING|CAP|STEM|SLEEVE|TRIM|RETAINER|CARTRIDGE|SEAT|DISK|DISC|GUIDE RING|COVER PLATE)\b.*\b(?:VALVE|VALV|VLV)\b',t)
               or re.search(r'\bVALVE\b.*\b(?:PARTS? KIT|REPAIR KIT|SERVICE KIT|BODY|HOUSING|TRIM|SEAT)\b',t)
               or re.search(r'^\s*DIAPHRAGM\s*,\s*VALVE\b',description or '',re.I))
    direct_service=bool(re.search(r'\b(?:INSTALL|INSTALLATION|OVERHAUL|REMANUFACTURE|REFURBISHMENT)\b',t))
    if parts and not direct_service and not code.startswith(('Y','Z')):
        return Proposal('OWN_VALVE_PARTS',product=VALVE_ROOT+'.parts',reason='EXPLICIT_VALVE_PART_OBJECT',valve_related=True)
    object_noun=re.sub(r'^NEW MANUFACTURE OF ','',t)
    own_head=bool(re.match(r'^(?:NRP )?(?:VALVES?|VALV|VLV)\b',object_noun)
        or re.match(r'^(?:MOTORIZED |MOTOR OPERATED )?(?:MAIN |WHEEL |LAMELLAR |MIXING |CONTROL |FIRING |SERVO |CHECK |BALL |GATE |SOLENOID |BUTTERFLY |DIAPHRAGM |SHUTOFF |REGULATING |PLUG |GLOBE |NEEDLE )?(?:VALVES?|VALV|VLV)\b',object_noun))
    work=bool(re.search(r'\b(?:REPAIR(?!\s+(?:PARTS?|KITS?))|RENOVATE|RENOVATION|REFURBISH|REFURBISHMENT|REHAB|REHABILITATION|OVERHAUL|INSTALL|INSTALLATION|CONSTRUCTION|REMANUFACTURE|SERVICES?)\b',t)
              or re.search(r'\b(?:REPLACE|REPLACEMENT|REMOVE|REMOVAL)\b',t) and code.startswith(('Y','Z')))
    project=code.startswith(('Y','Z')) or work and (not own_head or code.startswith('J'))
    object_text=re.sub(r'\bMOTOR OPERATED (?=(?:[A-Z]+ ){0,2}VALVES?\b)','',t)
    unrelated=bool(re.search(r'\b(?:HANGAR|PAVING|EPOXY|TERMITE|LANDSCAPING|BOILERS?|WATER MAINS?|WATER SUPPLY|METERS?|PUMP HOUSE|STORAGE TANK|GENERATOR|RADIO TOWER|HYDRANTS?|SEWER|AIR STRIPPER|WATER TANK|FENCING|ASPHALT|ELECTRICAL|COMMUNICATION|PUMPS?|MOTORS?)\b',object_text))
    # A place, an operational verb or a valve mentioned among other project
    # objects does not make the entire funded project a valve product.
    if project and not valve and not code.startswith(('Y','Z')):
        if code=='R425' and re.search(r'\b(?:TECHNICAL SERVICES|ENGINEERING)\b',t):
            return Proposal('MIXED_OR_OTHER_PROJECT',work='services.engineering',
                reason='OWN_SCOPE_IS_ENGINEERING_WORK_NOT_A_VALVE_PRODUCT')
        return Proposal('REVIEW_REQUIRED',reason='SERVICE_SCOPE_NEEDS_ITS_OWN_TYPED_WORK_EVIDENCE')
    if project and (unrelated or not valve):
        return Proposal('MIXED_OR_OTHER_PROJECT',work=('services.facilities' if code.startswith(('Y','Z'))
            else 'services.engineering' if code=='R425' else 'services.sustainment.repair'),
            reason='PROJECT_AMOUNT_IS_NOT_A_PRICED_VALVE_EXTENT',valve_related=valve)
    if project and valve:
        target_work=('services.facilities' if code.startswith(('Y','Z')) else
                     'services.engineering' if code=='R425' and re.search(r'\b(?:ENGINEERING|TECHNICAL SERVICES|DESIGN)\b',t) else 'services.sustainment.repair')
        return Proposal('VALVE_RELATED_WORK',work=target_work,
            reason='OWN_SCOPE_IS_VALVE_WORK_NOT_A_COMPLETE_PRODUCT',valve_related=True)
    if re.search(r'\bVALVE/ACTUATOR\b|\bACTUATOR/VALVE\b',t):
        return Proposal('REVIEW_REQUIRED',reason='INTEGRATED_ASSEMBLY_NEEDS_PART_EXTENT',valve_related=True)
    if parts:
        return Proposal('OWN_VALVE_PARTS',product=VALVE_ROOT+'.parts',reason='EXPLICIT_VALVE_PART_OBJECT',valve_related=True)
    if valve and re.search(r'\b(?:MODULE KIT|KIT)\b',t):
        return Proposal('REVIEW_REQUIRED',reason='KIT_CONTENTS_DO_NOT_ESTABLISH_COMPLETE_VALVE',valve_related=True)
    # Accept direct object nouns, not a valve word elsewhere in a broad scope.
    own=own_head
    if own and not re.search(r'\b(?:VALVE OFF|INVESTIGATION|INVESTIGATIONS|TESTING|TRAINING)\b',t):
        if re.search(r'\bAND (?:PUMPS?|MOTORS?|BOILERS?|PIPING|FITTINGS)\b',t):
            return Proposal('REVIEW_REQUIRED',reason='MULTIPLE_PURCHASED_OBJECTS_NEED_PRICED_EXTENTS',valve_related=True)
        product=VALVE_ROOT
        for pattern,subtype in SUBTYPES:
            if re.search(r'\b(?:'+pattern+r')',t):product+='.'+subtype;break
        return Proposal('OWN_VALVE_PRODUCT',product=product,reason='EXPLICIT_OWN_FUNDED_VALVE_OBJECT',valve_related=True)
    if re.match(r'^(?:PROCURE\b.*)?(?:COOLING COIL|ACTUATORS?|MOTORS?|SOLENOID ELECTRICAL|PIN AND BEARINGS)\b',t):
        return Proposal('OTHER_OBJECT',reason='OWN_NOUN_IS_NOT_A_VALVE')
    return Proposal('REVIEW_REQUIRED',reason='OWN_OBJECT_OR_PRICED_EXTENT_NOT_ESTABLISHED',valve_related=valve)

def inheritance_allowed(action,*,single_product_scope_proof=None,read_verified_proof=None):
    """Annual totals/history hashes alone cannot authorize a product extent."""
    product=action.get('product_technology')
    if not is_valve(product):return True
    own=propose(action.get('description'),action.get('psc'))
    if own.disposition in ('OWN_VALVE_PRODUCT','OWN_VALVE_PARTS'):
        return True
    if own.disposition!='REVIEW_REQUIRED':return False
    proof_pin=single_product_scope_proof or {}
    # A caller-supplied assertion is not source evidence. The resolver must
    # authenticate the immutable version and SHA before returning its body.
    if read_verified_proof is None or not isinstance(proof_pin,dict):return False
    if not (proof_pin.get('key','').startswith('governance/market_intelligence/candidates/')
        and proof_pin.get('version') not in (None,'','null')
        and re.fullmatch('[a-f0-9]{64}',proof_pin.get('sha256',''))):return False
    proof=read_verified_proof(proof_pin)
    return (proof.get('status')=='VERIFIED_SINGLE_PRODUCT_FUNDED_SCOPE'
        and proof.get('scope_sha256')==action.get('scope_sha256')
        and proof.get('native_record_id')==action.get('native_record_id')
        and proof.get('product_technology')==product
        and proof.get('all_funded_objects_qualified') is True
        and proof.get('has_mixed_project_scope') is False
        and all(proof.get(k)==action.get(k) and action.get(k) is not None
            for k in ('source_kind','source_record_id','fiscal_year','allocation_id'))
        and bool(proof.get('source_history_pin')))

def needs_review(action):
    """Existing blanks enter the review queue; holds are never auto-approved."""
    if action.get('product_technology') is None and action.get('work_type') is None:
        return str(action.get('psc') or '').strip() in VALVE_CODES or propose(action.get('description')).valve_related
    return is_valve(action.get('product_technology')) and not inheritance_allowed(action)

def review_record(action):
    value=asdict(propose(action.get('description'),action.get('psc')))
    value.update(policy_version=POLICY_VERSION,review_required=needs_review(action),
                 prior_hold_preserved=(action.get('review_basis') or '').startswith('HOLD_'),
                 needs_exact_application_authority=True)
    return value

def incoming_project_sql(alias='n'):
    """Conservative guard for NEW annual/broader valve-product broadcasts.

    Exact prior reviewed actions are handled separately by scope carry. This
    predicate never changes cents, allocation keys, market or platform fields.
    """
    if not re.fullmatch('[a-z][a-z0-9_]*',alias):raise ValueError('Invalid SQL alias')
    text=f"upper(coalesce({alias}.description,''))"
    product=f"({alias}.product_technology='flow.valves' OR starts_with({alias}.product_technology,'flow.valves.'))"
    service=f"regexp_like({text},'(^|[^A-Z])(REPAIR|SERVICES?)([^A-Z]|$)')"
    explicit_work=f"regexp_like({text},'(^|[^A-Z])(OVERHAUL|REMANUFACTURE|INSTALLATION|REFURBISHMENT|CONSTRUCTION)([^A-Z]|$)')"
    kit=f"regexp_like({text},'(^|[^A-Z])(REPAIR|SERVICE|PARTS?) KIT([^A-Z]|$)')"
    construction=f"regexp_like(upper(coalesce({alias}.psc,'')),'^[YZ]')"
    return f"({product} AND ({construction} OR {explicit_work} OR ({service} AND NOT {kit})))"
