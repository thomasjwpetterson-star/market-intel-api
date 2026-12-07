import unittest
from copy import deepcopy
from valve_scope_policy import propose,inheritance_allowed,needs_review,review_record

class ActualScopeRegressions(unittest.TestCase):
    def test_hangar_annual_tag_does_not_spread_across_unrelated_actions(self):
        texts=['PROVIDE ALL LABOR TO CHANGE HANGAR BAY INTERIOR CONCRETE PAVING',
               'CHANGE EPOXY FLOORING SYSTEM','TG002 TERMITE CHEMICAL TREATMENT',
               'ADD A NEW DEDICATED WATER SUPPLY INCLUDING BACKFLOW VALVES AND METERS']
        for text in texts:
            row={'description':text,'psc':'Y1BZ','product_technology':'flow.valves','origin_grain':'AWARD_YEAR'}
            self.assertFalse(inheritance_allowed(row),text)
    def test_pure_repair_is_work(self):
        self.assertEqual(propose('REPAIR WATER VAULT VALVES PHASE 5','Z2QA').disposition,'VALVE_RELATED_WORK')
        self.assertEqual(propose('TECHNICAL SERVICES ARE FURTHER DESCRIBED IN THE STATEMENT OF WORK.','R425').work,'services.engineering')
    def test_mixed_pump_and_piping_projects(self):
        for text in ('REPLACE DRAINAGE PUMP, PIPING AND ASSOCIATED VALVES',
                     'REPLACE FIRE MAIN PIPING, VALVES, FITTINGS, ELECTRICAL WORK',
                     'REPLACE CT DISCHARGE SUPPLY HEADER AND 7 CT PUMPS AND CHECK VALVES'):
            self.assertEqual(propose(text,'Z2ED').disposition,'MIXED_OR_OTHER_PROJECT')
    def test_explicit_recovered_hardware_and_subtype(self):
        for text,target in [('8512281412!VALVE,GATE','flow.valves.gate'),
                            ('VALVE,BALL','flow.valves.ball'),('VALVE,REGULATING,FL','flow.valves.regulating'),
                            ('VALVE,SOLENOID','flow.valves.solenoid'),('VALVE,DISCHARGE,AIR','flow.valves'),
                            ('WHEEL VALVE','flow.valves')]:
            self.assertEqual(propose(text,'4820').product,target)
    def test_parts_not_complete_subtypes(self):
        self.assertEqual(propose('PARTS KIT, BALL VALV','4820').product,'flow.valves.parts')
        self.assertEqual(propose('BODY,VALVE','4820').product,'flow.valves.parts')
        self.assertEqual(propose('SERVO VALVE MODULE KIT','2915').disposition,'REVIEW_REQUIRED')
        for text in ('VALVE REPAIR KIT, 1/2, RK188','HAWS WATER FOUNTAIN VALVE REPAIR KIT','SERVICE KIT VALVE S',
                     'INLET VALVE REPAIR KIT - DENORA'):
            self.assertEqual(propose(text,'5680').product,'flow.valves.parts')
    def test_mixed_hardware_parts_are_not_facilities_services(self):
        d=propose('USS MPDE REPAIR PARTS: INJECTION PUMP 2 EA, AIR SHUT-OFF VALVE 4 EA, EXHAUST GAS SHUT-OFF VALVE 4 EA','4820')
        self.assertEqual(d.disposition,'REVIEW_REQUIRED');self.assertIsNone(d.work)
    def test_valve_code_is_not_sufficient(self):
        for text in ('COOLING COIL,AIR,DU','ACTUATOR,ELECTRO-ME','REGULATING ELEMENT,','CONTROL UNIT,REMOTE'):
            self.assertIsNone(propose(text,'4820').product)
        self.assertEqual(propose('VALVE/ACTUATOR ASSY','4810').disposition,'REVIEW_REQUIRED')
    def test_complete_motorized_valve_is_not_just_a_motor(self):
        self.assertEqual(propose('MOTORIZED BALL VALVES 420MA TWOWAY VALVE','5680').product,'flow.valves.ball')
        self.assertEqual(propose('MOTOR OPERATED VALVE SERVICE','J999').disposition,'VALVE_RELATED_WORK')
    def test_exact_abbreviation_is_bounded(self):
        self.assertEqual(propose('PARTS KIT, BALL VAL','4820').product,'flow.valves.parts')
        self.assertIsNone(propose('PARTS KIT, BALL VAL_UNREVIEWED','4820').product)
        self.assertEqual(propose('SEAT,VALVE','4820').product,'flow.valves.parts')
        self.assertEqual(propose('DIAPHRAGM,VALVE,FLA','4820').product,'flow.valves.parts')
        self.assertEqual(propose('DIAPHRAGM VALVE','4820').product,'flow.valves.diaphragm')
    def test_new_manufactured_hardware_is_not_a_service(self):
        self.assertEqual(propose('NEW MANUFACTURE OF VALVE, GATE FOR THE KC-135 AIRCRAFT.','4820').product,'flow.valves.gate')
        self.assertIsNone(propose('VALVE AND PUMP ASSEMBLY','4820').product)
    def test_old_blank_is_reviewed_and_hold_is_not_approved(self):
        row={'description':'VALVE,GATE','psc':'4820','product_technology':None,'work_type':None,
             'review_basis':'HOLD_UNREVIEWED_NATIVE_SCOPE','is_new_native':False,'net_usd':'-100.00'}
        before=deepcopy(row);result=review_record(row)
        self.assertTrue(needs_review(row));self.assertTrue(result['prior_hold_preserved'])
        self.assertFalse(result['automatic_approval']);self.assertEqual(row,before)
    def test_generic_modification_requires_exact_scope_proof(self):
        row={'description':'SPARES','psc':'2915','product_technology':'flow.valves.directional',
             'scope_sha256':'scope-A','native_record_id':'action-A','source_kind':'PRIME_AWARD',
             'source_record_id':'award-A','fiscal_year':2026,'allocation_id':'A'}
        self.assertFalse(inheritance_allowed(row))
        proof={'status':'VERIFIED_SINGLE_PRODUCT_FUNDED_SCOPE','scope_sha256':'scope-A',
               'native_record_id':'action-A','product_technology':'flow.valves.directional',
               'all_funded_objects_qualified':True,'has_mixed_project_scope':False,
               'source_history_pin':{'sha256':'a'*64},
               **{k:row[k] for k in ('source_kind','source_record_id','fiscal_year','allocation_id')}}
        pin={'key':'governance/market_intelligence/candidates/scope.json','version':'version-A','sha256':'b'*64}
        self.assertFalse(inheritance_allowed(row,single_product_scope_proof=proof))
        self.assertTrue(inheritance_allowed(row,single_product_scope_proof=pin,read_verified_proof=lambda p:proof))
        for key,value in [('scope_sha256','other'),('native_record_id','other'),('has_mixed_project_scope',True)]:
            bad={**proof,key:value};self.assertFalse(inheritance_allowed(row,single_product_scope_proof=pin,read_verified_proof=lambda p:bad))
    def test_existing_valid_product_and_other_dimensions_are_untouched(self):
        row={'description':'VALVE,DISCHARGE,AIR','psc':'1660','product_technology':'flow.valves',
             'market_node':'US_FIGHTER_AIRCRAFT','platform_ids':['F_16'],'net_usd':'0.00'}
        before=deepcopy(row);self.assertTrue(inheritance_allowed(row));review_record(row);self.assertEqual(row,before)

if __name__=='__main__':unittest.main()
