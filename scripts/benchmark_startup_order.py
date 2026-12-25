"""Bounded synthetic cold-build A/B. No AWS calls or production pointers."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import duckdb
import psutil

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / '.benchmark' / 'startup-order'


def child(mode, rows, run):
    sys.path.insert(0, str(ROOT))
    from dashboard_projection import build_dashboard_projection
    from test_programme_scope_counts import namespace
    from types import SimpleNamespace
    folder = WORK / run
    folder.mkdir(parents=True, exist_ok=True)
    db = duckdb.connect(str(folder / 'serving.duckdb'))
    db.execute("SET memory_limit='256MB'")
    db.execute('SET threads=1')
    db.execute("SET max_temp_directory_size='768MB'")
    db.execute("SET temp_directory='" + str(folder / 'spill') + "'")
    # Deterministic, signed, nullable native records with repeated descriptions.
    db.execute('''CREATE TABLE v_transactions AS WITH native AS (SELECT
        ('A-'||(i//2))::VARCHAR award_key,('TX-'||i)::VARCHAR transaction_key,
        'FPDS' source_system,('CONTRACT-'||(i//2))::VARCHAR contract_id,
        CASE WHEN i%97=0 THEN 'TARGET' ELSE '' END platform_family,
        (2023+i%3)::INTEGER AS year,'Navy' sub_agency,'DoD' parent_agency,
        CASE i%4 WHEN 0 THEN 'AIR' WHEN 1 THEN 'NAVAL' WHEN 2 THEN 'LAND' ELSE 'OTHER' END market_segment,
        '1510' psc,'336413' naics_code,('Vendor '||(i%1000))::VARCHAR vendor_name,
        LPAD((i%1000)::VARCHAR,5,'0') vendor_cage,
        CASE WHEN i%7=0 THEN -19.5 ELSE 101.25 END::DOUBLE spend_amount,
        ('2025-02-'||LPAD((1+i%28)::VARCHAR,2,'0'))::VARCHAR action_date,
        ('Native '||md5((i//2)::VARCHAR)||' '||md5((i//2+1)::VARCHAR))::VARCHAR description,
        LPAD((i%10000)::VARCHAR,9,'0') niin,('5360'||LPAD((i%10000)::VARCHAR,9,'0'))::VARCHAR nsn,
        2::INTEGER platform_count,'DLA' source_of_supply
        FROM range(?) r(i)) SELECT *,CASE WHEN transaction_key LIKE '%11' THEN NULL
        WHEN transaction_key LIKE '%15' THEN '' ELSE description END base_award_description,
        CASE WHEN transaction_key LIKE '%17' THEN ' ' ELSE description END action_description
        FROM native''', [rows])
    annual = ','.join(f"(i%101-20)::VARCHAR AS obligations_fy{y},(i%3)::VARCHAR AS action_count_fy{y},"
                      f"'{y}-01-01'::VARCHAR AS earliest_action_date_fy{y},'{y}-09-30'::VARCHAR AS latest_action_date_fy{y}"
                      for y in range(2020, 2027))
    db.execute('''CREATE TABLE v_contracts_rolled AS SELECT ('A-'||i)::VARCHAR award_key,
        ('CONTRACT-'||i)::VARCHAR contract_id,('Vendor '||(i%1000))::VARCHAR vendor_name,
        LPAD((i%1000)::VARCHAR,5,'0') vendor_cage,'Navy' sub_agency,'DoD' parent_agency,
        CASE WHEN i%97=0 THEN 'TARGET' ELSE '' END platform_family,
        CASE i%4 WHEN 0 THEN 'AIR' WHEN 1 THEN 'NAVAL' WHEN 2 THEN 'LAND' ELSE 'OTHER' END market_segment,
        '1510' psc,'336413' naics_code,'Aircraft parts' naics_description,
        LPAD((i%10000)::VARCHAR,9,'0') niin,('5360'||LPAD((i%10000)::VARCHAR,9,'0'))::VARCHAR nsn,
        ('Native '||md5(i::VARCHAR))::VARCHAR description,
        CASE WHEN i%11=0 THEN NULL ELSE ('Native '||md5(i::VARCHAR)) END base_award_description,
        CASE WHEN i%17=0 THEN 'Changed' ELSE ('Native '||md5(i::VARCHAR)) END latest_action_description,
        ''' + annual + ' FROM range(?) r(i)', [rows])
    db.execute("CREATE TABLE v_network AS SELECT award_key,platform_family,year,market_segment,psc,vendor_name AS prime_name,vendor_cage AS prime_cage,vendor_name AS sub_name,vendor_cage AS sub_cage,description,spend_amount AS subaward_value,action_date,transaction_key AS source_dedup_key FROM v_transactions WHERE FALSE")
    db.execute("CREATE TABLE v_summary AS SELECT '1510' psc_code,'Aircraft' psc_description,'336413' naics_code,'Aircraft parts' naics_description")
    db.execute("CREATE TABLE v_platform_bom AS SELECT '000000001' niin,'TARGET' platform_family")
    db.execute("CREATE TABLE v_nsn_profile_lookup AS SELECT '000000001' niin,'5360000000001' nsn,'ITEM' item_name,'5360' fsc_code")
    db.execute("CREATE TABLE v_nsn_supplier_lookup AS SELECT niin,year,vendor_cage cage,vendor_name vendor,sub_agency,parent_agency,market_segment,spend_amount total_revenue,0.0 total_units_sold,action_date last_sold,platform_count,psc FROM v_transactions WHERE FALSE")
    db.execute('CHECKPOINT')
    started = time.monotonic()
    result = build_dashboard_projection(db, None, 'synthetic-pinned-source-A',
        preparation_threads=2, initial_build=True, preparation_preserve_order=mode == 'baseline')
    elapsed = time.monotonic() - started
    assert db.execute("SELECT current_setting('threads'),current_setting('preserve_insertion_order'),current_setting('memory_limit')").fetchone() == (1, True, '244.1 MiB')
    tables = ['dashboard_explorer_actions','dashboard_explorer_awards','dashboard_explorer_rank',
              'dashboard_actions','dashboard_network','dashboard_item_financial']
    parity = {}
    for table in tables:
        columns = [r[0] for r in db.execute('DESCRIBE '+table).fetchall() if r[0] not in ('_explorer_row_id','_explorer_action_row_id')]
        quoted = ','.join('"'+c+'"' for c in columns)
        parity[table] = db.execute('SELECT COUNT(*),bit_xor(hash('+quoted+')) FROM '+table).fetchone()
    ns = namespace()
    ns['get_duck_table_columns'] = lambda name: {r[0] for r in db.execute('DESCRIBE '+name).fetchall()} if name in {r[0] for r in db.execute('SHOW TABLES').fetchall()} else set()
    ns['CONTRACT_AWARD_SYNTHETIC_COLUMNS'] = {'contract_id','vendor_name','vendor_cage','base_award_description','latest_action_description','obligations_in_selected_period_usd','number_of_actions_in_selected_period'}
    query_rows = []
    timings = []
    for domain in ['AIR','NAVAL','LAND','OTHER']:
        for offset in [0, 50]:
            payload = SimpleNamespace(table='v_contract_awards_enriched', columns=list(sorted(ns['CONTRACT_AWARD_SYNTHETIC_COLUMNS'])), filters={'market_segment':domain,'year':[2025]})
            sql, params = ns['build_contract_awards_explorer_query_from_rollup'](payload, 50, offset)
            tick=time.monotonic(); answer=db.execute(sql,params).fetchall();timings.append(time.monotonic()-tick)
            query_rows.append(answer)
    output={'mode':mode,'rowsPerNativeRelation':rows,'buildSeconds':elapsed,'metadata':result,
            'tableParity':parity,'queryRows':query_rows,'querySeconds':timings,
            'dbBytes':(folder/'serving.duckdb').stat().st_size,'memoryLimit':'256MB',
            'threadsAfter':1,'orderAfter':True,'scope':'Synthetic local data, not a full production-source rehearsal'}
    db.close()
    (WORK/(run+'.json')).write_text(json.dumps(output,default=str,indent=2)+'\n')
    print(json.dumps({k:output[k] for k in ['mode','rowsPerNativeRelation','buildSeconds','dbBytes']}),flush=True)


def parent(rows):
    WORK.mkdir(parents=True,exist_ok=True)
    results=[]
    for index, mode in enumerate(['baseline','candidate','candidate','baseline']):
        if shutil.disk_usage(WORK).free < 1500*1024**2:
            raise RuntimeError('Insufficient free disk for the bounded local benchmark')
        run=str(index)+'-'+mode
        p=subprocess.Popen([sys.executable,__file__,'--child',mode,'--rows',str(rows),'--run',run],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        peak=0; started=time.monotonic(); guard=None
        while p.poll() is None:
            try: peak=max(peak,psutil.Process(p.pid).memory_info().rss)
            except psutil.NoSuchProcess: pass
            if peak>700*1024**2: guard='rss_above_700MiB'
            if shutil.disk_usage(WORK).free<1024**3: guard='free_disk_below_1GiB'
            if time.monotonic()-started>180:guard='run_above_180seconds'
            if guard:p.terminate();break
            time.sleep(0.1)
        stdout,stderr=p.communicate(timeout=10)
        if p.returncode or guard:
            print(json.dumps({'mode':mode,'guard':guard,'returncode':p.returncode,'stderr':stderr[-4000:]}),flush=True)
            raise RuntimeError('Bounded benchmark did not complete safely')
        result=json.loads((WORK/(run+'.json')).read_text());result['peakRssBytes']=peak
        results.append(result)
        print(json.dumps({'run':run,'buildSeconds':result['buildSeconds'],'peakRssBytes':peak,'queryMedianSeconds':sorted(result['querySeconds'])[len(result['querySeconds'])//2]}),flush=True)
        # Remove only this script's explicitly generated scratch database after evidence is saved.
        shutil.rmtree(WORK/run)
    parity=all(r['tableParity']==results[0]['tableParity'] and r['queryRows']==results[0]['queryRows'] for r in results)
    summary={'status':'PASS' if parity else 'FAIL_PARITY','rowsPerNativeRelation':rows,
             'tableAndQueryParity':parity,'guardIncidents':0,'oomKills':0,
             'results':[{k:v for k,v in r.items() if k!='queryRows'} for r in results],
             'productionSourceRehearsal':False}
    (WORK/'SUMMARY.json').write_text(json.dumps(summary,indent=2,default=str)+'\n')
    print(json.dumps({'status':summary['status'],'tableAndQueryParity':parity,'guardIncidents':0,'oomKills':0}),flush=True)
    if not parity:raise RuntimeError('Result parity failed; do not promote')


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--rows',type=int,default=300000)
    parser.add_argument('--child',choices=['baseline','candidate']);parser.add_argument('--run',default='run')
    args=parser.parse_args()
    child(args.child,args.rows,args.run) if args.child else parent(args.rows)
