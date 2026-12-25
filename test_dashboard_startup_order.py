"""Cold preparation may reorder storage, never values or runtime settings."""
import itertools

import pytest

import dashboard_projection as projection
from test_dashboard_projection import complete_sources
from test_platform_dashboard_reliability import dashboard


@pytest.mark.parametrize('runtime_order', [True, False])
def test_cold_preparation_preserves_results_and_restores_settings(dashboard, runtime_order):
    from private_platform_reference import reference_for
    db, ns = dashboard
    complete_sources(db)
    db.execute('SET threads=1')
    db.execute('SET preserve_insertion_order=' + str(runtime_order).lower())
    reference = reference_for(None)
    cases = [dict(name='VIRGINIA CLASS (SSN 774)', years=years, agency=buyer, domain=domain, psc=psc)
             for years, buyer, domain, psc in itertools.product(
                 [None, [2024], [2025]], [None, 'Navy', 'DoD'], [None, 'AIR'], [None, '1510'])]
    def reads():
        return [{name: ns[name](**case) for name in
                 ('get_platform_profile', 'get_platform_contractors', 'get_platform_awards', 'get_platform_subcontracts')}
                for case in cases]
    baseline = reads()
    result = projection.build_dashboard_projection(
        db, reference, 'source-A', preparation_threads=2, initial_build=True,
        preparation_preserve_order=False)
    ns['GLOBAL_CACHE']['dashboard_projection_ready'] = True
    assert reads() == baseline
    assert result['source_release'] == 'source-A'
    assert db.execute("SELECT current_setting('threads')").fetchone()[0] == 1
    assert db.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0] is runtime_order
    assert db.execute('SELECT source_release FROM dashboard_projection_release').fetchone()[0] == 'source-A'
    projection.verify_explorer_projection(db)


@pytest.mark.parametrize('runtime_order', [True, False])
def test_failed_cold_preparation_restores_order_threads_and_keeps_release_unpublished(dashboard, monkeypatch, runtime_order):
    db, ns = dashboard
    complete_sources(db)
    db.execute('SET threads=1')
    db.execute('SET preserve_insertion_order=' + str(runtime_order).lower())
    memory = db.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    def fail(conn):
        assert conn.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0] is False
        assert conn.execute("SELECT current_setting('threads')").fetchone()[0] == 2
        assert conn.execute("SELECT current_setting('memory_limit')").fetchone()[0] == memory
        raise RuntimeError('injected cold preparation failure')
    monkeypatch.setattr(projection, 'build_explorer_action_projection', fail)
    with pytest.raises(RuntimeError, match='injected cold'):
        projection.build_dashboard_projection(db, None, 'source-A', preparation_threads=2,
                                             initial_build=True, preparation_preserve_order=False)
    assert db.execute("SELECT current_setting('threads')").fetchone()[0] == 1
    assert db.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0] is runtime_order
    assert not ns['GLOBAL_CACHE'].get('dashboard_projection_ready')
    assert 'dashboard_projection_release' not in {r[0] for r in db.execute('SHOW TABLES').fetchall()}


def test_order_override_is_rejected_on_live_refresh_and_for_invalid_values(dashboard):
    db, _ = dashboard
    before = db.execute("SELECT current_setting('threads'), current_setting('preserve_insertion_order')").fetchone()
    with pytest.raises(ValueError, match='initial readiness'):
        projection.build_dashboard_projection(db, None, 'source-A', preparation_preserve_order=False)
    with pytest.raises(ValueError, match='boolean'):
        projection.build_dashboard_projection(db, None, 'source-A', initial_build=True, preparation_preserve_order='false')
    assert db.execute("SELECT current_setting('threads'), current_setting('preserve_insertion_order')").fetchone() == before


def test_startup_experiment_is_disabled_unless_explicitly_selected():
    import ast
    import os
    from pathlib import Path
    from unittest.mock import patch
    tree = ast.parse(Path('main.py').read_text())
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and
             isinstance(n.func, ast.Name) and n.func.id == 'build_dashboard_projection']
    assert len(calls) == 1
    expression = next(k.value for k in calls[0].keywords if k.arg == 'preparation_preserve_order')
    code = compile(ast.Expression(expression), '<startup order switch>', 'eval')
    for setting, loaded, expected in [(None, False, None), ('1', False, None),
                                      ('invalid', False, None), ('0', True, None),
                                      ('0', False, False)]:
        env = {} if setting is None else {'MIMIR_DASHBOARD_PREPARE_PRESERVE_ORDER': setting}
        with patch.dict(os.environ, env, clear=True):
            assert eval(code, {'os': os, 'GLOBAL_CACHE': {'last_loaded': loaded}}) is expected
