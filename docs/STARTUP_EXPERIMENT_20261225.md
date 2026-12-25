# Startup experiment — held, not recommended for production

Prepared 25 December 2026. Base: `6b71484ff77ed2209ca55996f5fba6770bbff210`.

The 24 December platform-initiated replacement reached Render's 15-minute startup deadline while building cold Dashboard/Explorer projections. Its subsequent replacement became ready. The failed candidate was not an OOM event; readiness correctly withheld traffic. The experiment does not weaken readiness, private/Main release compatibility, stored Explorer identities, memory limits, serving concurrency, checkpoints or atomic live refreshes.

The experiment temporarily disables DuckDB insertion-order buffers during cold preparation and restores the previous order/thread settings on both success and failure. It is **disabled by default**, including on invalid environment values. Only the explicit local/rehearsal setting `MIMIR_DASHBOARD_PREPARE_PRESERVE_ORDER=0` selects it; never set that in production without new evidence and approval.

Validation: 26 focused tests passed. Four sequential synthetic builds with 300,000 native action rows and 300,000 native award rows passed table-content and eight Explorer-page parity checks. Memory was capped at 256 MB inside DuckDB, with an external 700 MiB process RSS guard, a 1 GiB free-disk floor and a 180-second per-run stop. No OOM or guard incident occurred.

Baseline build times: 2.242 s / 2.291 s; candidate: 2.354 s / 2.209 s. Baseline mean 2.267 s, candidate mean 2.282 s: no demonstrated speed improvement. Candidate peak RSS was approximately 398 MiB, versus baseline 350–371 MiB. The result is insufficient to justify deploying or enabling it.

This synthetic fixture is not the 26–30 million-row production source. It does not prove the Render startup deadline can be met, or production-scale peak memory. No cloud resources, production pointers or Render settings were changed. Do not extrapolate a production speedup from it.

Run the focused suite with the isolated test environment:

```
.test-venv/bin/python -m pytest -q test_dashboard_startup_order.py test_dashboard_projection.py test_explorer_code_projection.py test_explorer_page_read.py
.test-venv/bin/python scripts/benchmark_startup_order.py --rows 300000
```

The benchmark deletes only its own generated scratch databases after saving each result. Its summary status refers to result parity and guards, not acceptance of the optimization.

Future gate: use a separately approved isolated full-source rehearsal with the exact pinned production Main and private mapping manifests; verify source identity, table contents, tie cases, filtered queries, readiness, load behaviour and RSS before considering this change. Retain the current serving deployment `dep-dcctgibtqb8s73fkcusg` and source `1b2a18a805edfce8d579ae6876541e2b2c2a7450`. No deploy is authorized by this review package.
