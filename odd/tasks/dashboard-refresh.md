# Dashboard refresh: analytical forecast product (#82)

Objective: refresh the external Streamlit forecast dashboard into an analytical product: compact toolbar with narrow filters, hero forecast chart, KPI strip, collapsible table/CSV, theme, actuals/accuracy/series comparison, and Forecast/Accuracy/Monitoring views with deep links, origin comparison and monitoring. Parent epic #82; child issues #79, #80, #81 (and #78 linked as a child for hosting). Branch `feat/dashboard-refresh`. Test runner: `uv run pytest`.

## Specs

S1. Compact toolbar: "las listas desplegables no ocupen todo el ancho de la pantalla cuando esta maximizado". Origin selectbox, Level segmented control and Series pills sit in one left-aligned toolbar row with open space to the right; UI labels are English; Refresh clears the data cache.
S2. "el protagonista es el grafico del forecast": the forecast Altair chart fills the main area with height >= 520 px (560 default); point line, 85/90 bands, local-time axis, subtle day rules, unified tooltip, explicit legend, accessible colors.
S3. Header/metadata: origin, model URI, last-updated and level/series context; KPI strip with contextual total/peak/trough/85% band width using the existing `1.234,5` format.
S4. Data table: collapsed by default in an expander, selected slice only, formatted numbers, CSV download; existing `DASHBOARD_COLUMNS` and `variant='reconciled'` contract unchanged; refresh invalidates the cache.
S5. Visual theme: `.streamlit/config.toml` with a restrained light theme; no brittle CSS hacks; UI strings English.
S6. Analytical: actuals overlay from `gold_demand_hourly` when an origin has observed overlap; MAE, WAPE, coverage 85/90, pinball 85/90 with definitions matching `scripts/evaluate_intervals.py`/`fabric_forecast.intervals`; compare-all-series small multiples; explicit no-actuals state for the latest replay origin (`2026-09-01 06:00`) and graceful unavailable state when the gold endpoint/table is missing.
S7. Product: Forecast/Accuracy/Monitoring navigation; shareable `st.query_params` for origin, level, series, view and optional origin2; origin comparison overlay/delta; monitoring view for `gold_monitoring` + `forecast_watermark` with watermark/lag/alert, R_k, alerts and derived `retrain_requested`, plus an unavailable state on missing tables/endpoint.
S8. Tests and gates: SQLite fixture tests for the predictions/actuals/monitoring/watermark loaders, metric definitions, KPI/format helpers, query-param parse/serialize, origin compare helpers, and missing/no-overlap cases; `uv run pytest`, `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy scripts src tests`; docs updated (runbook/README).

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1-S5 (scope 1) | inline | done | `app/streamlit_app.py` compact toolbar, hero chart, KPI cards, collapsible table/CSV, `.streamlit/config.toml`; AppTest smoke 0 exceptions |
| T2 | S6 (scope 2) | inline | done | `scripts/dashboard.py` actuals loader/metrics/compare/kpis; chart overlay, Accuracy view, compare-all series, no-actuals state; 9 new tests |
| T3 | S7 (scope 3) | inline | done | view navigation, query-param parse/serialize, origin compare/delta, monitoring/watermark loaders and unavailable states; AppTest smoke covers all views |
| T4 | S8 (tests/docs) | inline | done | 351 pytest passed; ruff/format/mypy clean; runbook/README/task updated; AppTest smoke with mocked data (views + compare) |

## Log

L1: User original request for the dashboard refresh (verbatim): "necesito que antes de que nada, le hagamos un refresh al dashboard, para convertirlo en un producto agradable, visualmente estetico pero centrado en lo analítico\n\nnecesito que las listas desplegables no ocupen todo el ancho de la pantalla cuando esta maximizado, el protagonista es el grafico del forecast\n\nque opciones me recomendas para mejorar el dashboard a nivel funcional, analitico y estetico?" Follow-up: "perfecto, primero volcalo como issues (con uno padre) y luego implementalos a los tres alcances, quiero el resultado" and "pushealo y armá el PR"; later "agregá el issue #78 como child en el issue que creaste".

L2: Issues created: children #79 (scope 1), #80 (scope 2), #81 (scope 3); parent epic #82 with task-list links; #78 attached as an official GitHub sub-issue of #82.

L3: Implemented scopes 1-3. `scripts/dashboard.py` adds `load_actuals` (join mirroring `evaluate_intervals.py`), `attach_actuals`, `accuracy_metrics`/`accuracy_by` (MAE/WAPE + coverage/width/pinball matching `fabric_forecast.intervals`), `forecast_kpis`, `compare_origins`, `parse_query_state`/`query_params_for_state`, `load_monitoring`, `load_watermark`, `summarize_monitoring` and `series_options`. `app/streamlit_app.py` replaces the three full-width selectboxes with a compact left-aligned toolbar (`Origin` selectbox, `Level` segmented control, `Series` pills, open right space, Refresh), adds the 560 px hero Altair chart with styled bands/legend/unified tooltip/day rules, contextual KPI strip, collapsed CSV table, `Compare all series`, `Compare with another origin`, Forecast/Accuracy/Monitoring views, query-param deep links, actuals overlay with no-actuals state, and monitoring panel. SQL imports stay lazy; `.streamlit/config.toml` supplies the light theme. Tests: `tests/test_dashboard_analytics.py` (9 tests; 351 total passed), ruff/format/mypy clean; Streamlit AppTest smoke on mocked data exercised Forecast, compare-origin, Accuracy, Monitoring and compare-all with 0 exceptions. Pending: live SQL verification requires Fabric credentials (not available in this shell); docs updated in runbook/README.

L4 (2026-12-17): bug #84 (actuals overlay shifted 4 h / curve hours earlier). Root cause: the SQL endpoint stores the timezone-aware `target_start_local`/`target_end_local` columns as UTC instants (they equal `target_start_utc`/`target_end_utc`), while `gold_demand_hourly.pickup_hour` is naive New York wall time; the old join matched local actual hours directly against UTC target bounds and the chart labelled UTC as local. Fix: `load_predictions` re-derives local times from UTC columns; `load_actuals` converts UTC target windows to naive New York time, queries actuals in local time and sums observed hours per series (total = all services), omitting incomplete windows. Verified live on lh_gold: origin `2026-08-31 06:00`, total/hour h=0 now local `03:00` / actual `6901` (previously `07:00` UTC / `38478`, 4 h shifted); tests updated and added for local conversion + missing UTC bounds.
