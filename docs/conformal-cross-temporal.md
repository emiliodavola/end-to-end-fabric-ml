# Manual cross-temporal conformal intervals — design sketch (#70 alternative)

Status: **alternative research sketch, not implemented and not on the #70
implementation path.** #70's specified method is the origin-bootstrap
(`origin_bootstrap_v1`); this note records how a manual conformal layer on a
combined cross-temporal hierarchy could be built, which papers it would rest
on, and what it would and would not guarantee, in case conformal coverage
becomes a separate requirement. The current implementation and its tests live
in `src/fabric_forecast/reconcile.py` and
`tests/test_forecast_interval_bootstrap.py`; the method itself is explained in
`docs/interval-calibration.md`.

## 1. Why a manual design

`hierarchicalforecast` 1.5.3 (latest on PyPI, and the same checks are on
`main`) cannot produce cross-temporal conformal intervals:

- `reconcile(..., temporal=True)` requires `Y_df=None`
  (`NotImplementedError: Temporal reconciliation requires Y_df to be None.`).
- `intervals_method="conformal"` requires `Y_df`
  (`ValueError: You need to provide Y_df when using intervals_method=conformal.`).
- `temporal=True` therefore only supports `normality` for intervals;
  `bootstrap` and `permbu` are rejected explicitly.
- The official examples reconcile cross-sectionally and temporally in two
  separate steps; there is no combined conformal sampler.

## 2. Papers it would rest on

| Layer | Paper | Use |
| --- | --- | --- |
| Conformal calibration | Principato, Stoltz, Amara-Ouali, Goude, Hamrouche & Poggi, *Conformal Prediction for Hierarchical Data*, arXiv:2411.13479 (v4) | Structural matrix `H`, component-wise split conformal with signed scores and projection `P` (`P H = H`), Algorithm 5 and Theorem 2 |
| Cross-temporal structure | Girolimetto, Athanasopoulos, Di Fonzo & Hyndman (2024), *Cross-temporal probabilistic forecast reconciliation*, IJF 40, 1134-1151 | Cross-temporal summing matrix `S_ct` (Kronecker of temporal and cross-sectional structures), projection `P_ct`, multi-step/overlapping residuals |
| Optimal projection | Di Fonzo & Girolimetto (2020), *Cross-temporal forecast reconciliation: optimal combination method and heuristic alternatives*, IJF | `P_ct` (optimal combination) |
| Sequential vs optimal | Girolimetto & Di Fonzo (2025), *Cross-temporal forecast reconciliation: insights on sequential, iterative, and optimal approaches*, Stat. Methods Appl. | When a two-step procedure matches the cross-temporal optimum; computation and memory trade-offs |
| Temporal hierarchy | Hyndman, Athanasopoulos, Bergmeir & Caceres (2016), *Forecasting with temporal hierarchies*, EJOR | Construction of the temporal summing matrix `S_te` from non-overlapping aggregation |
| Non-exchangeable time series | Gibbs & Candès (2021); Zaffran et al. (2022); Gibbs & Candès (2024) | ACI-style adaptive calibration when rolling-origin scores are not exchangeable |
| Multi-step aggregated targets | Sabashvili (2026), *Simulation-Augmented Multi-Step Split Conformal Prediction for Aggregated Forecasts*, arXiv:2606.16356 | Block-bootstrap multi-step scores and empirical-quantile paths for aggregated horizons |

No single paper does "conformal prediction on a cross-temporal reconciled
hierarchy". The design is a composition: the conformal layer is Principato's
general-`H` Algorithm 5; the hierarchy and projection are Girolimetto's
cross-temporal framework.

## 3. Construction

### 3.1 Combined hierarchy

Let the bottom level be the four channels over the `H` hourly steps of the
product window. Define:

- `S_cs`: the cross-sectional structural matrix (total = sum of channels).
- `S_te`: the temporal structural matrix (day/week blocks = sums of the bottom
  hourly cells), built from Hyndman et al. (2016).
- `S_ct = S_te ⊗ S_cs` (Kronecker product, with the row/column order fixed by
  the implementation): every combined node is a `(cross-sectional series,
  temporal level)` pair, and every column is a `(channel, hour)` cell.
- `P_ct`: a cross-temporal reconciliation projection such that
  `P_ct S_ct = S_ct` (e.g. MinTrace/optimal combination, or the composition of
  the two one-dimensional projections; see Girolimetto & Di Fonzo 2025).

The node vector `y` for one origin contains all combined nodes; its dimension is
much larger than the 5 x 3 product rows in `gold_predictions` (it includes the
bottom cells and every day/week block). Sparse matrices are required.

### 3.2 Calibration

Follow the #70 calibration window (104 weekly origins, refit every 13 weeks,
predict the 672-hour product):

1. For each calibration origin `o`, take the realized combined-node vector
   `y_o` (aligned with the same temporal blocks) and the reconciled point
   vector `mu_o = P_ct * y_hat_o`.
2. Signed non-conformity scores `s_o = y_o - mu_o`, component by component
   (Principato Algorithm 5).
3. For each component `i` and confidence level `L`, take the empirical
   quantiles with the finite-sample indices:
   `q_lo(i) = s_(floor((T_cal + 1) * alpha / 2), i)`,
   `q_hi(i) = s_(ceil((T_cal + 1) * (1 - alpha / 2)), i)`, where `alpha = 1 - L`.
4. The interval is `[mu_i + q_lo(i), mu_i + q_hi(i)]`; widen to the point and
   to zero, then order the 85% band inside the 90% band.

The realized vector `y_o` must be built on the same horizon alignment as the
projection (the temporal levels have different frequencies and horizons), which
is the main implementation risk: a naive flattening of `gold_predictions` rows
would not match `S_ct`.

```mermaid
flowchart LR
  A["Calibration origins (rolling)"] --> B["y_o: realized combined nodes"]
  A --> C["yhat_o: base forecasts"]
  C --> D["mu_o = P_ct * yhat_o (reconciled)"]
  B --> E["signed scores s_o = y_o - mu_o"]
  D --> E
  E --> F["Per-component conformal quantiles\nfloor/ceil((T_cal+1) alpha/2)"]
  F --> G["intervals mu_o + q_lo / q_hi\nper combined node"]
```

## 4. Guarantees and limits

**What it guarantees (under the paper's assumptions).** For each component `i`,
`P(y_i in C_i) >= 1 - alpha` (component-wise marginal coverage, Theorem 2 of
Principato et al.), provided the calibration scores are exchangeable / i.i.d.
The projection `P` must satisfy `P H = H`. The coverage result is
distribution-free; the efficiency results need an additional elliptical-score
assumption.

**What it does not guarantee.**

- **Joint coverage.** Having each node at 90% does not mean all nodes are
  simultaneously inside their intervals with 90% probability. The paper's
  joint-coverage variant uses ellipsoidal sets in the coherent subspace; those
  are coherent regions but not rectangular per-node intervals (extracting boxes
  from the ellipsoid is conservative).
- **Time-series validity.** Theorem 2 assumes exchangeable scores; rolling-origin
  hourly residuals are temporally dependent. The paper itself lists
  time-series hierarchical data as future work and points to ACI. An ACI or
  block/multi-step calibration layer would be needed for a defensible finite
  sample statement; otherwise coverage is an empirical gate only.
- **Efficiency without distributional assumptions.** The coverage theorem is
  distribution-free; the efficiency results require elliptical scores.

**Interval bounds are marginal, not coherent, and that is expected.** Each
node's bound is the marginal quantile of that node's score distribution;
quantiles are not additive (`q_alpha(total) != sum_c q_alpha(c)` in general, and
the same holds for day/week against the sum of their hours). The bounds are not
supposed to satisfy the hierarchy constraints: the coherence requirement applies
to the point forecasts (which `P H = H` guarantees) and, when a path method is
used, to the simulated paths. Forcing `hi_total = sum_c hi_c` would ignore the
dependence between channels and overstate the uncertainty of the aggregate. In
this sketch the component-wise intervals are the correct shape of each node's
own uncertainty level.

## 5. Alternatives and when each matters

1. **Coherent-path conformal.** Generate coherent paths first (channel residuals
   resampled as whole paths, total = sum of channels, day/week = sums of the
   same hours), calibrate the interval level conformally on the calibration
   paths (e.g. a single conformal adjustment/scale per level and series, or
   SA-MSCP-style block-bootstrap multi-step scores), and take per-node marginal
   quantiles over those paths. The bounds remain marginal per node (still not
   additive); the point of the path construction is to propagate the joint
   dependence across series and levels and to derive all nodes from the same
   scenarios. This is the conformalized version of the current
   `origin_bootstrap_v1`.
2. **Joint conformal regions** (Principato Section 2.3.1 and Section 3): valid
   joint coverage with ellipsoidal coherent regions, but the output is not the
   `gold_predictions` interval columns; converting to per-node boxes widens
   them substantially.
3. **Component-wise SCP on the combined hierarchy (this sketch)**: simplest
   conformal layer, coherent point forecasts through `P_ct`, per-node marginal
   bounds (which need not be coherent). It does not need simulated paths.

## 6. Implementation sketch (if pursued)

- New module `src/fabric_forecast/conformal.py`: `cross_temporal_matrix`
  (`S_ct` from `S_cs` and `S_te`), `cross_temporal_projection` (`P_ct`),
  `reconcile_cross_temporal_points`, `conformal_node_intervals`
  (Algorithm 5 quantiles), and a calibration-frame builder aligned to the
  weekly origins.
- `train.py` backtest reuse: the 104-origin rolling backtest yields `y_o` and
  `y_hat_o`; it persists the combined-node scores (or the aligned frames).
- `config.py`/`conf/forecast.json`: new `interval_method` value (for example
  `conformal_cross_temporal`) with its calibration settings.
- `schema.py`/`job.py`: attach the bounds; the schema keeps its ordering and
  point-containment checks (it does not require, and must not require, additive
  bounds).
- Tests: synthetic hierarchy with known coverage; quantile-index boundary
  tests; determinism; alignment tests for temporal frequencies.
- Effort: research-grade. The hard parts are (a) building and validating `S_ct`
  and `P_ct` against the existing 672-hour product, (b) the temporal-frequency
  alignment of calibration vectors, and (c) choosing between ACI/multi-step
  calibration for non-exchangeable time series.

## 7. Recommendation

Component-wise conformal on the combined hierarchy is a valid option: point
forecasts stay coherent through `P_ct`, and each node gets marginal conformal
bounds; the bounds are not additive and do not need to be. The choice between
options 1 and 3 is about guaranteed properties, not about bound coherence:

- Option 3 is simpler and gives per-node marginal coverage, with the
  exchangeability and joint-coverage caveats above.
- Option 1 (conformalized coherent paths) is a smaller extension of the current
  `origin_bootstrap_v1`. It keeps the path-based construction that propagates
  the joint dependence across series and levels; use it if the intervals should
  be derived from the same coherent scenarios or if joint coverage/path-level
  calibration is desired.
- Option 2 is the choice only if simultaneous coverage of all nodes is a hard
  requirement and ellipsoidal regions are acceptable.

## 8. Open questions

- Which calibration design is defensible for non-exchangeable hourly scores:
  rolling-origin split conformal, ACI, or block-bootstrap multi-step conformal?
- For the per-node bounds, should the quantiles come from coherent simulated
  paths (option 1) or from per-node score distributions (option 3)? This
  decides whether the joint dependence is propagated into the dispersion of
  each node.
- Can the two-step cross-sectional/temporal projection be used instead of the
  dense `S_ct` to keep memory and runtime bounded on the trial capacity?
