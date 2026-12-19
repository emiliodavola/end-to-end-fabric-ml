# Proceso end-to-end — estado actual y trabajo pendiente

> Este documento se deriva del **código**: los scripts bajo `scripts/`, la biblioteca compartida
> bajo `src/fabric_forecast/`, las definiciones de ítems de Fabric bajo `fabric/` y la
> configuración bajo `conf/`. Donde la prosa de los documentos y el código no coinciden, gana el
> código; este diagrama se leyó del código, no de los otros archivos `.md`.
>
> Alcance de la rama: rama actual `refactor/notebook-shared-logic` (#191), sobre `main` después de
> #195, con los workspaces de Fabric en vivo en el rollout del 2026-12-19.
> Instantánea: 2026-12-19.

## Leyenda

| Color | Significado |
|---|---|
| Verde | Implementado **y** verificado en vivo en los workspaces actuales de Fabric. |
| Ámbar | Implementado y ejecutado parcialmente en vivo; el resultado end-to-end aún está pendiente. |
| Rojo | No construido / no ejecutado todavía — trabajo pendiente. |
| Gris | Paso externo o manual (no expresable en Git). |

## 1. Plano de control y despliegue de ítems

Leído desde `scripts/bootstrap.py`, `scripts/deploy.py`, `scripts/check_conventions.py` y las
definiciones de ítems bajo `fabric/`. El bootstrap es idempotente y aprovisiona workspace →
carpetas → lakehouses con esquemas habilitados → `Files/_config` (+ `Files/reference` en gold) →
`parameter.yml` generado → registro de ML. El deploy es create-or-update con `fabric-cicd` desde
`fabric/<profile>/`, prepara la wheel de `fabric_forecast` en el Environment de cada perfil y
publica notebooks minimalistas. Las 15 notebooks son entrypoints finos (parámetros, imports,
configuración y llamadas de nivel superior); la lógica reutilizable vive en `src/fabric_forecast`
y `scripts/check_conventions.py` rechaza declaraciones `def`/`class` dentro de notebooks
(regla 15 de AGENTS.md).

```mermaid
flowchart TB
  subgraph REPO["Repositorio (fuente de verdad)"]
    DP["conf/dataplatform.toml"]:::done
    AN["conf/analytics.toml"]:::done
    ITEMS["fabric/dataplatform/ + fabric/analytics/"]:::done
    WHEEL["src/fabric_forecast → wheel fabric_forecast"]:::done
    REF["conf/reference/*.csv"]:::done
    MAN["conf/manifest.csv"]:::done
  end

  BS["scripts/bootstrap.py"]:::done
  DEP["scripts/deploy.py (fabric-cicd + staging de wheel)"]:::done

  subgraph CP["Plano de control — ws_dataplatform_dev / ws_analytics_dev"]
    CAP["Fabric trial FTL64 (portal, única vez)"]:::manual
    WS["Workspace + carpetas (bronze/silver/gold/ops · ml/ops)"]:::done
    LH["lh_bronze · lh_silver · lh_gold · lh_analytics (con esquemas)"]:::done
    REG["ml/registry: MLExperiment + MLModel 'demand'"]:::done
    PAR["fabric/{profile}/parameter.yml (generado, gitignored)"]:::done
  end

  subgraph IP["Plano de ítems"]
    NB["Notebooks (15 entrypoints minimalistas; 0 def/class)"]:::done
    ENV["Forecast_Environment: Runtime 2.0 + Nixtla + wheel (5 notebooks de analytics)"]:::done
    DPENV["Dataplatform_Environment: Runtime 2.0 + pandas/numpy + wheel (10 notebooks de data-platform)"]:::done
  end

  CAP --> WS
  DP --> BS
  AN --> BS
  WS --> LH
  BS --> WS
  BS --> LH
  BS --> REG
  BS --> PAR
  ITEMS --> DEP
  WHEEL --> DEP
  PAR --> DEP
  DEP --> NB
  DEP --> ENV
  DEP --> DPENV
  ENV --> NB
  DPENV --> NB
  MAN --> NB
  REF --> NB

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

**Rollout en vivo del 2026-12-19 (#191):** el bootstrap fue idempotente para ambos perfiles;
`Dataplatform_Environment` se publicó en modo Full en 413.3 s y `Forecast_Environment` se volvió a
publicar con la wheel actualizada en 531.5 s; se volvieron a publicar las 10 notebooks de
data-platform y las 5 de analytics; los jobs de Fabric `Enable_Bronze_CDF` (import/ejecución en
data-platform) y `Analytics_Smoke` terminaron correctamente.

## 2. Pipeline end-to-end de datos + ML (estado actual)

Cada arista de abajo corresponde a una lectura/escritura real en una notebook o script. Los
colores de estado muestran lo que está en vivo hoy frente a lo que sigue pendiente.

```mermaid
flowchart LR
  TLC["NYC TLC parquet (CloudFront)"]:::done
  MAN["manifest.csv + ingest.json"]:::done

  subgraph DP["ws_dataplatform_dev — medallón"]
    BR["bronze_{service} x4<br/>partición year_month · CDF"]:::done
    SI["silver_trips<br/>canónico · valid_for_count"]:::done
    GO["gold_demand_hourly / daily<br/>gold_features · dims"]:::done
  end

  ING["Ingest_Bronze"]:::done
  BSI["Build_Silver"]:::done
  VSI["Validate_Silver"]:::done
  BGO["Build_Gold"]:::done
  VGO["Validate_Gold"]:::done

  TLC --> MAN --> ING --> BR
  BR --> BSI --> SI
  SI --> VSI
  SI --> BGO --> GO
  GO --> VGO

  subgraph RP["Replay de agosto (#35 · D9/D20) — completo 2026-12-13"]
    PRE["Prepare_Replay<br/>descarga ago, divide por slot de 15 min"]:::done
    RA["Replay_Month (slot | acelerado)<br/>chunk → silver delete+insert → gold MERGE"]:::done
    LED["gold_replay_ledger<br/>(slice_id,service) + lease"]:::done
    RWM["gold_replay_watermark<br/>última hora escrita por servicio"]:::done
    CK["gold_replay_clock<br/>mode=replay · simulated_now"]:::done
    VR["Validate_Replay<br/>replay 2026-07 vs bulk (T4 mes completo opcional)"]:::partial
  end
  BR -. agosto no ingestado en bulk .-> PRE
  PRE --> RA
  SI -. delete+insert .-> RA
  RA --> LED
  RA --> RWM
  RA --> CK
  RA --> GO
  RA -. validado por .-> VR

  subgraph ANWS["ws_analytics_dev — consumidor + pronóstico"]
    SMOKE["Analytics_Smoke → analytics_smoke"]:::done
    VANA["Validate_Analytics"]:::done
    TR["Train_Forecast<br/>AutoMLForecast · 672h · guardas D22<br/>residuales de intervalo + reporte"]:::done
    MODEL["Registro MLflow 'demand' v3 → Production<br/>candidatos v4/v5 retenidos (D22)"]:::done
    BASE["forecast_monitoring_baseline<br/>r0 por serie/versión"]:::done
    IR["forecast_interval_residuals<br/>+ interval_report (v3)"]:::done
    SV["Serve_Forecast (cada hora)<br/>H=f+3h · lease · 675→672 · origin_bootstrap_v1"]:::done
    PRED["gold_predictions (lh_analytics)"]:::done
    MON["Monitor_Forecast<br/>R_k 24h · δ=20% · N=3 · DM + cooldown 7d"]:::done
    GMON["gold_monitoring + retrain_requested (persistido)"]:::done
    DISP["Despacho de reentrenamiento → pipeline challenger"]:::pending
  end
  GO --> SMOKE --> VANA
  GO --> TR --> MODEL --> SV
  TR --> BASE
  TR --> IR --> SV
  GO --> SV --> PRED
  PRED --> MON
  GO --> MON
  BASE --> MON
  MON --> GMON --> DISP

  SC["Shortcut de OneLake<br/>lh_gold.dbo.gold_predictions"]:::done
  SCH["schedule_forecast.py<br/>cada hora · Eastern Standard Time"]:::done
  DASH["Dashboard Streamlit<br/>en vivo en Render (#87/#194/#195)"]:::done
  EVAL["evaluate_intervals.py<br/>cobertura / pinball"]:::partial

  PRED --> SC
  SCH --> SV
  PRED --> DASH
  SC --> EVAL
  GO --> EVAL

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

## 3. Qué hace hoy cada etapa (verificado en código)

**Notebooks y biblioteca compartida (2026-12-18/19, #191).**

Las 15 notebooks de Fabric son entrypoints minimalistas: parámetros, imports, configuración y
llamadas de nivel superior. La lógica reutilizable de validación, calendario/DST, ingest, silver,
gold, replay, maintenance, CDF, serving y analytics vive en `src/fabric_forecast/` (incluidos
`validation`, `timegrid`, `ingest*`, `silver*`, `quality`, `cdf*`, `maintenance*`, `gold_*`,
`replay*`, `serving_store`, `analytics_checks` y `orchestration`). Los módulos
`scripts/*_helpers.py` y `scripts/replay*.py` son shims de compatibilidad que reexportan las
implementaciones compartidas. `scripts/check_conventions.py` rechaza cualquier `def`, `async def`
o `class` dentro de una notebook; el árbol actual tiene cero declaraciones de ese tipo.

**Data platform — ruta bulk (2019-02 → 2026-07), en vivo.**

- `Ingest_Bronze` lee `manifest.csv` + `ingest.json` de `lh_bronze/Files/_config`, descarga cada
  mes desde CloudFront, valida tamaño/etag y escribe una tabla `bronze_<service>` por canal
  (particionada por `year_month`) más los metadatos técnicos; habilita CDF y registra
  `bronze_ingest_log` y `Files/_ingest_log/*`.
- `Build_Silver` lee `lh_bronze.dbo.bronze_<service>` y escribe el `silver_trips` canónico
  (particionado por `service, year_month`), con `valid_for_count` (`0 < duration ≤ 7200 s`) y
  `rejection_reasons`.
- `Validate_Silver` verifica esquema, conteos bronze↔silver, validez, distribución de motivos,
  tasa de nulos de zona, duplicados y la fórmula de total de pasajeros de fhvhv.
- `Build_Gold` lee `silver_trips` + `conf/reference/*.csv` y escribe `gold_code_lookup`,
  `gold_taxi_zone`, `gold_demand_hourly`, `gold_demand_daily` y `gold_features` (overwrite
  completo). `Validate_Gold` verifica dimensiones vs CSV, reconciliación horaria↔silver,
  coherencia total/diaria, manejo de DST y fuga de features.

**Replay de agosto — completo (2026-12-13).**

- `Prepare_Replay` descarga los cuatro archivos mensuales de agosto y escribe chunks por slot en
  `Files/_replay/<service>/slice_label=...`.
- `Replay_Month` (renombrada desde `Replay_August`, #71) ejecuta una ruta de datos por
  `(service, slot)`: lee el chunk, hace delete+insert del rango canónico en silver y luego MERGE
  de las horas recién finalizadas (`h` finaliza en `h + 1 h + D_max`) en `gold_demand_hourly`.
  Persiste `gold_replay_ledger` (`pending|running|done|failed|missing|quarantined`, tope de
  reintentos 3, lease mediante una fila `running`), `gold_replay_watermark` (última hora escrita
  por servicio) y `gold_replay_clock` (`mode=replay`, slot simulado). El pase acelerado completó
  11,952/11,952 con `failed=0`; el watermark final de serving es origin `2026-09-01 02:00` local
  (`2026-09-01 06:00Z`) / `data_through 2026-08-31 23:00` local (`2026-09-01 03:00Z`).
- `Validate_Replay` compara un mes de tablas de replay contra las tablas bulk con `exceptAll` en
  ambos sentidos (gold) y agregados por servicio (silver); el T4 de julio es exacto para
  yellow/fhv/fhvhv y el desvío cross-month de green se corrigió en #72. El T4 de mes completo
  para los cuatro servicios sigue siendo una corrida larga opcional.

**Analytics — pronóstico, serving y monitoreo.**

- `Analytics_Smoke` lee `gold_features` + `gold_demand_hourly` cross-workspace (referencia en
  cuatro partes, sin copia) y escribe `analytics_smoke`; `Validate_Analytics` lo compara contra
  gold en vivo. `Analytics_Smoke` se volvió a ejecutar correctamente contra el rollout del
  2026-12-19.
- `Train_Forecast` arma la serie UTC del modelo, ajusta `AutoMLForecast` por esquema
  (`A_full`, `B_postcovid`) sobre `lgb/xgb/cat/enet`, selecciona en `val` por MASE/WAPE, reajusta
  el ganador sobre `train + val`, registra `demand` y (al promover) escribe
  `forecast_calibration`. Escribe `forecast_monitoring_baseline`, los residuales rolling-origin
  `forecast_interval_residuals` y `_train_log/interval_report.json`, y el `summary.json` en
  `Files/_train_log/` (registrando `interval_method`). El walk-forward de agosto + guardas D22 se
  ejecutó con ventana completa el 2026-12-15 (candidato v4 retenido) y el 2026-12-16 (candidato
  v5 retenido; el campeón sigue siendo `demand` v3, 672 h).
- `Serve_Forecast` deriva `H = f + (D_max + 1)` desde la última hora finalizada, resuelve el reloj
  de replay, toma un lease en `forecast_watermark`, actualiza el campeón, predice `raw_steps` y
  conserva el último `product_horizon`, reconcilia cross-sectional + temporal, aplica
  `origin_bootstrap_v1` del resumen de entrenamiento con los residuales de la versión servida,
  valida el esquema y escribe `gold_predictions` (delete+insert por origin, particionado por
  fecha/hora local). Está programado cada hora y en vivo en origin `2026-09-01 06:00`.
- `Monitor_Forecast` lee `gold_demand_hourly` + `gold_predictions` (último origin por hora) + la
  línea base, calcula `R_k` en ventanas de 24 h, aplica `δ=20%`, `N=3` y escribe `gold_monitoring`
  (32 ventanas para serving v3, schedule horario `ae2f96e6`); `retrain_requested` queda
  persistido pero el despacho del challenger no está cableado.
- La tabla `gold_predictions` se expone en `lh_gold` mediante un shortcut de OneLake; el
  dashboard Streamlit (en vivo en <https://fabric-forecast-dashboard.onrender.com>; #87,
  redesplegado por la ejecución de workflow `50434473959` tras el fix de imagen #194/#195;
  `/_stcore/health` respondió HTTP 200 el 2026-12-19) y `scripts/evaluate_intervals.py` la leen
  por el endpoint SQL.

## 4. Qué falta para terminarlo

El replay, la evaluación de agosto, el monitoreo, los intervalos origin-bootstrap, el hosting del
dashboard en Render, el rollout de notebooks minimalistas con wheel compartida (#191, 2026-12-19)
y el fix de imagen de Render (#194/#195, 2026-12-19) están en vivo. Lo que queda es integración y
el cierre del trial.

```mermaid
flowchart LR
  D["Despacho de reentrenamiento → pipeline challenger"]:::pending
  T4["T4 opcional de mes completo<br/>para los cuatro servicios (D20)"]:::partial
  TUNE["Seguimiento de calibración de intervalos<br/>(yellow day/week sobre-cubre)"]:::partial
  CLOSE["Cierre: export programado + drill de reproducibilidad<br/>+ medición de huella en OneLake"]:::pending
  FREEZE["Freeze 2027-01-20 · vencimiento del trial ~2027-01-25"]:::manual

  D --> CLOSE
  T4 -.-> CLOSE
  TUNE -.-> CLOSE
  CLOSE --> FREEZE

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

| # | Ítem pendiente | Evidencia en código | Bloqueado por |
|---|---|---|---|
| 1 | Despacho de reentrenamiento al pipeline challenger | `retrain_requested` persistido por `Monitor_Forecast` | decisión abierta |
| 2 | Cierre: export programado + drill de reproducibilidad + medición de OneLake | `scripts/destroy.py` + `bootstrap.py` + `deploy.py` | decisión/tiempo |
| 3 | T4 opcional de mes completo para los cuatro servicios | `Validate_Replay` | corrida larga opcional |
| 4 | Seguimiento de calibración de intervalos | `docs/interval-calibration.md` | opcional (yellow day/week sobre-cubre) |
| 5 | Solapamiento de schedulers / verificación Phase-0 | lease en `src/fabric_forecast/replay.py`, cadencia en `conf` | decisión abierta |

Ya hechos y fuera de esta lista: el medallón de tres lakehouses, el consumidor de analytics, el
replay de agosto (11,952/11,952), el reentrenamiento de 672 horas y el serving en vivo
(`demand` v3), la evaluación de agosto y la promoción protegida, el schedule horario de
`Monitor_Forecast`, los intervalos origin-bootstrap (`origin_bootstrap_v1`, 2026-12-16), el
dashboard de Render en vivo (<https://fabric-forecast-dashboard.onrender.com>), el tooling de
status/destroy/versions, la matriz CI de Python 3.12/3.13 y la validación Ubuntu del justfile, las
puertas de seguridad de GitHub aplicadas (secret scanning, push protection, alertas y
actualizaciones de seguridad de Dependabot, y el ruleset que exige `Lint, type-check and test`
más `Secret scan`, verificado el 2026-12-18), el refactor de notebooks minimalistas con wheel
compartida y sus rollouts (#191, 2026-12-18/19), y el fix de imagen de Render con su deploy
gateado por CI (#194/#195, 2026-12-19). El workflow de deploy de Render está gateado por CI y
activo.

## 5. Cómo se derivó este diagrama (referencias de código)

| Sección | Leído desde |
|---|---|
| Plano de control / despliegue | `scripts/bootstrap.py`, `scripts/deploy.py`, `scripts/check_conventions.py`, `scripts/ml_registry.py`, `conf/*.toml` |
| Lógica compartida de notebooks (#191) | `src/fabric_forecast/{validation,timegrid,ingest*,silver*,quality,cdf*,maintenance*,gold_*,replay*,serving_store,analytics_checks,orchestration}.py`; todas las `fabric/**/notebook-content.py` son entrypoints minimalistas |
| Bronze / Silver / Gold | `fabric/dataplatform/{bronze,silver,gold,ops}/**/notebook-content.py` + `src/fabric_forecast/{ingest*,silver*,gold*,quality,cdf*,maintenance*}.py` |
| Replay | `fabric/dataplatform/ops/{Prepare_Replay,Replay_Month,Validate_Replay}.Notebook/notebook-content.py` + `src/fabric_forecast/replay*.py`; `scripts/replay*.py` son shims |
| Núcleo de pronóstico | `src/fabric_forecast/{config,horizon,series,tune,train,select,reconcile,schema,job,watermark,monitoring,intervals}.py` |
| Train / Serve / Monitor / chequeos de analytics | `fabric/analytics/**/notebook-content.py` + `src/fabric_forecast/{serving_store,analytics_checks,orchestration}.py` |
| Scheduling | `scripts/schedule_forecast.py` |
| Consumo | `scripts/dashboard.py`, `scripts/evaluate_intervals.py`, `app/streamlit_app.py` |
| Environment | `fabric/analytics/ml/Forecast_Environment.Environment/{Setting/Sparkcompute.yml,Libraries/PublicLibraries/environment.yml}`, `fabric/dataplatform/ops/Dataplatform_Environment.Environment/{Setting/Sparkcompute.yml,Libraries/PublicLibraries/environment.yml}` |
| Ops | `scripts/status.py`, `scripts/destroy.py`, `justfile` |
