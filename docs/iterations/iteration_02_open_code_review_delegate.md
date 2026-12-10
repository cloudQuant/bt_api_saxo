# Iteration 02 — Alibaba Open Code Review (`open-code-review-delegate`) 100%-Coverage Audit & Atomic Remediation Plan

- **Repository**: `bt_api_saxo` (`SAXO___STK`, `SAXO___FX`)
- **Branch**: `dev` (`main` untouched at `5079c0c`)
- **Baseline Commit**: `51dc232` (post-Iteration 01 `PLAN-02`)
- **Review Mode**: `open-code-review-delegate` (Full-Repository Delegation Mode, 5 Rule Groups, Strict False-Positive Pruning)
- **Review Date**: `2026-12-10`
- **Status**: `COMPLETED`

## 1. Deterministic 100% File Coverage Accounting

Every tracked file in the repository at baseline (`git ls-files`) was inspected line-by-line across all five Alibaba Open Code Review rule groups (Correctness & Boundary Logic; Concurrency, Async & Lifecycle Safety; Storage, Transaction & Resource Hygiene; Security & Trust Boundaries; Performance & Maintainability):

- **`total_files`**: `58` (`15,320` lines at baseline; `60` tracked files after adding this plan and `tests/test_iteration02_ocr.py`)
- **`reviewed_files`**: `58`
- **`skipped_files`**: `0`
- **`coverage_rate`**: `100.0%`

| Domain Group | Files Reviewed | Line Count | Status |
| :--- | :--- | :--- | :--- |
| Root, Build, Docs & Workflows | `.github/workflows/ci.yml`, `.github/workflows/release.yml`, `.gitignore`, `README.md`, `pyproject.toml`, `docs/iterations/iteration_01_bughunter_and_security_audit.md` | 305 | Reviewed (6/6) |
| Package Core, Auth, Env, Errors, Paths & Norm | `src/bt_api_saxo/__init__.py`, `py.typed`, `auth.py`, `environment.py`, `errors.py`, `exchange_data.py`, `normalization.py` | 2,242 | Reviewed (7/7) |
| Feeds, Streaming WS, Manifest, Ports & Rules | `src/bt_api_saxo/feeds/__init__.py`, `request_base.py`, `stock.py`, `fx.py`, `websocket.py`, `manifest.py`, `typed_ports.py`, `symbol_codec.py`, `instrument_rules.py` | 3,686 | Reviewed (9/9) |
| Write Provider, Driver, Paper Ledger & Containers | `src/bt_api_saxo/direct_write_provider.py`, `live_route_driver.py`, `_paper_mixin.py`, `containers/__init__.py`, `_helpers.py`, `accounts.py`, `bars.py`, `orderbooks.py`, `orders.py`, `positions.py`, `symbols.py`, `tickers.py`, `trades.py` | 5,472 | Reviewed (13/13) |
| Test Suites & Golden Fixtures | `tests/__init__.py`, `conftest.py`, 5 baseline `test_*.py` suites, and all 16 `tests/golden/*.json` fixtures | 3,615 | Reviewed (23/23) |

## 2. False-Positive Pruning Ledger (Verified & Discarded)

Per `open-code-review-delegate` Step 4, candidate suggestions were cross-checked against `bt_api_base` 1.x contracts and official Saxo Bank OpenAPI schemas; the following 4 false positives were explicitly discarded:

| Pruned ID | Candidate Suggestion | Verification Reason for Dismissal |
| :--- | :--- | :--- |
| `FP-01` | Serialize `/trade/v2/orders` `Amount` and `OrderPrice` as JSON strings instead of JSON numbers in `format_saxo_number` | **Discarded**: Official Saxo OpenAPI `/trade/v2/orders` schema requires JSON `Number` (`int`/`float`) and rejects JSON strings with `ModelStateInvalid`; internal accounting already uses `Decimal`. |
| `FP-02` | Add `"cancel_all"` to `manifest.py` route capabilities | **Discarded**: Saxo OpenAPI has no blind account-wide `DELETE /trade/v2/orders` endpoint, and comma-separated `OrderIds` halts mid-batch on the first locked/errored order. `BtApi.cancel_all_orders` already cancels verified open orders safely. |
| `FP-03` | Reject `InfoPrice` responses where `PriceInfoDetails.LastTraded == 0.0` | **Discarded**: Official Saxo FX Spot `InfoPrice` payloads always report `LastTraded = 0.0` (`tests/golden/infoprice_fx_depth.json:63`); falling back to `Quote.Mid` is required by Saxo's specification. |
| `FP-04` | Require OAuth `scope` in `build_oauth_authorize_url` | **Discarded**: Official Saxo OAuth 2.0 specification states `scope` is not used by Saxo OpenAPI (`TradeLevel` is managed via `/root/v1/sessions/capabilities`). |

## 3. Confirmed Findings & Atomic Remediation Plan (`OCR-01` .. `OCR-09`)

| ID | Rule Group & Severity | File & Line Evidence | Confirmed Bug / Optimization | Atomic Commit |
| :--- | :--- | :--- | :--- | :--- |
| `OCR-01` | Security & Trust Boundaries / **High** | `feeds/request_base.py:424-428`; `auth.py:194-275`; `exchange_data.py:124-158`; `normalization.py:216-229`; `errors.py:275-305` | Reject ASCII control chars (`< 0x20` or `0x7F`) **before** `.strip()` across auth/path/ExternalReference validators; block expired `access_token` at `_build_headers()` wire boundary; recursively redact `UnifiedError.message`, `original_error`, and `context`. | `648ad85` |
| `OCR-02` | Correctness & Boundary Logic / **High** | `symbol_codec.py`; `normalization.py`; `direct_write_provider.py`; `live_route_driver.py`; `websocket.py` | Enforce `SAXO___STK` vs `SAXO___FX` asset-domain isolation (`is_asset_type_allowed_for_route`, `ensure_symbol_matches_route`) across REST reads, seeding, subscriptions, single/OCO/bracket writes, and WS `quote:`/`depth:`/`orders`/`positions` streams. | `81f30e9` |
| `OCR-03` | Correctness & Write Safety / **High** | `direct_write_provider.py`; `normalization.py` | Reject duplicate active `(account_id, client_order_id)`, block amend/cancel on terminal tracked orders (`FILLED`/`CANCELED`/`REJECTED`/`EXPIRED`), require explicit price on untracked non-Market amends, validate OCO/slave legs against `InstrumentSpec`, and purge COID aliases on LRU eviction. | `c4ea56a` |
| `OCR-04` | Correctness & Boundary Logic / **High** | `_paper_mixin.py` | Implement immediate spread-crossing execution in `_paper_amend_order`, two-stage `stop_trigger_price` -> `price` limit execution for `STOP_LIMIT`, duplicate active `client_order_id` guard, and cancel symbol mismatch rejection. | `bf4048f` |
| `OCR-05` | Lifecycle & Resource Hygiene / **Medium-High** | `live_route_driver.py`; `normalization.py` | Preserve externally injected `feed` on `close()` (`self._owns_feed = feed is None`), bound `self._bars` as a 512-entry `OrderedDict` LRU cache, and compare `LogId`/`fill_id` cursors using `natural_fill_id_key`. | `1fe4911` |
| `OCR-06` | Correctness & Async Surface / **Medium** | `feeds/request_base.py`; `instrument_rules.py` | Enforce fail-closed `make_order` side parsing, reject `bool`-as-`int` across query/pagination/decimals parameters, and add full `.freeze()`-normalized `async_get_*` / `async_make_order` / `async_cancel_order` / `async_query_order` feed methods. | `1e77f85` |
| `OCR-07` | Security / DoS & Container Integrity / **Medium** | `normalization.py`; `containers/tickers.py`; `orders.py`; `symbols.py`; `bars.py`; `feeds/request_base.py` | Bound `to_decimal` string length (`<= 64`) and exponent (`<= 30`) against CPU/memory DoS; prevent cross-symbol/cross-ID container fallback contamination; compute `SaxoBarData.close_time = open_time + horizon_minutes * 60`. | `18857be` |
| `OCR-08` | Concurrency & Streaming WS Hygiene / **Medium** | `websocket.py` | Validate `uint64`/`uint16`/ASCII/non-`bool` bounds in `encode_saxo_ws_frame`; atomically roll back uncommitted `_ref_by_topic`/`_topic_by_ref` entries when `_subscription_sender` raises; purge reset/disabled refs and bound `_quote_state_by_ref` (1,024 LRU). | `6d54761` |
| `OCR-09` | Security / CI Supply-Chain & Golden Coverage / **Low-Medium** | `.github/workflows/release.yml`; `README.md`; `feeds/fx.py`; `exchange_data.py`; `manifest.py`; `containers/bars.py` | Harden `release.yml` with `permissions: contents: read`, `persist-credentials: false`, pre-release `verify` gate, and pure PyPI OIDC Trusted Publishing; align `README.md`/docstrings to official `FX_ASSET_TYPES`; exercise all 16/16 `tests/golden/*.json` fixtures in tests. | `fff4ea6` |

## 4. Verification Summary

- **Plan & Remediation Commit Chain on `dev`**:
  - `78ec576` — `docs(saxo): add Iteration 02 Alibaba Open Code Review 100%-coverage plan (PLAN-OCR-01)`
  - `648ad85` — `OCR-01`
  - `81f30e9` — `OCR-02`
  - `c4ea56a` — `OCR-03`
  - `bf4048f` — `OCR-04`
  - `1fe4911` — `OCR-05`
  - `1e77f85` — `OCR-06`
  - `18857be` — `OCR-07`
  - `6d54761` — `OCR-08`
  - `fff4ea6` — `OCR-09`
- **Static & Runtime Gates**:
  - `ruff check --no-cache src tests`: `All checks passed!` (`0` warnings/errors)
  - `mypy --config-file pyproject.toml src/bt_api_saxo tests`: `Success: no issues found in 37 source files`
  - Full L1+L2 `pytest -W error::ResourceWarning tests/ -q`: `40 passed` (`0` warnings, `0` failures)
  - Pure L1+L0 (without `bt_api_py`) `pytest -W error::ResourceWarning tests/ -q`: `39 passed, 1 skipped` (`0` warnings, `0` failures)
  - Branch hygiene: `main` untouched at `5079c0c`.
