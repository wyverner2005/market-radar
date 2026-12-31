# V2.3.3 release gate — 2026-12-31 23:21 Asia/Taipei

Decision: NO-GO. User authorized deployment after the four gates, not deployment around data-quality gates.

Read-only audit of actual published data-live commit `cdb4430f81548c6d31ae8f9101041cbe7ec9d5bb`.
Candidate stage 2 source: `a0506c0608ea33cae3fd0ccf6927ddf8ca8e767a`.
Production main: `b70f0dc50565f16c229ea6e64b192a5b203250e7`.
No new Yahoo requests, no cryptocurrency work, no new authorization, no production workflow or ref mutation.

- TW1D: candidate official raw 12/31 SQLite ↔ manifest/shards parity PASS; 1,874 stocks with four consecutive raw sessions, zero with 25/52/220; no adjusted history provenance and zero signal-eligible. Existing TW snapshot: 12/24, 1,950 stale daily series, one invalid OHLC series, manifest count 1,948 vs latest 1,951.
- TW1H: expected 12/31 13:30 Taipei close. Existing snapshot has 0 valid/fresh full hourly series; 1,158 invalid (unaligned open), 61 stale, 732 absent. No independently authorized source/run; only TW1D exists in candidate SQLite heads.
- US: expected last daily session 12/30, last closed hourly bar 12/30 16:00 ET at audit time. Existing daily snapshot has 5,196 valid/fresh series, 4,974 with at least 220 contiguous sessions, 2 stale, 4 invalid. Hourly: 1 valid/fresh full series, 3,128 invalid (unaligned open), 7 stale, 2,066 missing. This is published snapshot inspection, not a new US source run.
- Examples of invalid intraday timestamp: a TW closing instant 13:30 or US early-close instant 13:00 recorded as an hourly opening instant. They cannot be silently treated as real closed hourly bars.
- Local isolated actual publish script + restore + HTTP smoke using real equity snapshot subset: PASS, TW scoped change did not overwrite US. No production publication or three live-lane acceptance implied.
- Local source rollback, reverting both candidate commits on detached worktree: tree `9f48ebb1713db6eef5ded2dd4a6aec9394cedec2`, exactly main tree. No remote change.
- Actual entry JS route tests on real equity snapshot: PASS, legacy Crypto route fallback, zero Crypto requests. New audit unit tests: 2 PASS.
- Browser execution still unavailable: Chromium launcher exists but `/usr/lib/chromium/chromium` missing. No actual mobile visual pass claimed.

The audit tool is deliberately read-only and returns exit 2 (NO-GO); no old published snapshot can substitute for actual source verification or independently authorized live hourly/US ingestion.

Example (use current candidate snapshot directory matching SQLite head):
```sh
python -m etl.equity_release_audit --data /path/to/published/data --as-of 2026-12-31T23:21:00+08:00 --candidate-db /path/to/history.sqlite3 --candidate-snapshot /path/to/snapshots/tw1d/current-generation --output /path/to/report.json
```
