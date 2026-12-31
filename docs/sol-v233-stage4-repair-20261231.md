# V2.3.3 phase 4 repair — 2026-12-31 (Asia/Taipei)
**NO-GO / isolated candidate only.** Production main b70f0dc50565f16c229ea6e64b192a5b203250e7; audited
data-live cdb4430f81548c6d31ae8f9101041cbe7ec9d5bb; candidate parent
d9f73f05f3956b03ac85de9b2e66dc24098c3c37. No production refs or schedules changed.
No Yahoo live requests, Crypto requests, paid resources, API keys, or strategy changes.
 
## Actual evidence vs repair
- Official TW closing data from 12/24, 28, 29, 30 and 31: verified recorded source receipts (HTTP 200).
  12/24 extra source receipts include TWSE and TPEx. The official July TAIEX historical series
  corroborates the 2026-07-10 exchange closure; calendar corrected.
- Compare legacy 12/24 price seam to official raw OHLC: 1,951/1,951 cent-level OHLC matches,
  but only 86/1,951 exact volume matches. Five actual sessions: 1,851; 1,840 unchanged reference-price chain;
  1,822 also have >=220 contiguous valid legacy daily bars (strict OHLCV validation).
  Missing sessions: 100; changed/unknown previous reference: 10; changed/unknown next reference: 1.
  Raw and legacy series stored separately; no adjustment-factor provenance or reconciled volume basis,
  no synthesized prices or signal eligibility. Current official 12/31 raw-only intake is parity PASS
  (SQLite quick_check ok, generation/shards verified), 1,874 stocks >=4 contiguous raw sessions,
  0 >=25/52/220 and zero eligible signals.
- Historical hourly replay from the audited data-live shards, as of 23:21 Taipei (not a new live run):
  TW: 218,333 original rows, 206,998 clean, 11,335 quarantined/rejected, 1,219 nonempty series,
  1,013 >=52 contiguous bars, zero expected-close fresh. 326 official daily-close conflicts.
  US: 562,187 original rows, 516,715 clean, 45,472 rejected, 3,136 nonempty series,
  471 >=52 contiguous bars, 368 boundary fresh at that historical cutoff, only 2 both fresh and >=52.
  Each input is accounted for and retained with rejection evidence in separate SQLite archives.
  Reconcile only redundant closing quotes matching the final real interval; never retime or infer real bars.
  Conflicting or nonzero close-time observations, invalid geometry, duplicate conflicts quarantine sessions.
  No new US market or hourly source verified.
- Existing live pipeline consumers normalize cached/fetched hourly data and expose the contiguous tail;
  original observations retained privately, cache repair does not refresh its timestamp. Strict series
  validation blocks duplicate/invalid/unclosed bars from scan counts. Yahoo denial circuit stops requests
  on 403/429/451 within each process; this is not permission to start Yahoo again.
- Independent offline replay CLI supports tw/us/all; this is **not** three production ingestion workflows.
  The raw TW1D candidate pipeline remains independent of Yahoo. Three authorized live pipelines and
  cross-run production-equivalent publication still need end-to-end acceptance.
- The release evaluator fails closed on unknown/missing checks; raw or archived evidence alone cannot
  authorize GO. Current release: all three lanes blocked; mobile visual and AG coordination not verified.
 
## Tests and rollback
82 local regression tests ran: 80 pass, 2 skipped. 7 additional external knowledge-planet-dependent
tests excluded (unchanged unrelated integration). Actual entry JS route tests on real equity snapshot
PASS with zero Crypto requests, legacy Crypto hash/query fallback works. Local prior isolated publish and
rollback tests PASS; three real lane publish/rollback gates not satisfied. No browser executable to verify
mobile larger typography. Unit mocks are not live source evidence. The candidate branch has no automatic
production-release workflow. Revert this isolated commit or reset a *local disposable* worktree to its
parent; production was never changed. Do not force-push, do not revert production or other agents' work.
 
Evidence JSON files are in this directory. Raw source receipts and SQLite archives are kept private.
