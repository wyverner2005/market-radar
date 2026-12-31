# Consolidated V2.3.3 acceptance — NO-GO

The existing candidate has been extended with a **private** three-lane stage/verify/activate
publisher. Preparation is durable, generation rows are immutable/content-addressed, exports are
verified against the database, and an atomic compare-and-swap moves one lane head only.
US watermarks have separate daily/hourly monotonic checks. An obsolete official TW export
cannot pass as the active candidate head. Archival input can never mark itself live or signal-eligible.

## Actual archived-data acceptance
| Lane | rows | observed max watermark |
|---|---:|---|
| TW1D | 1,948 including TAIEX | 2026-12-31 |
| TW1H | 1,951 legacy symbols | 2026-12-24 13:30 Taipei |
| US | 5,202 legacy symbols | 2026-12-30 daily / 2026-12-30 16:00 NY hourly |

Separate CLI processes ingested each lane, reopened the database, quick-checked it, verified
all 96 manifest shards against SQLite. These are **archival** snapshots; maximum observed bar
is not a coverage/freshness assertion. On actual archived inputs, the older official 12/24
generation, outdated CAS lease and corrupted shard all failed without changing any active head.
The prior published replay contains no invented clean rows. Tests include A–E separate connection
and interruption recovery, US dual-clock regression and archive signal rejection. Actual entry
JS on real snapshot PASS, zero Crypto requests, legacy routes work. The full regression run
84 tests (82 passed, 2 skipped; 7 external knowledge-planet tests excluded). Additional
old-official-head regression and final focused tests also pass. No browser executable, mobile
visual effect not verified.

## Remaining external blockers
- TW1D: prior seam evidence (1,951 exact OHLC, only 86 exact volume; 1,822 contiguous valid
  220-day histories with unchanged reference chain) does not prove adjusted price and volume
  basis. No safe raw-to-adjusted splice. No 220-session official raw input yet.
- TW1H: Fugle free tier requires member login/key, is limited to 60 calls/min for intraday;
  no authorized key obtained and no public display rights verified.
  https://developer.fugle.tw/docs/pricing-version-0.3/
- US: Alpaca Basic requires account authentication and has only IEX live coverage; delayed
  historical SIP availability/market coverage, rights to publish, actual full universe and
  bar semantics would have to be established. No authorized credentials obtained.
  https://docs.alpaca.markets/us/v1.1/docs/about-market-data-api
  https://docs.alpaca.markets/us/docs/market-data-faq
- No new Yahoo requests or restricted data harvesting. No paid service, keys or authorization
  changes. No market universe change. No other app/strategy/cron edits.
- Local private publishing is not a real TW1D/TW1H/US source run or production deployment;
  actual production lane workflow integration, AG coordination and full end-to-end live acceptance
  are not established. main/data-live remain unchanged. Rollback: revert this candidate commit on
  this isolated branch if necessary, or use its parent in a disposable worktree. Never force-push.

Evidence: sol-v233-lane-acceptance-20261231.json. The private SQLite/checkpoint is not committed
to the repository. No live-hold bypass or change to deployment gates.
