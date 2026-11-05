# v9 repair-source override evidence

`build_v9_repair_source_override_evidence.py` is an isolated, fail-closed
evidence builder for the reviewed v9 source substitutions. It does not edit or
import the v8 orchestrator, bootstrap, formal receipt, post-publish
canonicalizer, history repair contract, history files, global HTTP cache, or a
stage root.

## Frozen scope

The CLI accepts only the exact frozen v8 parent inputs:

- plan SHA-256
  `6dfb6fa600e7e774aa721d55a9d6c5d12b7112d6cad9f9e4b9bf77cb51790c28`
- incomplete result SHA-256
  `3e6e4e67bfc7132160b14ed7935282c4cfac2ce42eed1cbb53dab407f99c5c82`
- contract SHA-256
  `b642b982074ee4368fdb0f2c23c171c46dd24a4b54b6daf3c98976aa40aff9c8`
- execution ID
  `428edf2a169ae7ac087f0bef4687a2cf40d82939f5de945565773797fde7cdba`
- result status `incomplete` and `historyIndexStateCommitted=false`

The compiled retry02 policy contains exactly 17 retained half-open gaps and
30,398 minutes:

- BSV: four gaps, OKX spot `BSV-USDT` to Bybit linear `BSVUSDT`
- USTC: one gap, OKX spot `USTC-USDT` to Bybit spot `USTCUSDT`
- 1INCH: five retained internal gaps, Binance spot `1INCHUSDT` to OKX swap
  `1INCH-USDT-SWAP`
- BNT: six retained internal gaps (2021-02-11 onward), Binance spot
  `BNTUSDT` to OKX spot `BNT-USDT`
- ANT: the 2023-03-24 gap, Binance spot `ANTUSDT` to Bybit linear `ANTUSDT`

Every replacement has price factor exactly 1. The manifest derives and binds
the original gap ID, source-piece ID, segment index, and all 112 superseded v8
job IDs. A range that intersects a required event minute is rejected.
Frozen operation unconditionally requires the compiled `DEFAULT_POLICY` and
policy SHA-256
`e94cccf9d70c2e4f3f9701fb837021af70eed01639487a3336134e8b5f563a63`;
a validly rehashed subset or alternate replacement is still rejected. The
frozen graph counts are exactly 17 overrides, 84 artifacts, 45 repair candle
artifacts, 34 boundary artifacts, 30,398 expected minutes, and 112 superseded
original jobs.

Bybit linear identities continue to require a valid `launchTime` no later
than the repaired gap. The sole exception is the exact USTC Bybit spot
identity row (`category=spot`, `symbol=USTCUSDT`, `baseCoin=USTC`,
`quoteCoin=USDT`, `status=Trading`), because the spot schema does not return a
listing timestamp. That exception does not infer a launch time: its summary is
fixed to `launchTimeMs=null` and `launchTimeAvailability=not-returned`, and its
eligibility is instead bound to the independently reviewed identity boundary
`2022-05-29T04:00:00Z`. The verifier reopens and binds the bootstrap discovery
USTC requested start and first source segment, plus the exact rare-symbol
research record and SHA. The repaired gap must lie on or after that boundary.
If the spot payload ever includes `launchTime`, it must still be a valid
positive integer no later than the gap. No other spot or missing-launch-time
identity is accepted.
The USTC spot metadata row must also carry status exactly `Trading`
(case-sensitive). `Closed`, an empty value, alternate casing, or any other
status is rejected before evidence verification.

## Commands and write boundary

Manifest construction and verification are offline:

```powershell
python validation/build_v9_repair_source_override_evidence.py manifest `
  --plan <frozen-v8-api-repair-plan.json> `
  --result <frozen-v8-incomplete-result.json> `
  --output validation/evidence/v9-repair-source-overrides-20260815-retry02.manifest.json

python validation/build_v9_repair_source_override_evidence.py verify `
  --manifest validation/evidence/v9-repair-source-overrides-20260815-retry02.manifest.json `
  --evidence-root validation/evidence/v9-repair-source-overrides-20260815-retry02
```

The only network-capable command requires the literal gate:

```powershell
python validation/build_v9_repair_source_override_evidence.py collect `
  --manifest validation/evidence/v9-repair-source-overrides-20260815-retry02.manifest.json `
  --evidence-root validation/evidence/v9-repair-source-overrides-20260815-retry02 `
  --allow-network
```

The evidence root is rejected if it is inside `validation/staging`,
`validation/market_cache`, `public/data/history`, or
`public-runtime/data/history`. Existing evidence is immutable: exact bytes are
idempotent, different bytes are never overwritten. A partial raw/receipt pair
is rejected and must not be resumed in place.

Every lexical component from the evidence root through `raw/`, `receipts/`,
and each artifact must be a non-reparse path. Symlinks, junctions, and Windows
`FILE_ATTRIBUTE_REPARSE_POINT` entries are rejected; resolved targets must
remain under the lexical evidence root. Directory and file identities are
checked before and after stable reads and atomic publication. Offline verify
also requires the exact closed inventory, so an unbound extra file or
directory fails verification.

Offline verify retains the original evidence-root, `raw/`, and `receipts/`
directory identity chains for the entire command. It also retains every raw
and receipt file identity, SHA-256, and byte length from the first stable open.
Immediately before returning `verified-offline`, all 186 files are stable-opened
again and must match those original identity/hash/length bindings. Renaming a
directory or file and replacing it with a same-name, same-content object is
therefore rejected even though a final name/type inventory alone would match.

The first complete 93-request collection is frozen as retry00 at
`validation/evidence/v9-repair-source-overrides-20260815`; its manifest and
186 raw/receipt files are never overwritten, renamed, deleted, or adopted as
the retry's evidence-present artifacts. The retry manifest records an exact
`supersedesCollectionAttempt` inventory (old manifest path/SHA/bytes, lexical
root, file counts/bytes/tree SHA, and error
`bybit-spot-launch-time-field-unavailable`). Every retry receipt also binds the
new `collectionAttemptId`, preventing an old receipt from being relabelled or
mixed into any retry.

The second complete collection, retry01, is independently frozen at
`validation/evidence/v9-repair-source-overrides-20260815-retry01`. Its
102,932-byte manifest has file SHA-256
`08f5c58c7a864dac4076f4e20fcdbd2d2b50ce57d50ace4aafad1a4268c34d32`
and semantic SHA-256
`3e55a52386a251161e91412e2613b63cc02bbc499ebe13702c41ccce81ac9095`.
All 93 raw bodies and 93 receipts were captured, but report construction
failed the unchanged 1% boundary gate. The closed 186-file tree is 2,031,152
bytes with canonical tree SHA-256
`85786d28c9ef6797d7980ca11eceb4c689bb79bbee25f6dd43558ae58ca62009`;
no report, override contract, or bundle was published. Retry02 binds this
closed audit, the retry00 record embedded in retry01, and three fully
recomputed failed-boundary projections. Their canonical projection SHA-256 is
`dc9a9dac3806e4d1bc04f7c0943a17688163d7c8f404d2b047d6d5afd3b8728b`.
The failed override IDs `ae5a9b...`, `053c63...`, and `761a866...` remain
exported as `FROZEN_REJECTED_OVERRIDE_RULES` and
`FROZEN_FAILED_BOUNDARY_PROJECTIONS`, but are not members of the retry02
policy and none of retry01's raw files can become retry02 evidence-present
artifacts.

## Raw-first evidence and offline replay

The canonical retry02 graph has 84 globally unique URLs and request IDs:

- 5 `identity` requests
- 45 `repair-candles` requests whose URLs and page partition match the future
  v9 job generator
- 17 `boundary-previous` and 17 `boundary-following` one-minute requests

For every HTTP response, the body is fsynced and atomically published under
`raw/` before any JSON or exchange-envelope parsing. A canonical receipt then
binds the requested URL, final URL, HTTP status, content type, body length, and
body SHA-256. Redirects, non-200 statuses, malformed UTF-8/JSON, duplicate JSON
keys, exchange business errors, wrong identities, and malformed OHLC rows are
rejected during report construction.
The media type must be exactly `application/json` (parameters such as a charset
are allowed), and each raw body is hard-capped at 2 MiB during HTTP read,
collection, stable reopening, and pure replay. Bybit candle results must carry
the exact nonmissing request category and result symbol; Bybit identity results
must carry the exact nonmissing category and one exact symbol row.

Offline verification reopens and rehashes every raw body and receipt, reparses
the exchange payload, and reconstructs the complete report. Each repair raw
must independently contain exactly every minute in its URL's half-open range,
with no missing, duplicate, or extra timestamp. The 45 repair artifacts are
therefore usable directly by the v9 planner/executor; they do not need to be
copied into the global market cache.

The two boundary requests compare the replacement and original venue on the
same minute. Open, high, low, and close ratios are recomputed with decimal
arithmetic as `abs(replacement-original)/original`; the maximum must be at most
`0.01`. Adjacent-price inference is not accepted.

## Output contracts

`report.json` is an envelope with exact keys:

```text
schemaVersion, status, reportSha256, report
```

Consumers pass the inner `report` object to the v9 semantic graph validator.
It has exact keys:

```text
schemaVersion, status, collectionAttemptId, manifest, bindings, policy,
identityBoundaries, supersedesCollectionAttempt, artifacts, overrides, counts,
overrideContract, overrideContractSha256
```

The inner `manifest` file reference is compared with the manifest file opened
for the current replay (path, bytes, file SHA, and manifest SHA); it cannot be
borrowed from a different manifest envelope.

Each `report.artifacts[]` item binds:

```text
artifactId, kind, contractSource, source, marketSymbol, canonicalUrl,
httpStatus, rawPath, rawBytes, rawSha256, receiptPath, receiptBytes,
receiptSha256, envelope, normalizedRows, normalizedRowsSha256
```

`override-contract.json` exports the exact inner contract separately. Each
override binds its original owner and jobs, replacement contract, factor,
identity evidence SHA, candidate evidence SHA, decimal boundary evidence, and
empty required-event intersection.

For direct v9 job reuse, `overrideContract.evidencePresentJobs` contains 45
items with exact fields:

```text
evidenceStatus="evidence-present", networkEligible=false,
maximumHttpAttempts=0, overrideId, contractSource, source,
marketSymbol, priceFactor="1", startMs, endInclusiveMs, endExclusiveMs,
canonicalUrl, evidenceArtifact
```

The exact nested `evidenceArtifact` object is:

```text
artifactId, path, sha256, bytes, receiptPath, receiptSha256,
normalizedRows, normalizedRowsSha256
```

The v9 planner should match these records by exact canonical URL, then stable
open and reparse the raw path. A matched job consumes zero HTTP attempts and is
never network eligible.

`bundle.json` is the final immutable inventory. Its inner bundle binds the
manifest, report, exported override contract, every raw/receipt artifact, and
the exact counts. Its semantic `bundleSha256` covers the complete inventory;
each referenced file also has a path, byte length, and file SHA-256.

## Tests

`test_v9_repair_source_override_evidence.py` covers the valid 17-override
graph and malicious policy subset/replacement, URL, duplicate URL, Bybit
category/symbol identity, range, factor, missing row, duplicate row, extra row,
boundary ratio, required-event intersection, raw SHA/size, content type,
normalized-summary reparse, current-manifest binding, redirect, duplicate-key,
lexical escape/reparse, parent swap, unknown inventory entry, TOCTOU, partial
write, cross-verify same-name directory/file replacement, and
missing-network-gate cases. Tests make no network requests; the retry01 audit
test additionally stable-reopens and reparses its frozen local 186-file tree.
The suite also proves that a malformed response is atomically
preserved before parsing and that an orphan raw/receipt pair cannot be resumed.
It additionally replays the frozen 646-byte USTCUSDT spot identity payload and
rejects a wrong boundary, research record/SHA, discovery requested start,
source segment, extra missing-launch-time spot rule, invalid optional launch
time, superseded-artifact adoption, and cross-attempt receipt reuse.
