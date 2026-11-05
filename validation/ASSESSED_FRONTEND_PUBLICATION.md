# Assessed frontend publication

The immutable workbook import remains `src/data/trades-all.json`. The frontend
has no fallback to that raw `not_assessed` bundle: its static Vite dependency is
`src/data/trades-all.assessed.json`, which is intentionally absent until the
full assessment pipeline has passed.

After `assess_full_trade_dataset.py` has produced the candidate and manifest,
run the explicit publisher with the five SHA-256 values from that same release
run:

```powershell
python validation/publish_assessed_trade_dataset.py `
  --expect-source-sha256 <raw-trades-sha256> `
  --expect-index-sha256 <final-history-index-sha256> `
  --expect-plan-sha256 <bootstrap-plan-sha256> `
  --expect-candidate-sha256 <assessed-candidate-byte-sha256> `
  --expect-manifest-sha256 <assessment-manifest-byte-sha256>
```

The publisher verifies the immutable fields and all 4,808 canonical identities,
the exact curated 150 mapping, the candidate/manifest/source/index/plan SHA
chain, complete six-timeframe event counts, assessed scopes, and the absence of
`not_assessed`. It rejects path escapes and symlinks and publishes the assessed
candidate bytes plus its report as a recoverable two-file transaction. Any
failure leaves an existing publication untouched.

`final_delivery_pipeline.py` performs this publish step, independently validates
candidate-versus-publication bytes, and only then runs frontend test/build. A
missing publication therefore lets TypeScript and unit tests run, but a Vite
production build cannot emit a raw-data substitute. The final dist lazy-asset
gate is byte-bound to the published assessed file.
