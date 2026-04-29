# Env & secrets checklist (Phase 0)

## Paper trading (no signing / no order submission)

- **Required**
  - None strictly required for credentials.
- **Optional**
  - `POLY_CLOB_HOST` (defaults to `https://clob.polymarket.com`)
  - `POLY_CHAIN_ID` (defaults to `137`)
  - `POLY_SIGNATURE_TYPE` (defaults to `2`)

Paper mode intentionally allows `POLY_PRIVATE_KEY` / `POLY_SAFE_ADDRESS` to be unset.

## Live signing / execution (do not use until enabled)

- **Required**
  - `POLY_PRIVATE_KEY` (64 hex chars; optional `0x` prefix)
  - `POLY_SAFE_ADDRESS` (`0x` + 40 hex chars)
- **Optional**
  - `POLY_CLOB_HOST`
  - `POLY_CHAIN_ID`
  - `POLY_SIGNATURE_TYPE` (`0` EOA, `1` POLY_PROXY, `2` GNOSIS_SAFE)
  - `POLY_BUILDER_CODE` (bytes32 `0x` hex; enables builder attribution)

