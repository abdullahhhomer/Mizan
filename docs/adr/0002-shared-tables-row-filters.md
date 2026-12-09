# 2. Shared tables with row filters instead of a catalog per merchant

Status: accepted, 2026-12-09

## Context

There are 50 merchants. Each must only ever see its own rows. The two options are one set of tables with `merchant_id` on every row, or a catalog or schema per merchant.

## Decision

Use shared tables with `merchant_id` on every row. Enforce access with Unity Catalog row filters and column masks, and keep personal data (such as `payer_name`) masked by default.

## Consequences

- One pipeline, one schema to evolve, and cheap onboarding for a new merchant.
- Isolation depends on the filter being correct, so it is tested: automated queries as one merchant's principal must return no other merchant's rows.
- The kernel also partitions by merchant before matching, and a test proves the same invoice number in two merchants never crosses.
- A merchant that needs physical separation for contractual reasons would need its own catalog. That case is out of scope.
