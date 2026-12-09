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

## Implementation notes (2026-12-09, verified on Free Edition)

- **Access is a table.** `ops.merchant_access` lists (principal, merchant_id or `*`, can_see_pii). One filter function, `ops.can_see_merchant`, is attached to every silver and gold table. One mask, `ops.mask_personal`, is attached to `payer_name`. Adding or removing a row grants or revokes access, and a principal with no row sees nothing.
- **Principals, not groups.** Free Edition's workspace API creates workspace-local groups, and Unity Catalog cannot grant to them (`PRINCIPAL_DOES_NOT_EXIST`). `is_member` did not report membership in them either. So the table maps individual users and service principals. On a full account, the mapping would name account groups instead.
- **Writers must see everything.** A MERGE run by an identity that the filter hides rows from does not fail. It finds no match for the hidden rows and inserts duplicates. We reproduced this on a scratch table. So the pipeline and job identity is mapped to `*`, and every gold writer first checks `ops.sees_all_merchants()` and refuses to run otherwise.
- **A filter with a subquery still allows MERGE** when the writer sees all rows. This was tested before we relied on it.
- **The change data feed honours the filter.** The reconcile job's incremental reads therefore depend on the writer guard above.
- **Proof.** `mizan isolation-check` queries as two service principals with identical grants: one mapped to a single merchant and one not mapped at all. Any difference between them comes from the filter alone.
