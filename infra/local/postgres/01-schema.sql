-- Transactional source tables. Money is NUMERIC, timestamps are timestamptz (UTC).
CREATE SCHEMA source;

CREATE TABLE source.invoices (
    merchant_id             text           NOT NULL,
    invoice_id              text           NOT NULL,
    invoice_number          text           NOT NULL,
    doc_type                text           NOT NULL CHECK (doc_type IN ('invoice', 'credit_note')),
    customer_id             text,
    issue_date              date           NOT NULL,
    currency                char(3)        NOT NULL,
    net_amount              numeric(18, 2) NOT NULL,
    vat_amount              numeric(18, 2) NOT NULL,
    total_amount            numeric(18, 2) NOT NULL CHECK (total_amount > 0),
    original_invoice_id     text,
    original_invoice_number text,
    updated_at              timestamptz    NOT NULL,
    PRIMARY KEY (merchant_id, invoice_id)
);

CREATE TABLE source.payments (
    merchant_id         text           NOT NULL,
    payment_id          text           NOT NULL,
    provider            text           NOT NULL,
    provider_txn_id     text,
    kind                text           NOT NULL CHECK (kind IN ('payment', 'refund', 'chargeback')),
    amount              numeric(18, 2) NOT NULL CHECK (amount > 0),
    fee                 numeric(18, 2) NOT NULL DEFAULT 0,
    currency            char(3)        NOT NULL,
    paid_at             timestamptz    NOT NULL,
    customer_id         text,
    payer_name          text,          -- personal data: masked from analysts downstream
    reference_text      text,
    original_payment_id text,
    updated_at          timestamptz    NOT NULL,
    PRIMARY KEY (merchant_id, payment_id)
);

CREATE TABLE source.decisions (
    merchant_id  text        NOT NULL,
    decision_id  text        NOT NULL,
    action       text        NOT NULL CHECK (action IN ('allocate', 'exclude')),
    payment_id   text        NOT NULL,
    invoice_id   text        NOT NULL,
    amount       numeric(18, 2),
    decided_by   text        NOT NULL,
    decided_at   timestamptz NOT NULL,
    reason       text        NOT NULL DEFAULT '',
    PRIMARY KEY (merchant_id, decision_id)
);

-- Deletes must carry the whole old row so history can be kept downstream.
ALTER TABLE source.invoices  REPLICA IDENTITY FULL;
ALTER TABLE source.payments  REPLICA IDENTITY FULL;
ALTER TABLE source.decisions REPLICA IDENTITY FULL;

-- Created here, by the owner, so the capture user needs no DDL rights.
CREATE PUBLICATION mizan_pub FOR TABLE source.invoices, source.payments, source.decisions;
