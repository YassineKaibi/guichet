-- Schema of guichet: the stock and the orders (D-011, D-054).
-- Roles and grants are not here: WP-07 creates them (D-027).
-- Loading this file again on an existing database changes nothing.

CREATE TABLE IF NOT EXISTS stock (
    total     integer NOT NULL,
    remaining integer NOT NULL,
    CONSTRAINT stock_total_not_negative CHECK (total >= 0),
    -- Last line of defence for INV-1: no transaction can commit a negative stock.
    CONSTRAINT stock_remaining_in_range CHECK (remaining BETWEEN 0 AND total)
);

-- At most one row: a unique index on a constant.
CREATE UNIQUE INDEX IF NOT EXISTS stock_one_row ON stock ((true));

CREATE TABLE IF NOT EXISTS orders (
    -- One order id gives at most one order (INV-2, D-006).
    order_id   uuid        PRIMARY KEY,
    -- Rejected orders are stored too.
    result     text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT orders_result_known CHECK (result IN ('confirmed', 'rejected'))
);
