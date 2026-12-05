-- Atlas cloud runtime state and atomic billing tick.
-- Additive migration: existing users, balances, transactions, clusters, VMs and NAS rows are preserved.

CREATE TABLE IF NOT EXISTS atlas_runtime_state (
  id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  fleet_powered BOOLEAN NOT NULL DEFAULT TRUE,
  last_billed_at TIMESTAMPTZ NOT NULL DEFAULT (date_trunc('second', clock_timestamp()) - INTERVAL '1 second'),
  last_balance_hash TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO atlas_runtime_state (id, fleet_powered, last_billed_at)
VALUES (1, TRUE, date_trunc('second', clock_timestamp()) - INTERVAL '1 second')
ON CONFLICT (id) DO NOTHING;

-- The row lock serializes callers (the Durable Object alarm and local development).
-- A second invocation in the same second is a no-op, making alarm retries idempotent.
CREATE OR REPLACE FUNCTION atlas_process_billing_tick()
RETURNS JSONB
LANGUAGE plpgsql
AS $atlas$
DECLARE
  v_now TIMESTAMPTZ := date_trunc('second', clock_timestamp());
  v_last_billed_at TIMESTAMPTZ;
  v_was_powered BOOLEAN;
  v_elapsed_seconds INTEGER := 0;
  v_requested_elapsed_seconds INTEGER := 0;
  v_total_kw NUMERIC := 0;
  v_charge_per_second NUMERIC := 0;
  v_unit_charge NUMERIC := 0;
  v_charge_total NUMERIC := 0;
  v_next_powered BOOLEAN := TRUE;
  v_total_balance NUMERIC := 0;
  v_balance_hash_before TEXT;
  v_balance_hash_after TEXT;
  v_previous_hash TEXT;
  v_balance_changed BOOLEAN := FALSE;
  v_account_count INTEGER := 0;
  v_affected_balances JSONB := '[]'::JSONB;
BEGIN
  SELECT fleet_powered, last_billed_at, last_balance_hash
    INTO v_was_powered, v_last_billed_at, v_previous_hash
  FROM atlas_runtime_state
  WHERE id = 1
  FOR UPDATE;

  IF NOT FOUND THEN
    INSERT INTO atlas_runtime_state (id, fleet_powered, last_billed_at)
    VALUES (1, TRUE, v_now - INTERVAL '1 second')
    ON CONFLICT (id) DO NOTHING;

    SELECT fleet_powered, last_billed_at, last_balance_hash
      INTO v_was_powered, v_last_billed_at, v_previous_hash
    FROM atlas_runtime_state
    WHERE id = 1
    FOR UPDATE;
  END IF;

  -- Lock accounts in a stable order so simultaneous transfers/deposits cannot
  -- change the proportional pool while this tick is allocating the bill.
  PERFORM id FROM users ORDER BY id ASC FOR UPDATE;

  SELECT
    COUNT(*)::INTEGER,
    COALESCE(SUM(balance), 0),
    md5(COALESCE(string_agg(id::TEXT || ':' || balance::TEXT, '|' ORDER BY id), ''))
  INTO v_account_count, v_total_balance, v_balance_hash_before
  FROM users;

  v_balance_changed := v_previous_hash IS DISTINCT FROM v_balance_hash_before;

  IF COALESCE(v_was_powered, TRUE) THEN
    -- Catch up the entire powered interval; do not silently cap 15-minute batches.
    v_requested_elapsed_seconds := GREATEST(
      1,
      FLOOR(EXTRACT(EPOCH FROM (v_now - COALESCE(v_last_billed_at, v_now - INTERVAL '1 second')))::INTEGER)
    );
  ELSE
    -- A suspended fleet only attempts one second after a later balance restoration.
    v_requested_elapsed_seconds := 1;
  END IF;
  v_elapsed_seconds := v_requested_elapsed_seconds;

  SELECT COALESCE(SUM(
    (power_match.parts[1])::NUMERIC
    * CASE UPPER(power_match.parts[2])
        WHEN 'GW' THEN 1000000::NUMERIC
        WHEN 'MW' THEN 1000::NUMERIC
        ELSE 1::NUMERIC
      END
    * (0.55::NUMERIC + 0.0045::NUMERIC * GREATEST(0, LEAST(COALESCE(c.load, 0), 100)))
  ), 0)
  INTO v_total_kw
  FROM clusters AS c
  CROSS JOIN LATERAL (
    SELECT regexp_match(
      REPLACE(COALESCE(c.power, ''), ',', ''),
      '([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)\s*(MW|GW|KW)',
      'i'
    ) AS parts
  ) AS power_match
  WHERE power_match.parts IS NOT NULL;

  v_charge_per_second := v_total_kw * 12000::NUMERIC / 3600::NUMERIC;
  v_unit_charge := ROUND(v_charge_per_second, 2);

  -- No-op calls still return the current rate, allowing browsers to estimate
  -- per-second balance movement locally between database settlements.
  IF date_trunc('second', COALESCE(v_last_billed_at, v_now - INTERVAL '1 second')) >= v_now THEN
    UPDATE atlas_runtime_state
    SET last_balance_hash = v_balance_hash_before, updated_at = NOW()
    WHERE id = 1;
    RETURN jsonb_build_object(
      'processed', FALSE,
      'powered', COALESCE(v_was_powered, TRUE),
      'elapsedSeconds', 0,
      'totalKW', v_total_kw::TEXT,
      'chargePerSecond', v_unit_charge::TEXT,
      'chargeTotal', '0',
      'balanceChanged', v_balance_changed,
      'balanceHash', v_balance_hash_before,
      'systemBalance', v_total_balance::TEXT,
      'lastBilledAt', v_last_billed_at,
      'affectedBalances', v_affected_balances,
      'accountCount', v_account_count
    );
  END IF;

  v_charge_total := v_unit_charge * v_elapsed_seconds;

  IF v_charge_total <= 0 THEN
    SELECT md5(COALESCE(string_agg(id::TEXT || ':' || balance::TEXT, '|' ORDER BY id), ''))
      INTO v_balance_hash_after
    FROM users;

    UPDATE atlas_runtime_state
    SET fleet_powered = TRUE,
        last_billed_at = v_now,
        last_balance_hash = v_balance_hash_after,
        updated_at = NOW()
    WHERE id = 1;

    RETURN jsonb_build_object(
      'processed', TRUE,
      'powered', TRUE,
      'elapsedSeconds', v_elapsed_seconds,
      'totalKW', v_total_kw::TEXT,
      'chargePerSecond', v_unit_charge::TEXT,
      'chargeTotal', '0.00',
      'balanceChanged', v_balance_changed,
      'balanceHash', v_balance_hash_after,
      'systemBalance', v_total_balance::TEXT,
      'affectedBalances', v_affected_balances,
      'accountCount', v_account_count
    );
  END IF;

  SELECT COALESCE(SUM(balance), 0)
    INTO v_total_balance
  FROM users
  WHERE balance > 0;

  v_next_powered := TRUE;
  IF v_total_balance < v_charge_total THEN
    -- Charge only the whole seconds the combined positive balances can cover.
    -- The remaining unpaid fraction is not debited; the fleet then suspends.
    v_next_powered := FALSE;
    IF v_unit_charge > 0 AND v_total_balance >= v_unit_charge THEN
      v_elapsed_seconds := LEAST(
        v_requested_elapsed_seconds,
        FLOOR(v_total_balance / v_unit_charge)::INTEGER
      );
    ELSE
      v_elapsed_seconds := 0;
    END IF;
    v_charge_total := v_unit_charge * v_elapsed_seconds;
  END IF;

  IF v_elapsed_seconds = 0 THEN
    SELECT md5(COALESCE(string_agg(id::TEXT || ':' || balance::TEXT, '|' ORDER BY id), ''))
      INTO v_balance_hash_after
    FROM users;

    UPDATE atlas_runtime_state
    SET fleet_powered = FALSE,
        last_billed_at = v_now,
        last_balance_hash = v_balance_hash_after,
        updated_at = NOW()
    WHERE id = 1;

    RETURN jsonb_build_object(
      'processed', TRUE,
      'powered', FALSE,
      'elapsedSeconds', 0,
      'requestedElapsedSeconds', v_requested_elapsed_seconds,
      'totalKW', v_total_kw::TEXT,
      'chargePerSecond', v_unit_charge::TEXT,
      'chargeTotal', '0.00',
      'settledAt', v_now,
      'balanceChanged', v_balance_changed,
      'balanceHash', v_balance_hash_after,
      'systemBalance', v_total_balance::TEXT,
      'affectedBalances', v_affected_balances,
      'accountCount', v_account_count
    );
  END IF;

  -- Largest-remainder allocation: all account debits are computed from the
  -- same pre-debit balance pool and reconcile exactly to the tick's rounded bill.
  -- No JS Number conversion and no accumulated per-user fractional-cent drift.
  WITH positive_accounts AS (
    SELECT id, balance
    FROM users
    WHERE balance > 0
  ),
  pool AS (
    SELECT SUM(balance * 100) AS total_balance_cents
    FROM positive_accounts
  ),
  exact_shares AS (
    SELECT
      p.id,
      p.balance,
      (p.balance * 100) * (v_charge_total * 100) AS exact_cents_numerator,
      pool.total_balance_cents
    FROM positive_accounts AS p
    CROSS JOIN pool
  ),
  base_shares AS (
    SELECT
      id,
      balance,
      TRUNC(exact_cents_numerator / NULLIF(total_balance_cents, 0)) AS base_cents,
      MOD(exact_cents_numerator, NULLIF(total_balance_cents, 0)) AS fractional_remainder
    FROM exact_shares
  ),
  ranked_shares AS (
    SELECT
      id,
      balance,
      base_cents,
      fractional_remainder,
      ROW_NUMBER() OVER (
        ORDER BY fractional_remainder DESC, balance DESC, id ASC
      ) AS position,
      SUM(base_cents) OVER () AS allocated_cents
    FROM base_shares
  ),
  final_debits AS (
    SELECT
      id,
      (base_cents + CASE
        WHEN position <= (v_charge_total * 100 - allocated_cents)
          THEN 1
        ELSE 0
      END) / 100 AS debit
    FROM ranked_shares
  ),
  updated_accounts AS (
    UPDATE users AS u
    SET balance = u.balance - f.debit
    FROM final_debits AS f
    WHERE u.id = f.id
      AND f.debit > 0
    RETURNING u.id, u.balance::TEXT AS balance
  )
  SELECT COALESCE(
    jsonb_agg(jsonb_build_object('id', id, 'balance', balance) ORDER BY id),
    '[]'::JSONB
  )
  INTO v_affected_balances
  FROM updated_accounts;

  SELECT
    COALESCE(SUM(balance), 0),
    md5(COALESCE(string_agg(id::TEXT || ':' || balance::TEXT, '|' ORDER BY id), ''))
  INTO v_total_balance, v_balance_hash_after
  FROM users;

  UPDATE atlas_runtime_state
  SET fleet_powered = v_next_powered,
      last_billed_at = v_now,
      last_balance_hash = v_balance_hash_after,
      updated_at = NOW()
  WHERE id = 1;

  RETURN jsonb_build_object(
    'processed', TRUE,
    'powered', v_next_powered,
    'elapsedSeconds', v_elapsed_seconds,
    'requestedElapsedSeconds', v_requested_elapsed_seconds,
    'totalKW', v_total_kw::TEXT,
    'chargePerSecond', v_unit_charge::TEXT,
    'chargeTotal', v_charge_total::TEXT,
    'settledAt', v_now,
    'balanceChanged', v_balance_changed,
    'balanceHash', v_balance_hash_after,
    'systemBalance', v_total_balance::TEXT,
    'affectedBalances', v_affected_balances,
    'accountCount', v_account_count
  );
END;
$atlas$;
