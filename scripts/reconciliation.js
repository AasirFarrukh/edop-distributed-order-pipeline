/**
 * scripts/reconciliation.js
 *
 * EDOP Daily Data Reconciliation Script.
 *
 * Connects to PostgreSQL and Kafka and runs five independent data-integrity
 * checks against the live EDOP system:
 *
 *   1. Order Status Summary       — pipeline health snapshot by status count.
 *   2. Payment Consistency        — every FULFILLED order has a SUCCESS payment;
 *                                   every FAILED order has a FAILED payment.
 *   3. Inventory Integrity        — stock_quantity + reserved_quantity must always
 *                                   equal the original seeded totals (no stock was
 *                                   created or destroyed outside the saga).
 *   4. Stuck Orders               — orders that have not advanced for > 10 minutes
 *                                   in a non-terminal status indicate a crashed service.
 *   5. Kafka Topic Offsets        — high-watermark message counts for all 7 topics
 *                                   verify the event chain fired correctly.
 *
 * Usage:
 *   node scripts/reconciliation.js
 *
 * Output is printed to stdout AND written to:
 *   scripts/reconciliation-report-YYYY-MM-DD.txt
 *
 * Exit codes:
 *   0 — all 5 checks passed (HEALTHY)
 *   1 — one or more checks failed (DEGRADED)
 */
'use strict';

const { Pool }   = require('pg');
const { Kafka }  = require('kafkajs');
const fs         = require('fs');
const path       = require('path');

// ─── Configuration ────────────────────────────────────────────────────────────

const DB_CONFIG = {
  host:     'localhost',
  port:     5432,
  user:     'postgres',
  password: 'root',
  database: 'edop',
};

const KAFKA_BROKERS = ['localhost:9092'];

/** Original stock totals seeded by migration 002. stock + reserved must equal this. */
const SEED_TOTALS = {
  'PROD-001': 100,
  'PROD-002': 80,
  'PROD-003': 75,
  'PROD-004': 60,
  'PROD-005': 50,
};

/** All seven Kafka topics in the EDOP event chain. */
const KAFKA_TOPICS = [
  'order.created',
  'order.inventory.reserved',
  'order.payment.success',
  'order.payment.failed',
  'order.inventory.rollback',
  'order.fulfilled',
  'order.cancelled',
];

const SEPARATOR = '═'.repeat(56);

// ─── Output buffering ─────────────────────────────────────────────────────────

/** Accumulated lines for the report file. */
const reportLines = [];

/**
 * Prints a line to stdout and appends it to the in-memory report buffer.
 * Call flush() at the end to persist the buffer to disk.
 *
 * @param {string} [line=''] - Text line to print (defaults to blank line).
 * @returns {void}
 */
function print(line = '') {
  console.log(line);
  reportLines.push(line);
}

/**
 * Writes the accumulated report buffer to a date-stamped .txt file under
 * the scripts/ directory. The file name is:
 *   scripts/reconciliation-report-YYYY-MM-DD.txt
 *
 * @returns {void}
 */
function flush() {
  const date     = new Date().toISOString().slice(0, 10); // YYYY-MM-DD
  const filePath = path.join(__dirname, `reconciliation-report-${date}.txt`);
  fs.writeFileSync(filePath, reportLines.join('\n') + '\n', 'utf8');
  console.log(`\nReport written → ${filePath}`);
}

// ─── Result helpers ───────────────────────────────────────────────────────────

/**
 * Prints a PASS result line for a numbered check.
 *
 * @param {number} n           - Check number (1–5).
 * @param {string} name        - Short check name.
 * @param {string} description - One-line summary of what passed.
 * @returns {void}
 */
function pass(n, name, description) {
  print(`✅ PASS — Check ${n} (${name}): ${description}`);
}

/**
 * Prints a FAIL result line for a numbered check, followed by indented detail
 * lines that explain what specifically failed.
 *
 * @param {number}   n           - Check number (1–5).
 * @param {string}   name        - Short check name.
 * @param {string}   description - One-line summary of what failed.
 * @param {string[]} details     - Individual detail lines (printed indented).
 * @returns {void}
 */
function fail(n, name, description, details = []) {
  print(`❌ FAIL — Check ${n} (${name}): ${description}`);
  for (const line of details) {
    print(`   ${line}`);
  }
}

// ─── Check 1 — Order Status Summary ──────────────────────────────────────────

/**
 * Queries the orders table and prints a count-per-status table.
 *
 * A healthy system should show the bulk of orders in FULFILLED status.
 * A large proportion of FAILED or CANCELLED orders indicates payment or
 * inventory issues. A large proportion of RECEIVED / VALIDATED / PROCESSING
 * orders that do not clear over time suggests stuck sagas (see Check 4).
 *
 * This check always passes — it is informational only. The table gives a
 * fast pipeline health snapshot without having to open the database directly.
 *
 * @param {import('pg').Pool} pool - Connected pg Pool.
 * @returns {Promise<boolean>} Always resolves to true.
 */
async function checkOrderStatusSummary(pool) {
  print('');
  print('─── Check 1: Order Status Summary ───────────────────────');

  const { rows } = await pool.query(
    `SELECT status, COUNT(*) AS count
       FROM orders
      GROUP BY status
      ORDER BY status`,
  );

  if (rows.length === 0) {
    pass(1, 'Order Status Summary', 'No orders in the system yet');
    return true;
  }

  // Column widths
  const statusWidth = Math.max(6, ...rows.map(r => r.status.length));
  const header = `  ${'Status'.padEnd(statusWidth)}  Count`;
  const divider = `  ${'─'.repeat(statusWidth)}  ${'─────'}`;

  print(header);
  print(divider);
  for (const row of rows) {
    print(`  ${row.status.padEnd(statusWidth)}  ${String(row.count).padStart(5)}`);
  }

  const total = rows.reduce((sum, r) => sum + Number(r.count), 0);
  print(divider);
  print(`  ${'TOTAL'.padEnd(statusWidth)}  ${String(total).padStart(5)}`);
  print('');

  pass(1, 'Order Status Summary', `${total} total orders across ${rows.length} status(es)`);
  return true;
}

// ─── Check 2 — Payment Consistency ───────────────────────────────────────────

/**
 * Cross-checks order statuses against payment records to verify the saga
 * left the system in a consistent state.
 *
 * Rules enforced:
 *   fulfilled_orders === success_payments
 *     Every FULFILLED order must have exactly one SUCCESS payment.
 *     A mismatch means an order was marked fulfilled without being charged,
 *     or a payment was recorded without the saga completing.
 *
 *   failed_orders === failed_payments
 *     Every FAILED order must have exactly one FAILED payment.
 *     A mismatch means a payment failure was not propagated back to the order,
 *     or vice-versa, leaving the saga in a split-brain state.
 *
 * @param {import('pg').Pool} pool - Connected pg Pool.
 * @returns {Promise<boolean>} true if both counts match, false on any mismatch.
 */
async function checkPaymentConsistency(pool) {
  print('');
  print('─── Check 2: Payment Consistency ────────────────────────');

  const [
    { rows: [{ count: fulfilledOrders }] },
    { rows: [{ count: failedOrders    }] },
    { rows: [{ count: successPayments }] },
    { rows: [{ count: failedPayments  }] },
  ] = await Promise.all([
    pool.query(`SELECT COUNT(*) AS count FROM orders   WHERE status = 'FULFILLED'`),
    pool.query(`SELECT COUNT(*) AS count FROM orders   WHERE status = 'FAILED'`),
    pool.query(`SELECT COUNT(*) AS count FROM payments WHERE status = 'SUCCESS'`),
    pool.query(`SELECT COUNT(*) AS count FROM payments WHERE status = 'FAILED'`),
  ]);

  const fo = Number(fulfilledOrders);
  const sp = Number(successPayments);
  const xo = Number(failedOrders);
  const xp = Number(failedPayments);

  print(`  Fulfilled orders : ${fo}   │   SUCCESS payments : ${sp}`);
  print(`  Failed orders    : ${xo}   │   FAILED  payments : ${xp}`);
  print('');

  const details = [];
  if (fo !== sp) details.push(`Fulfilled orders (${fo}) ≠ SUCCESS payments (${sp}) — delta: ${fo - sp}`);
  if (xo !== xp) details.push(`Failed orders (${xo}) ≠ FAILED payments (${xp}) — delta: ${xo - xp}`);

  if (details.length === 0) {
    pass(2, 'Payment Consistency', 'All order statuses match their payment records');
    return true;
  }

  fail(2, 'Payment Consistency', 'Order and payment counts do not align', details);
  return false;
}

// ─── Check 3 — Inventory Integrity ───────────────────────────────────────────

/**
 * Verifies that stock_quantity + reserved_quantity equals the original seeded
 * total for every tracked product.
 *
 * The EDOP saga only ever MOVES stock between the available pool
 * (stock_quantity) and the reserved pool (reserved_quantity). It never creates
 * or destroys units. Therefore the sum of both columns must always equal the
 * original seeded total for each product.
 *
 * A discrepancy means either:
 *   - A Kafka message was processed twice (double-reservation) without
 *     idempotency protection, creating phantom reservations.
 *   - A rollback decremented reserved_quantity below zero (incorrect math).
 *   - A manual DB modification bypassed the saga.
 *
 * Products not in SEED_TOTALS are skipped (they were added post-seed and have
 * no known baseline to compare against).
 *
 * @param {import('pg').Pool} pool - Connected pg Pool.
 * @returns {Promise<boolean>} true if all products pass, false on any mismatch.
 */
async function checkInventoryIntegrity(pool) {
  print('');
  print('─── Check 3: Inventory Integrity ────────────────────────');

  const { rows } = await pool.query(
    `SELECT product_id,
            stock_quantity,
            reserved_quantity,
            (stock_quantity + reserved_quantity) AS total
       FROM products
      ORDER BY product_id`,
  );

  const colW = 10;
  print(`  ${'Product'.padEnd(10)}  ${'Stock'.padStart(colW)}  ${'Reserved'.padStart(colW)}  ${'Total'.padStart(colW)}  ${'Expected'.padStart(colW)}  Result`);
  print(`  ${'─'.repeat(10)}  ${'─'.repeat(colW)}  ${'─'.repeat(colW)}  ${'─'.repeat(colW)}  ${'─'.repeat(colW)}  ──────`);

  const details = [];

  for (const row of rows) {
    const expected = SEED_TOTALS[row.product_id];
    const total    = Number(row.total);
    const ok       = expected === undefined || total === expected;
    const result   = ok ? '✅' : '❌';
    const exp      = expected !== undefined ? String(expected) : '(unknown)';

    print(
      `  ${row.product_id.padEnd(10)}` +
      `  ${String(row.stock_quantity).padStart(colW)}` +
      `  ${String(row.reserved_quantity).padStart(colW)}` +
      `  ${String(total).padStart(colW)}` +
      `  ${exp.padStart(colW)}` +
      `  ${result}`,
    );

    if (!ok) {
      details.push(`${row.product_id}: total=${total}, expected=${expected} (drift=${total - expected})`);
    }
  }

  print('');

  if (details.length === 0) {
    pass(3, 'Inventory Integrity', 'All product totals match seeded values');
    return true;
  }

  fail(3, 'Inventory Integrity', `${details.length} product(s) have stock drift`, details);
  return false;
}

// ─── Check 4 — Stuck Orders ──────────────────────────────────────────────────

/**
 * Finds orders that have been in a non-terminal status for more than 10 minutes.
 *
 * An order stuck in RECEIVED, VALIDATED, or PROCESSING for > 10 minutes means
 * the Kafka event chain was broken after that status was written to the DB.
 * Possible causes:
 *   - The downstream consumer (Inventory, Payment, or Order saga) crashed.
 *   - The Kafka broker was unreachable when the event was published (message lost).
 *   - A consumer threw an unhandled exception and the offset was committed anyway.
 *
 * Each stuck order is printed with its ID, status, and the number of minutes
 * since its last status transition so the operator can quickly prioritise.
 *
 * @param {import('pg').Pool} pool - Connected pg Pool.
 * @returns {Promise<boolean>} true if no stuck orders found, false otherwise.
 */
async function checkStuckOrders(pool) {
  print('');
  print('─── Check 4: Stuck Orders ───────────────────────────────');

  const { rows } = await pool.query(
    `SELECT id,
            status,
            created_at,
            updated_at,
            EXTRACT(EPOCH FROM (NOW() - updated_at)) / 60 AS minutes_stuck
       FROM orders
      WHERE status IN ('RECEIVED', 'VALIDATED', 'PROCESSING')
        AND updated_at < NOW() - INTERVAL '10 minutes'
      ORDER BY minutes_stuck DESC`,
  );

  if (rows.length === 0) {
    pass(4, 'Stuck Orders', 'No orders stuck in a non-terminal status for > 10 minutes');
    return true;
  }

  const details = rows.map(r =>
    `Order ${r.id}  status=${r.status}  stuck=${Number(r.minutes_stuck).toFixed(1)} min`,
  );

  fail(4, 'Stuck Orders', `${rows.length} order(s) appear stuck`, details);
  return false;
}

// ─── Check 5 — Kafka Topic Offsets ───────────────────────────────────────────

/**
 * Connects a KafkaJS Admin client and reads the high-watermark offset for every
 * partition on each of the 7 EDOP topics. Sums across partitions to give a
 * total message count per topic.
 *
 * The output table lets you verify the event chain fired correctly. For a
 * healthy run of N orders with no failures you would expect:
 *   order.created              = N
 *   order.inventory.reserved   = N   (all reservations succeeded)
 *   order.payment.success      = N   (all payments succeeded, if qty < 3)
 *   order.fulfilled            = N
 *   order.payment.failed       = 0   (no failures)
 *   order.inventory.rollback   = 0
 *   order.cancelled            = 0
 *
 * Non-zero rollback / cancelled counts identify the number of saga failures
 * and can be correlated against Check 2's failed-order count.
 *
 * Note: offsets represent cumulative messages since topic creation, not current
 * unconsumed messages. They only increase — this is useful for auditing volume.
 *
 * @returns {Promise<boolean>} true if Kafka is reachable and offsets were read,
 *   false if the Admin client could not connect.
 */
async function checkKafkaTopicOffsets() {
  print('');
  print('─── Check 5: Kafka Topic Offsets ────────────────────────');

  const kafka = new Kafka({
    clientId: 'edop-reconciliation',
    brokers:  KAFKA_BROKERS,
    logLevel: 0, // NOTHING — suppress all KafkaJS internal logging
  });

  const admin = kafka.admin();

  try {
    await admin.connect();

    // KafkaJS admin.fetchTopicOffsets() takes a single topic name, so we run
    // all 7 calls in parallel and sum partition high-watermarks per topic.
    const results = await Promise.all(
      KAFKA_TOPICS.map(async (topic) => {
        try {
          const partitionOffsets = await admin.fetchTopicOffsets(topic);
          const total = partitionOffsets.reduce(
            (sum, p) => sum + Number(p.high),
            0,
          );
          return { topic, total, ok: true };
        } catch {
          return { topic, total: 0, ok: false };
        }
      }),
    );

    // Print a formatted table
    const topicColW = Math.max(...KAFKA_TOPICS.map(t => t.length));
    print(`  ${'Topic'.padEnd(topicColW)}  Total Messages`);
    print(`  ${'─'.repeat(topicColW)}  ──────────────`);
    for (const r of results) {
      const count = r.ok ? String(r.total).padStart(14) : '   (unavailable)';
      print(`  ${r.topic.padEnd(topicColW)}  ${count}`);
    }
    print('');

    await admin.disconnect();

    const allOk = results.every(r => r.ok);
    if (allOk) {
      pass(5, 'Kafka Topic Offsets', `Offsets read for all ${KAFKA_TOPICS.length} topics`);
    } else {
      const missing = results.filter(r => !r.ok).map(r => r.topic);
      fail(5, 'Kafka Topic Offsets', 'Some topics were unavailable', missing);
    }
    return allOk;
  } catch (err) {
    try { await admin.disconnect(); } catch { /* ignore */ }
    fail(5, 'Kafka Topic Offsets', 'Could not connect to Kafka broker', [
      `Broker: ${KAFKA_BROKERS.join(', ')}`,
      `Error:  ${err.message}`,
    ]);
    return false;
  }
}

// ─── Entry point ──────────────────────────────────────────────────────────────

/**
 * Runs all five reconciliation checks in sequence, prints the header/footer,
 * writes the report to disk, and exits with the appropriate code.
 *
 * Checks run sequentially (not in parallel) so the output table stays readable
 * and a failure in the DB connection does not cascade to all checks at once.
 *
 * @returns {Promise<void>}
 */
async function main() {
  const pool = new Pool(DB_CONFIG);

  print(SEPARATOR);
  print('  EDOP Daily Reconciliation Report');
  print(`  ${new Date().toLocaleString()}`);
  print(SEPARATOR);

  const results = [];

  try {
    results.push(await checkOrderStatusSummary(pool));
    results.push(await checkPaymentConsistency(pool));
    results.push(await checkInventoryIntegrity(pool));
    results.push(await checkStuckOrders(pool));
  } catch (err) {
    print('');
    print(`❌ FATAL — Database error: ${err.message}`);
    print(`   code: ${err.code}`);
    print(`   stack: ${err.stack}`);
    await pool.end();
    flush();
    process.exit(1);
  }

  // Check 5 uses Kafka, not the PG pool — run outside the try/catch above
  results.push(await checkKafkaTopicOffsets());

  await pool.end();

  // ── Summary footer ──────────────────────────────────────────────────────────
  const passed = results.filter(Boolean).length;
  const failed = results.length - passed;
  const healthy = failed === 0;

  print('');
  print(SEPARATOR);
  print('RECONCILIATION SUMMARY');
  print(`Checks Passed: ${passed}/5`);
  print(`Checks Failed: ${failed}/5`);
  print(`Overall Status: ${healthy ? 'HEALTHY ✅' : 'DEGRADED ❌'}`);
  print(SEPARATOR);

  flush();

  process.exit(healthy ? 0 : 1);
}

main();
