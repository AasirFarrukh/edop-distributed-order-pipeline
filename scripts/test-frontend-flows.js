/**
 * scripts/test-frontend-flows.js
 *
 * End-to-end smoke test for every backend endpoint the EDOP frontend depends on.
 * Tests mirror the exact HTTP calls made by the frontend pages so a full pass
 * confirms the backend is wired up correctly before opening a browser.
 *
 * Run with: node scripts/test-frontend-flows.js
 *
 * Prerequisites: all services must be running (see CLAUDE.md for startup commands).
 * Uses only Node.js built-in modules — no npm install required.
 */

'use strict';

const http = require('http');

// ─── HTTP helper ─────────────────────────────────────────────────────────────

/**
 * Makes an HTTP request and resolves with { status, body }.
 * Never rejects — network errors resolve as { status: 0, body: errMessage }.
 *
 * @param {http.RequestOptions} options
 * @param {Object|null} [body]
 * @returns {Promise<{ status: number, body: any }>}
 */
function request(options, body = null) {
  return new Promise((resolve) => {
    const req = http.request(options, (res) => {
      let data = '';
      res.on('data', (chunk) => { data += chunk; });
      res.on('end', () => {
        try {
          resolve({ status: res.statusCode, body: JSON.parse(data) });
        } catch {
          resolve({ status: res.statusCode, body: data });
        }
      });
    });
    req.on('error', (err) => resolve({ status: 0, body: err.message }));
    if (body) req.write(JSON.stringify(body));
    req.end();
  });
}

/**
 * Resolves after the given number of milliseconds.
 *
 * @param {number} ms
 * @returns {Promise<void>}
 */
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ─── Result tracking ─────────────────────────────────────────────────────────

const results   = [];   // { name: string, passed: boolean, note: string }
const PASS      = true;
const FAIL      = false;

/**
 * Records a test result and prints a coloured line.
 *
 * @param {boolean} passed
 * @param {string}  name
 * @param {string}  note
 */
function record(passed, name, note) {
  results.push({ name, passed, note });
  const icon = passed ? '✅ PASS' : '❌ FAIL';
  console.log(`${icon} — ${name}: ${note}`);
}

// ─── Main ─────────────────────────────────────────────────────────────────────

async function main() {
  console.log('');
  console.log('════════════════════════════════════════════════════════');
  console.log('  EDOP Frontend Flow Tests');
  console.log('════════════════════════════════════════════════════════');
  console.log('');

  let guest1Token  = null;
  let adminToken   = null;
  let orderId      = null;
  let failOrderId  = null;
  let baseInventory = [];   // snapshot from TEST 2

  // ── TEST 1 — Auth tokens ──────────────────────────────────────────────────
  {
    const name = 'Test 1 Auth Tokens';

    const [g1, adm] = await Promise.all([
      request(
        {
          hostname: 'localhost', port: 3100, path: '/api/auth/token', method: 'POST',
          headers: { 'Content-Type': 'application/json' },
        },
        { userId: 'guest1' },
      ),
      request(
        {
          hostname: 'localhost', port: 3100, path: '/api/auth/token', method: 'POST',
          headers: { 'Content-Type': 'application/json' },
        },
        { userId: 'admin' },
      ),
    ]);

    const passed = g1.status === 200 && typeof g1.body.token === 'string'
                && adm.status === 200 && typeof adm.body.token === 'string';

    if (passed) {
      guest1Token = g1.body.token;
      adminToken  = adm.body.token;
    }

    record(
      passed, name,
      passed
        ? 'guest1 and admin tokens received'
        : `guest1 → ${g1.status}, admin → ${adm.status} (expected 200 with token)`,
    );
  }

  // ── TEST 2 — Inventory (public, no auth) ──────────────────────────────────
  {
    const name = 'Test 2 Inventory (public)';

    const res = await request({
      hostname: 'localhost', port: 3100, path: '/api/inventory', method: 'GET',
    });

    const passed = res.status === 200 && Array.isArray(res.body) && res.body.length === 5;

    if (passed) baseInventory = res.body;

    record(
      passed, name,
      passed
        ? `${res.body.length} products returned`
        : `status ${res.status}, length ${Array.isArray(res.body) ? res.body.length : 'n/a'} (expected 200, 5 items)`,
    );
  }

  // ── TEST 3 — Create order (qty 1 → should FULFILL) ───────────────────────
  {
    const name = 'Test 3 Create Order (qty 1)';

    if (!guest1Token) {
      record(FAIL, name, 'skipped — no guest1 token from Test 1');
    } else {
      const res = await request(
        {
          hostname: 'localhost', port: 3100, path: '/api/orders', method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${guest1Token}`,
          },
        },
        { userId: 'guest1', productId: 'PROD-001', productName: 'Laptop', quantity: 1, unitPrice: 999.99 },
      );

      const passed = res.status === 201 && typeof res.body.id === 'string';
      if (passed) orderId = res.body.id;

      record(
        passed, name,
        passed
          ? `order created, id = ${res.body.id}`
          : `status ${res.status}, body = ${JSON.stringify(res.body)} (expected 201 with id)`,
      );
    }
  }

  // ── TEST 4 — Wait then poll for FULFILLED status ──────────────────────────
  {
    const name = 'Test 4 Order FULFILLED after Kafka chain';

    if (!orderId) {
      record(FAIL, name, 'skipped — no orderId from Test 3');
    } else {
      console.log('  ⏳ Waiting 10 s for order processing...');
      await sleep(10000);

      const res = await request({
        hostname: 'localhost', port: 3100, path: `/api/orders/${orderId}`, method: 'GET',
        headers: { Authorization: `Bearer ${guest1Token}` },
      });

      const actualStatus = res.body?.status ?? 'unknown';
      const passed = res.status === 200 && actualStatus === 'FULFILLED';

      record(
        passed, name,
        passed
          ? `status = FULFILLED ✓`
          : `status ${res.status}, order status = "${actualStatus}" (expected FULFILLED)`,
      );
    }
  }

  // ── TEST 5 — Guest1 order history ─────────────────────────────────────────
  {
    const name = 'Test 5 Guest1 Order History';

    if (!guest1Token || !orderId) {
      record(FAIL, name, 'skipped — missing token or orderId from earlier tests');
    } else {
      const res = await request({
        hostname: 'localhost', port: 3100, path: '/api/orders', method: 'GET',
        headers: { Authorization: `Bearer ${guest1Token}` },
      });

      const passed = res.status === 200
                  && Array.isArray(res.body)
                  && res.body.some((o) => o.id === orderId);

      record(
        passed, name,
        passed
          ? `${res.body.length} order(s) found, contains orderId ✓`
          : `status ${res.status}, ${Array.isArray(res.body) ? res.body.length : 'n/a'} orders, orderId found: ${Array.isArray(res.body) && res.body.some((o) => o.id === orderId)}`,
      );
    }
  }

  // ── TEST 6 — Admin sees ALL orders ────────────────────────────────────────
  {
    const name = 'Test 6 Admin Order Visibility';

    if (!adminToken) {
      record(FAIL, name, 'skipped — no admin token from Test 1');
    } else {
      const res = await request({
        hostname: 'localhost', port: 3100, path: '/api/orders', method: 'GET',
        headers: { Authorization: `Bearer ${adminToken}` },
      });

      const hasGuest1 = Array.isArray(res.body) && res.body.some((o) => o.user_id === 'guest1');
      const passed    = res.status === 200 && Array.isArray(res.body) && res.body.length >= 1 && hasGuest1;

      record(
        passed, name,
        passed
          ? `${res.body.length} order(s) visible to admin, guest1 order found ✓`
          : `status ${res.status}, ${Array.isArray(res.body) ? res.body.length : 'n/a'} orders, guest1 found: ${hasGuest1}`,
      );
    }
  }

  // ── TEST 7 — Elasticsearch search ────────────────────────────────────────
  {
    const name = 'Test 7 Elasticsearch Search';

    console.log('  ⏳ Waiting 3 s for Elasticsearch indexing...');
    await sleep(3000);

    const res = await request({
      hostname: 'localhost', port: 3100, path: '/api/search?q=Laptop', method: 'GET',
    });

    const passed = res.status === 200 && Array.isArray(res.body?.results);

    record(
      passed, name,
      passed
        ? `${res.body.results.length} result(s) for "Laptop", total = ${res.body.total}`
        : `status ${res.status}, results type = ${typeof res.body?.results} (expected 200 with results array)`,
    );
  }

  // ── TEST 8 — Create failing order (qty 3 → should FAIL + rollback) ────────
  {
    const name = 'Test 8 Create Failing Order (qty 3)';

    if (!guest1Token) {
      record(FAIL, name, 'skipped — no guest1 token from Test 1');
    } else {
      const res = await request(
        {
          hostname: 'localhost', port: 3100, path: '/api/orders', method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${guest1Token}`,
          },
        },
        { userId: 'guest1', productId: 'PROD-002', productName: 'Smartphone', quantity: 3, unitPrice: 699.99 },
      );

      const passed = res.status === 201 && typeof res.body.id === 'string';
      if (passed) failOrderId = res.body.id;

      record(
        passed, name,
        passed
          ? `failing order created, id = ${res.body.id}`
          : `status ${res.status}, body = ${JSON.stringify(res.body)} (expected 201 with id)`,
      );
    }
  }

  // ── TEST 9 — Wait then verify FAILED status ───────────────────────────────
  {
    const name = 'Test 9 Order FAILED after retries + saga rollback';

    if (!failOrderId) {
      record(FAIL, name, 'skipped — no failOrderId from Test 8');
    } else {
      console.log('  ⏳ Waiting 15 s for payment retries and saga rollback...');
      await sleep(15000);

      const res = await request({
        hostname: 'localhost', port: 3100, path: `/api/orders/${failOrderId}`, method: 'GET',
        headers: { Authorization: `Bearer ${guest1Token}` },
      });

      const actualStatus = res.body?.status ?? 'unknown';
      const passed = res.status === 200 && actualStatus === 'FAILED';

      record(
        passed, name,
        passed
          ? `status = FAILED ✓ (saga rollback triggered)`
          : `status ${res.status}, order status = "${actualStatus}" (expected FAILED)`,
      );
    }
  }

  // ── TEST 10 — Verify inventory rollback ───────────────────────────────────
  {
    const name = 'Test 10 Inventory Rollback (PROD-002 stock restored)';

    const res = await request({
      hostname: 'localhost', port: 3100, path: '/api/inventory', method: 'GET',
    });

    if (res.status !== 200 || !Array.isArray(res.body)) {
      record(FAIL, name, `could not fetch inventory, status ${res.status}`);
    } else {
      const before = baseInventory.find((p) => p.product_id === 'PROD-002');
      const after  = res.body.find((p) => p.product_id === 'PROD-002');

      if (!before || !after) {
        record(FAIL, name, 'PROD-002 not found in one or both inventory snapshots');
      } else {
        const passed = after.stock_quantity === before.stock_quantity;
        record(
          passed, name,
          passed
            ? `PROD-002 stock_quantity = ${after.stock_quantity} (unchanged) ✓`
            : `PROD-002 stock before = ${before.stock_quantity}, after = ${after.stock_quantity} (expected equal — rollback may have failed)`,
        );
      }
    }
  }

  // ── TEST 11 — Health endpoints (all 6 services) ───────────────────────────
  {
    const name = 'Test 11 Service Health Endpoints';

    const services = [
      { label: 'order-service',        hostname: 'localhost', port: 3001 },
      { label: 'inventory-service',    hostname: 'localhost', port: 3002 },
      { label: 'payment-service',      hostname: 'localhost', port: 3003 },
      { label: 'notification-service', hostname: 'localhost', port: 3004 },
      { label: 'search-service',       hostname: 'localhost', port: 3005 },
      { label: 'api-gateway',          hostname: 'localhost', port: 3100 },
    ];

    const checks = await Promise.all(
      services.map(async (svc) => {
        const res = await request({ hostname: svc.hostname, port: svc.port, path: '/health', method: 'GET' });
        return { label: svc.label, status: res.status, ok: res.status === 200 };
      }),
    );

    const allOk   = checks.every((c) => c.ok);
    const offline = checks.filter((c) => !c.ok).map((c) => `${c.label}(${c.status})`);

    record(
      allOk, name,
      allOk
        ? 'all 6 services returned 200'
        : `offline: ${offline.join(', ')}`,
    );
  }

  // ── TEST 12 — Rate limit not triggered ────────────────────────────────────
  {
    const name = 'Test 12 Rate Limit Not Triggered (5 rapid requests)';

    const responses = await Promise.all(
      Array.from({ length: 5 }, () =>
        request({ hostname: 'localhost', port: 3100, path: '/api/inventory', method: 'GET' }),
      ),
    );

    const hit429  = responses.filter((r) => r.status === 429);
    const passed  = hit429.length === 0;
    const statuses = responses.map((r) => r.status).join(', ');

    record(
      passed, name,
      passed
        ? `all 5 returned 200 — no rate limit hit ✓`
        : `${hit429.length} request(s) returned 429 — rate limit triggered (statuses: ${statuses})`,
    );
  }

  // ── Summary ───────────────────────────────────────────────────────────────
  const passed  = results.filter((r) => r.passed);
  const failed  = results.filter((r) => !r.passed);

  console.log('');
  console.log('════════════════════════════════════════════════════════');
  console.log(`RESULTS: ${passed.length}/${results.length} passed`);
  if (failed.length > 0) {
    console.log('FAILED TESTS:', failed.map((r) => r.name).join(', '));
  }
  console.log('════════════════════════════════════════════════════════');
  console.log('');
}

main().catch((err) => {
  console.error('Unexpected error in test runner:', err);
  process.exit(1);
});
