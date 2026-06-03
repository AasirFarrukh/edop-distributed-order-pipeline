/**
 * frontend/src/components/AdminDashboard/AdminDashboard.jsx
 *
 * Admin dashboard with two stat summary cards, a live-refreshing inventory
 * table, and a full-text order search panel. Inventory auto-refreshes every
 * 15 seconds. Rows with fewer than 5 available units are highlighted amber.
 * The search panel queries the Elasticsearch-backed Search Service.
 */
import React, { useState, useEffect, useRef } from 'react';
import { getInventory, searchOrders } from '../../services/api';
import './AdminDashboard.css';

/** Maps a lowercase status key to its badge class and display label. */
const STATUS_MAP = {
  received:   { label: 'RECEIVED',   cls: 'badge-received'   },
  validated:  { label: 'VALIDATED',  cls: 'badge-validated'  },
  processing: { label: 'PROCESSING', cls: 'badge-processing' },
  fulfilled:  { label: 'FULFILLED',  cls: 'badge-fulfilled'  },
  failed:     { label: 'FAILED',     cls: 'badge-failed'     },
  cancelled:  { label: 'CANCELLED',  cls: 'badge-cancelled'  },
};

/**
 * Renders a coloured pill badge for an order status string.
 *
 * @param {{ status: string }} props
 * @returns {JSX.Element}
 */
function StatusBadge({ status = '' }) {
  const key            = status.toLowerCase();
  const { label, cls } = STATUS_MAP[key] || { label: status, cls: '' };
  return <span className={`status-badge ${cls}`}>{label}</span>;
}

/**
 * AdminDashboard component.
 * Stat cards → inventory table → search panel.
 *
 * @returns {JSX.Element}
 */
function AdminDashboard() {
  const [inventory, setInventory]     = useState([]);
  const [invLoading, setInvLoading]   = useState(true);
  const [searchQuery, setSearchQuery] = useState('');
  const [results, setResults]         = useState([]);
  const [searching, setSearching]     = useState(false);
  const [searchError, setSearchError] = useState(null);
  const [searched, setSearched]       = useState(false);
  const intervalRef                   = useRef(null);

  /**
   * Fetches current inventory. Called on mount and every 10 s.
   */
  async function fetchInventory() {
    try {
      const data = await getInventory();
      setInventory(data);
    } catch {
      /* Non-fatal — keep showing stale data */
    } finally {
      setInvLoading(false);
    }
  }

  useEffect(() => {
    fetchInventory();
    intervalRef.current = setInterval(fetchInventory, 15000);
    return () => clearInterval(intervalRef.current);
  }, []);

  /**
   * Executes a fuzzy order search via the Search Service.
   *
   * @param {React.FormEvent} e
   */
  async function handleSearch(e) {
    e.preventDefault();
    if (!searchQuery.trim()) return;
    setSearching(true);
    setSearchError(null);
    setSearched(false);
    try {
      const data = await searchOrders(searchQuery.trim());
      setResults(data);
      setSearched(true);
    } catch (err) {
      setSearchError(err.message || 'Search failed');
    } finally {
      setSearching(false);
    }
  }

  const totalProducts = inventory.length;
  const lowStockCount = inventory.filter(
    p => (p.stock_quantity - p.reserved_quantity) < 5,
  ).length;

  return (
    <div className="admin-page">
      <h1 className="page-title">Admin Dashboard</h1>

      {/* ── Stat cards ──────────────────────────────────── */}
      <div className="stat-cards">
        <div className="stat-card">
          <div className="stat-icon stat-icon-blue">▦</div>
          <div>
            <div className="stat-value">{totalProducts}</div>
            <div className="stat-label">Total Products</div>
          </div>
        </div>
        <div className={`stat-card ${lowStockCount > 0 ? 'stat-card-warn' : 'stat-card-ok'}`}>
          <div className={`stat-icon ${lowStockCount > 0 ? 'stat-icon-warn' : 'stat-icon-ok'}`}>
            {lowStockCount > 0 ? '⚠' : '✓'}
          </div>
          <div>
            <div className={`stat-value ${lowStockCount > 0 ? 'value-warn' : 'value-ok'}`}>
              {lowStockCount}
            </div>
            <div className="stat-label">Low Stock Alerts</div>
          </div>
        </div>
      </div>

      {/* ── Inventory table ─────────────────────────────── */}
      <section className="admin-section">
        <h2 className="section-title">
          Inventory
          <span className="section-meta">auto-refreshes every 15 s</span>
        </h2>
        {invLoading ? (
          <div className="spinner-wrap"><div className="spinner" /></div>
        ) : (
          <table className="data-table">
            <thead>
              <tr>
                <th>Product</th>
                <th>Available</th>
                <th>Reserved</th>
                <th>Total</th>
                <th>Version</th>
              </tr>
            </thead>
            <tbody>
              {inventory.map(p => {
                const available = p.stock_quantity - p.reserved_quantity;
                return (
                  <tr key={p.product_id} className={available < 5 ? 'row-low-stock' : ''}>
                    <td>{p.product_name}</td>
                    <td>{available}</td>
                    <td>{p.reserved_quantity}</td>
                    <td>{p.stock_quantity}</td>
                    <td>{p.version}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
      </section>

      {/* ── Search panel ────────────────────────────────── */}
      <section className="admin-section">
        <h2 className="section-title">Search Orders</h2>
        <form onSubmit={handleSearch} className="search-form">
          <input
            type="text"
            className="search-input"
            value={searchQuery}
            onChange={e => setSearchQuery(e.target.value)}
            placeholder="Search by product name, order ID, or user…"
          />
          <button type="submit" className="btn-primary" disabled={searching}>
            {searching ? 'Searching…' : 'Search'}
          </button>
        </form>

        {searchError && (
          <div className="alert-error">
            <span>✕</span> {searchError}
          </div>
        )}

        {searched && results.length === 0 && (
          <div className="empty-state">No orders found</div>
        )}

        {results.length > 0 && (
          <table className="data-table">
            <thead>
              <tr>
                <th>Order ID</th>
                <th>Product</th>
                <th>Status</th>
                <th>Total Price</th>
              </tr>
            </thead>
            <tbody>
              {results.map((r, i) => (
                <tr key={r.orderId || i}>
                  <td className="mono">{r.orderId}</td>
                  <td>{r.productName}</td>
                  <td><StatusBadge status={r.status} /></td>
                  <td>${Number(r.totalPrice || 0).toFixed(2)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>
    </div>
  );
}

export default AdminDashboard;
