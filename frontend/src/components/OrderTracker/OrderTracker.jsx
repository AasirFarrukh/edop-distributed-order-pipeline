/**
 * frontend/src/components/OrderTracker/OrderTracker.jsx
 *
 * Real-time order status tracker. Reads orderId from URL params and polls
 * the Order Service every 3 seconds via useOrderStatus. Shows order details
 * in a 2-column grid card and saga progress in a stepper card below it.
 *
 * Terminal failure states use distinct alert cards:
 *   FAILED    → red alert card (payment could not be processed)
 *   CANCELLED → amber alert card (insufficient stock)
 */
import React from 'react';
import { useParams } from 'react-router-dom';
import useOrderStatus from '../../hooks/useOrderStatus';
import './OrderTracker.css';

/** Ordered saga steps shown in the progress stepper. */
const STEPS = ['RECEIVED', 'VALIDATED', 'PROCESSING', 'FULFILLED'];

/**
 * Returns the 0-based index of `status` within STEPS, or -1 if not found.
 *
 * @param {string} status
 * @returns {number}
 */
function stepIndex(status) {
  return STEPS.indexOf(status);
}

/**
 * OrderTracker component.
 * Displays a loading spinner on first load, then order details + status stepper.
 *
 * @returns {JSX.Element}
 */
function OrderTracker() {
  const { orderId } = useParams();
  const { order, loading, error } = useOrderStatus(orderId);

  if (loading) {
    return (
      <div className="tracker-loading">
        <div className="spinner" />
        <p className="text-muted">Loading order {orderId}…</p>
      </div>
    );
  }

  if (error) {
    return (
      <div className="alert-error" style={{ maxWidth: 760, margin: '0 auto' }}>
        <span className="alert-icon">✕</span>
        {error}
      </div>
    );
  }

  if (!order) return null;

  const isFailed    = order.status === 'FAILED';
  const isCancelled = order.status === 'CANCELLED';
  const isTerminal  = isFailed || isCancelled;
  const current     = stepIndex(order.status);

  return (
    <div className="tracker-page">
      {/* ── Order details card ──────────────────────────────────── */}
      <div className="tracker-card">
        <h1 className="section-title">Order Details</h1>
        <div className="details-grid">
          <div className="detail-item">
            <span className="detail-label">Order ID</span>
            <span className="detail-value mono">{order.id}</span>
          </div>
          <div className="detail-item">
            <span className="detail-label">Product</span>
            <span className="detail-value">{order.product_name}</span>
          </div>
          <div className="detail-item">
            <span className="detail-label">Quantity</span>
            <span className="detail-value">{order.quantity}</span>
          </div>
          <div className="detail-item">
            <span className="detail-label">Unit Price</span>
            <span className="detail-value">${Number(order.unit_price).toFixed(2)}</span>
          </div>
          <div className="detail-item">
            <span className="detail-label">Total Price</span>
            <span className="detail-value detail-total">${Number(order.total_price).toFixed(2)}</span>
          </div>
          <div className="detail-item">
            <span className="detail-label">Last Updated</span>
            <span className="detail-value">{new Date(order.updated_at).toLocaleString()}</span>
          </div>
        </div>
      </div>

      {/* ── Status card ─────────────────────────────────────────── */}
      <div className="tracker-card">
        <div className="stepper-header">
          <h2 className="section-title" style={{ marginBottom: 0 }}>Order Status</h2>
          <span className="live-indicator">● Live</span>
        </div>

        {isTerminal ? (
          isFailed ? (
            <div className="terminal-alert terminal-failed">
              <span className="terminal-icon">✕</span>
              <div>
                <div className="terminal-heading">Payment Failed</div>
                <div className="terminal-desc">Your payment could not be processed. Please contact support.</div>
              </div>
            </div>
          ) : (
            <div className="terminal-alert terminal-cancelled">
              <span className="terminal-icon">✕</span>
              <div>
                <div className="terminal-heading">Order Cancelled</div>
                <div className="terminal-desc">This order was cancelled due to insufficient stock.</div>
              </div>
            </div>
          )
        ) : (
          <div className="stepper">
            {STEPS.map((step, idx) => {
              const completed = current > idx;
              const active    = current === idx;
              return (
                <React.Fragment key={step}>
                  <div className="step">
                    <div className={`step-circle ${completed ? 'completed' : active ? 'active' : 'pending'}`}>
                      {completed ? '✓' : idx + 1}
                    </div>
                    <span className={`step-label ${completed ? 'label-done' : active ? 'label-active' : 'label-pending'}`}>
                      {step}
                    </span>
                  </div>
                  {idx < STEPS.length - 1 && (
                    <div className={`connector ${completed ? 'connector-done' : ''}`} />
                  )}
                </React.Fragment>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}

export default OrderTracker;
