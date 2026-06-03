/**
 * frontend/src/components/OrderForm/OrderForm.jsx
 *
 * Order placement form. Fetches the live product catalogue on mount to populate
 * the product dropdown. Shows a live order summary that updates as the user
 * changes quantity. On submit: gets an auth token, creates the order, then
 * navigates to the real-time tracking page.
 */
import React, { useState, useEffect } from 'react';
import { useNavigate } from 'react-router-dom';
import { getInventory, getAuthToken, createOrder } from '../../services/api';
import './OrderForm.css';

/**
 * Static price map keyed by product_id.
 * Used as the primary source of truth for unit prices. The inventory API now
 * also returns unit_price (added via migration 003_add_unit_price.sql), so
 * p.unit_price is preferred when present; this map is the fallback so the
 * form always shows a valid price even if the DB column is missing.
 * @type {Record<string, number>}
 */
const PRODUCT_PRICES = {
  'PROD-001': 999.99,  // Laptop
  'PROD-002': 699.99,  // Smartphone
  'PROD-003': 199.99,  // Headphones
  'PROD-004': 149.99,  // Mechanical Keyboard
  'PROD-005': 399.99,  // Monitor
};

/**
 * OrderForm component.
 * Controlled form that drives the auth → createOrder → redirect flow.
 *
 * @returns {JSX.Element}
 */
function OrderForm() {
  const navigate = useNavigate();

  const [inventory, setInventory]   = useState([]);
  const [userId, setUserId]         = useState('');
  const [productId, setProductId]   = useState('');
  const [quantity, setQuantity]     = useState(1);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError]           = useState(null);
  const [invError, setInvError]     = useState(null);

  useEffect(() => {
    getInventory()
      .then(setInventory)
      .catch(() => setInvError('Could not load products. Is the Inventory Service running?'));
  }, []);

  const selectedProduct = inventory.find(p => p.product_id === productId);
  const unitPrice = selectedProduct
    ? (Number(selectedProduct.unit_price) || PRODUCT_PRICES[selectedProduct.product_id] || 0)
    : 0;
  const totalPrice = selectedProduct
    ? (unitPrice * Number(quantity)).toFixed(2)
    : null;

  /**
   * Authenticates the user, creates the order, then navigates to /track/:id.
   * Shows an inline error on any API failure.
   *
   * @param {React.FormEvent} e
   */
  async function handleSubmit(e) {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      const token = await getAuthToken(userId);
      const order = await createOrder({
        userId,
        productId,
        productName: selectedProduct?.product_name || productId,
        quantity:    Number(quantity),
        unitPrice,
      }, token);
      navigate(`/track/${order.id}`);
    } catch (err) {
      setError(err.response?.data?.error || err.message || 'Failed to place order');
      setSubmitting(false);
    }
  }

  return (
    <div className="form-page">
      <div className="form-card">
        <h1 className="form-title">Place a New Order</h1>

        {invError && (
          <div className="alert-error">
            <span className="alert-icon">✕</span>
            {invError}
          </div>
        )}

        <form onSubmit={handleSubmit} className="order-form">
          <div className="field">
            <label className="field-label" htmlFor="userId">Your Name</label>
            <input
              id="userId"
              type="text"
              className="field-input"
              value={userId}
              onChange={e => setUserId(e.target.value)}
              placeholder="e.g. alice"
              required
            />
          </div>

          <div className="field">
            <label className="field-label" htmlFor="productId">Product</label>
            <select
              id="productId"
              className="field-input"
              value={productId}
              onChange={e => setProductId(e.target.value)}
              required
            >
              <option value="">— Select a product —</option>
              {inventory.map(p => {
                const avail  = p.stock_quantity - p.reserved_quantity;
                const price  = Number(p.unit_price) || PRODUCT_PRICES[p.product_id] || 0;
                return (
                  <option key={p.product_id} value={p.product_id}>
                    {p.product_name} — ${price.toFixed(2)} ({avail} in stock)
                  </option>
                );
              })}
            </select>
          </div>

          <div className="field">
            <label className="field-label" htmlFor="quantity">Quantity</label>
            <input
              id="quantity"
              type="number"
              className="field-input"
              min="1"
              value={quantity}
              onChange={e => setQuantity(e.target.value)}
              required
            />
          </div>

          {selectedProduct && (
            <div className="order-summary">
              <div className="summary-row">
                <span>Unit Price</span>
                <span>${unitPrice.toFixed(2)}</span>
              </div>
              <div className="summary-row">
                <span>Quantity</span>
                <span>× {quantity}</span>
              </div>
              <div className="summary-row summary-total">
                <span>Order Total</span>
                <strong>${totalPrice}</strong>
              </div>
            </div>
          )}

          {error && (
            <div className="alert-error">
              <span className="alert-icon">✕</span>
              {error}
            </div>
          )}

          <button type="submit" className="btn-primary btn-full" disabled={submitting}>
            {submitting ? 'Placing order…' : 'Place Order'}
          </button>
        </form>
      </div>
    </div>
  );
}

export default OrderForm;
