/**
 * frontend/src/services/api.js
 *
 * Centralised HTTP client for the EDOP frontend.
 * All requests to the API Gateway are made through this module so base-URL
 * configuration, token management, and Authorization headers are defined once
 * and shared by every component.
 *
 * JWT lifecycle:
 *   Token is stored in both module-level memory and sessionStorage so that a
 *   page refresh (e.g. direct access to /track/:orderId) still has a valid
 *   token available. sessionStorage is cleared when the browser tab closes,
 *   which is a reasonable session boundary for this application.
 */
import axios from 'axios';

const BASE_URL = import.meta.env.VITE_API_GATEWAY_URL || 'http://localhost:3100';

/** In-memory JWT. Also persisted to sessionStorage so /track/:id survives a page refresh. */
let token = sessionStorage.getItem('edop_token') || null;

/**
 * Requests a signed 24-hour JWT from the API Gateway for the given userId.
 * Stores the returned token in module memory so subsequent API calls can use it.
 *
 * @param {string} userId - Identifier for the user placing the order.
 * @returns {Promise<string>} The signed JWT string.
 */
async function getAuthToken(userId) {
  const res = await axios.post(`${BASE_URL}/api/auth/token`, { userId });
  token = res.data.token;
  sessionStorage.setItem('edop_token', token);
  return token;
}

/**
 * Creates a new order via the API Gateway (JWT required).
 * Accepts an explicit token so the caller is never silently blocked by a
 * stale module-level variable. Falls back to the module-level token if none
 * is supplied (e.g. when called from a context that already authenticated).
 *
 * @param {Object} orderData
 * @param {string} orderData.userId
 * @param {string} orderData.productId
 * @param {string} orderData.productName
 * @param {number} orderData.quantity
 * @param {number} orderData.unitPrice
 * @param {string} [explicitToken] - JWT returned by getAuthToken(); preferred over module var.
 * @returns {Promise<Object>} The created order row returned by the Order Service.
 */
async function createOrder(orderData, explicitToken) {
  const authToken = explicitToken || token;
  const url = `${BASE_URL}/api/orders`;
  console.log('createOrder →', url, '| token present:', !!authToken);
  const res = await axios.post(url, orderData, {
    headers: { Authorization: `Bearer ${authToken}` },
  });
  return res.data;
}

/**
 * Retrieves a single order by its UUID (JWT required).
 * Called by useOrderStatus every 3 seconds to poll the current saga state.
 *
 * @param {string} orderId - UUID of the order to fetch.
 * @returns {Promise<Object>} The order row with its current status.
 */
async function getOrder(orderId) {
  const res = await axios.get(`${BASE_URL}/api/orders/${orderId}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  return res.data;
}

/**
 * Fetches all products with current stock levels (no auth required).
 * Used by OrderForm to populate the product dropdown and by AdminDashboard
 * for the inventory overview table.
 *
 * @returns {Promise<Object[]>} Array of product rows from the Inventory Service.
 */
async function getInventory() {
  const res = await axios.get(`${BASE_URL}/api/inventory`);
  return res.data;
}

/**
 * Full-text fuzzy search across indexed orders (no auth required).
 * Queries the Search Service via the API Gateway.
 *
 * @param {string} query - Search term matched against productName, orderId, userId.
 * @returns {Promise<Object[]>} Array of matching order documents from Elasticsearch.
 */
async function searchOrders(query) {
  const res = await axios.get(`${BASE_URL}/api/search`, { params: { q: query } });
  return res.data.results || [];
}

export { getAuthToken, createOrder, getOrder, getInventory, searchOrders };
