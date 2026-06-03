/**
 * frontend/src/hooks/useOrderStatus.js
 *
 * Custom React hook that polls the Order Service every 3 seconds to track the
 * live saga state of a given order. Polling stops automatically when the order
 * reaches a terminal status (FULFILLED, FAILED, or CANCELLED) or when the
 * calling component unmounts — whichever comes first. This prevents stale
 * setInterval callbacks from updating state on an unmounted component.
 */
import { useState, useEffect } from 'react';
import { getOrder } from '../services/api';

/** Saga states at which polling should stop — no further transitions are expected. */
const TERMINAL_STATUSES = new Set(['FULFILLED', 'FAILED', 'CANCELLED']);

/**
 * Polls GET /api/orders/:orderId every 3 seconds and exposes the latest order
 * state to the calling component. Automatically stops when done.
 *
 * @param {string|undefined} orderId - UUID to track. Polling is skipped when falsy.
 * @returns {{ order: Object|null, loading: boolean, error: string|null }}
 */
function useOrderStatus(orderId) {
  const [order, setOrder]     = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError]     = useState(null);

  useEffect(() => {
    if (!orderId) return;

    let cancelled = false;

    /**
     * Fetches the order once and updates component state.
     * Returns the fetched order (or null on error) so the interval callback
     * can check for terminal status without reading stale state.
     *
     * @returns {Promise<Object|null>}
     */
    async function fetchOnce() {
      try {
        const data = await getOrder(orderId);
        if (!cancelled) {
          setOrder(data);
          setLoading(false);
        }
        return data;
      } catch (err) {
        if (!cancelled) {
          setError(err.message || 'Failed to fetch order');
          setLoading(false);
        }
        return null;
      }
    }

    fetchOnce();

    const interval = setInterval(async () => {
      const data = await fetchOnce();
      if (data && TERMINAL_STATUSES.has(data.status)) {
        clearInterval(interval);
      }
    }, 3000);

    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, [orderId]);

  return { order, loading, error };
}

export default useOrderStatus;
