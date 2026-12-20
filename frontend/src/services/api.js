const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL || '').replace(/\/$/, '');

/**
 * Fetch live Phase 1 backend health metadata.
 * Uses the Vite dev proxy (`/api` -> `http://127.0.0.1:8000`) when VITE_API_BASE_URL is unset.
 */
export async function fetchBackendHealth(signal) {
  const response = await fetch(`${API_BASE_URL}/api/v1/health`, {
    method: 'GET',
    headers: { Accept: 'application/json' },
    signal,
  });

  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }

  return response.json();
}
