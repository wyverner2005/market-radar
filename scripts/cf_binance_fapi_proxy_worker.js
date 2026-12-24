/**
 * Market Radar V3 — Read-Only Binance USDT-M Futures Public Market Data Proxy (Cloudflare Worker)
 *
 * Purpose:
 *   GitHub Actions US Azure runners receive HTTP 451 geoblocking from `fapi.binance.com`.
 *   Deploy this tiny read-only worker on Cloudflare Workers (free tier) and set its URL
 *   as GitHub Actions Secret `BINANCE_FAPI_BASE_URL` in `wyverner2005/market-radar`.
 *
 * Security:
 *   - Strictly GET-only.
 *   - Whitelists ONLY the 6 public Binance Futures market-data endpoints needed by Market Radar V3.
 *   - Never forwards auth headers, API keys, or private endpoints.
 */

const ALLOWED_PATHS = new Set([
  '/fapi/v1/exchangeInfo',
  '/fapi/v1/ticker/24hr',
  '/fapi/v1/premiumIndex',
  '/fapi/v1/klines',
  '/fapi/v1/openInterest',
  '/futures/data/openInterestHist',
]);

export default {
  async fetch(request) {
    if (request.method !== 'GET') {
      return new Response('Method Not Allowed', { status: 405 });
    }
    const url = new URL(request.url);
    if (url.pathname === '/' || url.pathname === '/health') {
      return new Response(
        JSON.stringify({ ok: true, service: 'market-radar-binance-fapi-proxy', allowed: [...ALLOWED_PATHS] }),
        { headers: { 'Content-Type': 'application/json; charset=utf-8' } }
      );
    }
    if (!ALLOWED_PATHS.has(url.pathname)) {
      return new Response('Not Found', { status: 404 });
    }

    const upstream = `https://fapi.binance.com${url.pathname}${url.search}`;
    const resp = await fetch(upstream, {
      method: 'GET',
      headers: {
        Accept: 'application/json',
        'User-Agent': 'MarketRadarV3-CFProxy/1.0',
      },
      cf: { cacheTtl: 15, cacheEverything: false },
    });

    const outHeaders = new Headers();
    outHeaders.set('Content-Type', 'application/json; charset=utf-8');
    const usedWeight = resp.headers.get('X-MBX-USED-WEIGHT-1M');
    if (usedWeight) outHeaders.set('X-MBX-USED-WEIGHT-1M', usedWeight);
    const retryAfter = resp.headers.get('Retry-After');
    if (retryAfter) outHeaders.set('Retry-After', retryAfter);

    return new Response(resp.body, {
      status: resp.status,
      headers: outHeaders,
    });
  },
};
