/**
 * Market Radar V3 — Read-Only Binance USDT-M Futures Public Market Data Proxy (Cloudflare Worker)
 *
 * Purpose:
 *   GitHub Actions US Azure runners receive HTTP 451 geoblocking from `fapi.binance.com`.
 *   Deploy this read-only worker in a NON-US region (or use a non-US self-hosted runner /
 *   Cloud Run in asia-east1 / asia-northeast1) and set its URL as GitHub Actions Secret
 *   `BINANCE_FAPI_BASE_URL` in `wyverner2005/market-radar`.
 *
 * Important Note on Cloudflare Workers Free Tier:
 *   Standard Cloudflare Workers execute at the PoP closest to the caller. If called from
 *   GitHub Actions `ubuntu-latest` (US Azure), the Worker may still execute at a US PoP and
 *   receive HTTP 451 from Binance unless Smart Placement / non-US egress is used.
 *
 * Security:
 *   - Strictly GET-only.
 *   - Whitelists ONLY the 6 public Binance Futures market-data endpoints needed by Market Radar V3.
 *   - Never forwards auth headers, API keys, or private endpoints.
 *   - Preserves upstream Content-Type and adds diagnostic headers (`X-Upstream-Status`, `X-Proxy-Colo`).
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
    const colo = (request.cf && request.cf.colo) || 'unknown';
    if (url.pathname === '/' || url.pathname === '/health') {
      return new Response(
        JSON.stringify({
          ok: true,
          service: 'market-radar-binance-fapi-proxy',
          colo,
          allowed: [...ALLOWED_PATHS],
        }),
        { headers: { 'Content-Type': 'application/json; charset=utf-8', 'X-Proxy-Colo': colo } }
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
        'User-Agent': 'MarketRadarV3-CFProxy/1.1',
      },
      cf: { cacheTtl: 15, cacheEverything: false },
    });

    const outHeaders = new Headers();
    const upstreamCt = resp.headers.get('Content-Type') || 'application/octet-stream';
    outHeaders.set('Content-Type', upstreamCt);
    outHeaders.set('X-Upstream-Status', String(resp.status));
    outHeaders.set('X-Proxy-Colo', colo);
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
