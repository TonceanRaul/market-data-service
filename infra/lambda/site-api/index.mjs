// Passes the website's two requests on to the service, which has no public address.
// Runs inside the VPC. CloudFront calls it with a signed request and caches the answers.
const ALLOWED = new Set(['/api/live', '/api/history']);

export async function handler(event) {
  const path = event.rawPath;
  if (!ALLOWED.has(path)) return reply(404, 'not found');
  try {
    const r = await fetch(`${process.env.SERVICE_URL}${path}`, { signal: AbortSignal.timeout(3000) });
    if (!r.ok) return reply(502, 'service error');
    return {
      statusCode: 200,
      headers: { 'content-type': 'application/json', 'cache-control': r.headers.get('cache-control') ?? 'no-store' },
      body: await r.text(),
    };
  } catch {
    return reply(503, 'the service is switched off'); // the website then shows its recording
  }
}

const reply = (statusCode, message) => ({
  statusCode,
  headers: { 'content-type': 'application/json', 'cache-control': 'no-store' },
  body: JSON.stringify({ message }),
});
