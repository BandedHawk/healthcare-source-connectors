# Routing www.smiledigitalhealth.com/fhir/* to the FHIR definitions host

A brief for the corporate website's team · Written 2026-12-06 · Status: **not yet sent** · Internal record:
PROVENANCE-RUNBOOKS.md, Gaps 1; TRANSFORM-PROVENANCE.md §7.2.

**What we ask:** on `www.smiledigitalhealth.com`, send every request whose path starts with `/fhir/` to our host,
`https://d1clbvi748d34v.cloudfront.net`, with the path, query string and `Accept` header unchanged; don't cache or
alter the responses; let non-browser clients through; and keep `/fhir/` for this use only. Nothing else on the
website changes. Then run the tests below and tell us; we run our own check after.

## Why

Smile Digital Health's data pipeline product writes FHIR records whose metadata names definitions under
`https://www.smiledigitalhealth.com/fhir/sdh/` (for example `.../fhir/sdh/StructureDefinition/provenance-agent-device`).
FHIR validators, servers and people follow those addresses to read the definitions, so they must answer, and keep
answering, for as long as any record naming them exists. Each definition is served as JSON to FHIR tools and as a
page to browsers, from the same address. `/fhir/` answered `404` on 2026-12-06, so nothing there is in use today.

## What the route must do

| | Required | Why |
|---|---|---|
| Route | Every `GET` and `HEAD` whose path starts with `/fhir/` goes to `d1clbvi748d34v.cloudfront.net`, the path and query string unchanged | Our host answers only under `/fhir/sdh` and gives `404` for the rest of `/fhir/` |
| Request | The `Accept` header and the query string reach our host as sent | They choose JSON or the page (`Accept: application/fhir+json`, or `?_format=json`) |
| Response | Returned as our host sends it: status, body bytes, `Content-Type`, `Vary`, `Cache-Control` | Clients and our integrity check depend on each |
| No caching | A Cache Rule: URI path starts with `/fhir/`, **Bypass cache** | The JSON and the page share one address; our host already caches each apart (`Vary: Accept`) |
| No content changes | A Configuration Rule for the same paths: Email Obfuscation, Rocket Loader and Automatic HTTPS Rewrites off; Zaraz and RUM off | We compare what is served with the release byte for byte; any rewriting reads as tampering |
| Clients let through | Browser Integrity Check off; not "I'm Under Attack"; no JavaScript or managed challenges on these paths | FHIR tools fetch without a browser and can't solve a challenge |
| Reserved | Nothing else published under `/fhir/`, no redirect of it, served at the `www` form directly | The addresses are permanent; the bare domain's redirect to `www` is fine |

If Bot Fight Mode is on for the zone, tell us: we haven't established whether it can be turned off for one path on
your plan, and it may challenge FHIR tools.

## How, by Cloudflare plan

Cloudflare's docs (read 2026-12-06) make sending one path to another host an **Enterprise** feature in Origin Rules
(the DNS record, Host header and SNI overrides). On other plans, a Worker does the same.

**Enterprise: an Origin Rule.** When `starts_with(http.request.uri.path, "/fhir/")`: override the DNS record, the
Host header and the SNI, each to `d1clbvi748d34v.cloudfront.net`.

**Any plan: a Worker** on the route `www.smiledigitalhealth.com/fhir/*`. The Workers Free plan allows 100,000
requests a day, far above what we expect; past that it needs Workers Paid.

```js
// Sends www.smiledigitalhealth.com/fhir/* to the FHIR definitions host, unchanged.
const ORIGIN = "d1clbvi748d34v.cloudfront.net";

export default {
  async fetch(request) {
    if (request.method !== "GET" && request.method !== "HEAD") {
      return new Response("Method not allowed", { status: 405, headers: { Allow: "GET, HEAD" } });
    }
    const url = new URL(request.url);
    url.hostname = ORIGIN;
    return fetch(new Request(url, request));
  },
};
```

Cloudflare caches a Worker's requests only by file extension by default, and none of these paths has one it
caches; add no caching to the Worker.

## Tests, once it's live

```bash
B=https://www.smiledigitalhealth.com/fhir/sdh
curl -s -o /dev/null -w '%{http_code} %{content_type}\n' -H 'Accept: application/fhir+json' "$B/StructureDefinition/provenance-agent-device"
curl -s -o /dev/null -w '%{http_code} %{content_type}\n' -H 'Accept: text/html' "$B/StructureDefinition/provenance-agent-device"
curl -s -o /dev/null -w '%{http_code} %{content_type}\n' "$B/StructureDefinition/provenance-agent-device?_format=json"
curl -s -o /dev/null -w '%{http_code} %{content_type}\n' "$B/package.tgz"
curl -s -o /dev/null -w '%{http_code}\n' https://www.smiledigitalhealth.com/fhir/other
curl -sI -H 'Accept: application/fhir+json' "$B/StructureDefinition/provenance-agent-device" | grep -iE '^(vary|cf-cache-status)'
```

Expected, in order: `200 application/fhir+json`; `200 text/html; charset=utf-8`; `200 application/fhir+json`;
`200 application/gzip`; `404`; `vary: Accept` and a `cf-cache-status` of `DYNAMIC` or `BYPASS`, never `HIT`, however
many times it runs. These are the answers our host gives at its own address today.

## Later

- What the host serves now is a rehearsal copy; the real definitions are published with the product's first
  release that carries them.
- The origin's hostname changes once, when the host moves from a proof-of-concept AWS account to the production
  one: we'll send the new name; the route itself stays.
- Until that first release, removing the route is harmless (`/fhir/` answers `404` again). After it, the route is
  permanent: removing it breaks addresses in records already delivered to customers.

Questions go to the sender of this brief.
