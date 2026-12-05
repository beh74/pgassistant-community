# pgAssistant behind HAProxy

This standalone Docker Compose example uses `haproxy:3.2.26-alpine3.24`. HAProxy publishes ports 80 and 443. HAProxy forwards requests directly to pgAssistant on the Compose network. Only HAProxy has published ports.

## Why use a reverse proxy?

- **HTTPS and network exposure.** HAProxy redirects HTTP to HTTPS and terminates TLS. The pgAssistant port stays on the Docker network, with only HAProxy exposed to clients.
- **OWASP-recommended security headers.** HAProxy sends HSTS to enforce HTTPS, a Content Security Policy that blocks framing, and `X-Content-Type-Options: nosniff` to prevent MIME sniffing. It also removes the `Server` header to limit disclosure of server details. [OWASP HTTP Headers Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/HTTP_Headers_Cheat_Sheet.html)
- **Rate limiting.** HAProxy tracks requests by source IP and returns HTTP 429 when the configured threshold is exceeded, reducing the load that reaches pgAssistant during bursts and limits DDOS.
- **Static asset caching.** HAProxy keeps eligible public assets in memory for up to five minutes, so repeated requests can be served without contacting pgAssistant.
- **Gzip compression.** HAProxy reduces the transfer size of CSS, JavaScript, and other eligible assets for browsers that support gzip, speeding up initial loads on slower connections.

## Start locally

With Docker Compose and OpenSSL installed, run this from the example directory. Ports 80 and 443 must be free on the host.

```sh
./start.sh
```

On the first run, the script creates a random `SECRET_KEY` in `.env`, generates a self-signed certificate for `localhost` valid for 30 days, and starts the stack in the background. It keeps an existing `.env` and TLS PEM on subsequent runs. Open [https://localhost](https://localhost) after pgAssistant starts. Browsers may ask you to trust the self-signed certificate.


Keep the `tls/` directory private on the host. HAProxy mounts the combined PEM read-only and needs to be able to read it as the container user. For a deployment with a DNS name, use a trusted certificate for that name and put the leaf certificate, intermediate chain and private key in `tls/pgassistant.pem`. Recreate HAProxy after replacing the certificate with `docker compose up -d --force-recreate haproxy`.

HAProxy redirects HTTP to HTTPS with a 308 and accepts TLS 1.2 or newer. HAProxy passes the HTTPS scheme to Gunicorn and adds `Secure` to Flask's session cookie. HAProxy removes the `Server` response header before sending responses to clients, including cache hits and errors. Keep the pgAssistant service on the dedicated Compose network with trusted peers, since Gunicorn trusts forwarded scheme headers from connections on that network.

The default pgAssistant image is `bertrand73/pgassistant:latest`. Set `PGASSISTANT_IMAGE` in `.env` to use another tag. Set `PGA_API_TOKEN` if you use the integration API and want bearer-token authentication.

## Browser security headers

HAProxy sets `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, `X-XSS-Protection: 0`, `Referrer-Policy: no-referrer`, and a `Permissions-Policy` that disables camera, microphone and geolocation. HTTPS responses also carry `Strict-Transport-Security: max-age=31536000` for the current hostname.

The enforced `Content-Security-Policy` blocks framing and embedded objects and limits base URLs to the current origin and allows form submissions to pgAssistant and its Dalibo Explain integration. Its scope leaves pgAssistant's inline scripts and external assets usable. HAProxy adds these headers to forwarded, cached and locally generated responses. [OWASP HTTP Headers Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/HTTP_Headers_Cheat_Sheet.html)

For a running deployment, reload this example's configuration with `docker compose up -d --force-recreate --no-deps haproxy`. To inspect the HTTPS response headers with the local certificate, run `curl --cacert tls/localhost.crt -I https://localhost/`.

## Static cache

The published pgAssistant image tested here contains 383 static files totaling about 19.4 MiB, including source maps. Its largest source map is about 2 MiB. The proxy allocates 32 MiB for the cache and permits up to 3 MiB per object, including response headers. Recheck these sizes when changing the image or adding assets.

The cache covers GET requests under `/static/` without an Authorization or Range header. HAProxy removes request cookies on this route so the origin serves the same static file for every session. For eligible responses, it removes Flask’s standalone `Vary: Cookie` header. A public static response with Flask's default `Cache-Control: no-cache` receives a five-minute lifetime. Responses that set a cookie are excluded from the shared cache, and HAProxy applies its normal cacheability rules to the remaining responses. HTML pages and API responses are forwarded directly. The cache lives in memory and is cleared on restart. [HAProxy 3.2 cache reference](https://docs.haproxy.org/3.2/configuration.html#6)

## Compression

HAProxy negotiates gzip for CSS, JavaScript, SVG and web manifests of at least 1 KiB. It compresses responses after the static cache, so clients can request gzip or receive the original representation from the same cache entry. The policy leaves dynamic HTML and API JSON outside the compression types because pgAssistant can show sensitive connection and query data. [HAProxy compression reference](https://docs.haproxy.org/3.2/configuration.html#compression)

To check compression and caching together, run the same GET twice with `curl --cacert tls/localhost.crt --compressed -sS -D - -o /dev/null https://localhost/static/assets/css/volt.css`. Expect `Content-Encoding: gzip` on both responses and `Age` on the cached response.

## Rate limiting

The frontend tracks the source IP for HTTP and HTTPS, including requests served from cache. Once HAProxy measures more than 300 requests per 10 seconds for an IP, it returns HTTP 429 with `Retry-After: 10`. The table tracks up to 100,000 IPv4 or IPv6 addresses and expires idle entries after one minute. Clients sharing an IP also share the limit, so tune the threshold using normal page loads and traffic from shared networks. If another proxy sits in front, HAProxy sees that proxy's IP. The limit applies at the HTTP layer. Traffic that saturates the public link or overwhelms TLS handshakes needs mitigation further upstream. [HAProxy stick tables](https://www.haproxy.com/documentation/haproxy-configuration-tutorials/proxying-essentials/custom-rules/stick-tables/)

## Verify

Wait for pgAssistant to finish starting before checking the responses.

```sh
curl -I http://localhost/
curl --cacert tls/localhost.crt -sS -D - -o /dev/null https://localhost/database.html
asset=https://localhost/static/assets/css/volt.css
curl --cacert tls/localhost.crt -sS -D - -o /dev/null "$asset"
curl --cacert tls/localhost.crt -sS -D - -o /dev/null "$asset"
docker compose logs haproxy
```

Expect a 308 redirect, then a successful TLS connection. The response headers should omit `Server`. The first static GET should return 200 with `Cache-Control: public, max-age=300`. The second GET should include an `Age` header, which can be zero, and appear as `pgassistant/<CACHE>` in the HAProxy log. A request that reached Gunicorn appears as `pgassistant/app` in HAProxy and also appears in `docker compose logs pgassistant`.

Use GET to test the static cache. `curl -I` sends HEAD, which this example forwards to Gunicorn. For eligible public static requests, HAProxy ignores browser reload directives `Cache-Control: no-cache`, `Cache-Control: max-age=0`, and `Pragma: no-cache`. HAProxy preserves Cache-Control headers that also carry other directives. Chrome can bypass its own cache and still receive the current shared copy until the five-minute lifetime expires. The HAProxy log captures the original `Cache-Control` and `Pragma` values, in that order. The first request after expiration or after HAProxy restarts goes to Gunicorn.

To check the 429 response locally with two requests, temporarily set `gt 300` to `gt 1` in `haproxy.cfg` and restart HAProxy with `docker compose up -d --force-recreate haproxy`. Run the two static GET commands back to back. The second should return 429 with `Retry-After: 10`. Restore the original limit and recreate HAProxy again.
