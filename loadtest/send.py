"""Tiny HTTPS client used by verify.sh. Talks to Caddy by IP with SNI/Host = DOMAIN.

  python send.py ingest <tenant> <provider> <secret> <event_id> <target> [payload] [--bad-sig]
  python send.py admin  <METHOD> <path> <user:pass> [json body]
Prints: <status> <X-HookShield-Delivery-ID or body>
"""
import base64, hashlib, hmac, http.client, json, os, socket, ssl, sys

CADDY_IP = os.environ["CADDY_IP"]
DOMAIN = os.environ.get("DOMAIN", "localhost")
_orig = socket.getaddrinfo
socket.getaddrinfo = lambda host, *a, **k: _orig(CADDY_IP if host == DOMAIN else host, *a, **k)
CTX = ssl._create_unverified_context()  # local Caddy uses its internal CA


def request(method, path, body=b"", headers=None):
    c = http.client.HTTPSConnection(DOMAIN, 443, context=CTX, timeout=30)
    c.request(method, path, body=body, headers=headers or {})
    r = c.getresponse()
    return r.status, r.getheader("X-HookShield-Delivery-ID"), r.read().decode()


if sys.argv[1] == "ingest":
    tenant, provider, secret, event_id, target = sys.argv[2:7]
    payload = sys.argv[7] if len(sys.argv) > 7 and not sys.argv[7].startswith("--") else json.dumps({"event": "verify", "id": event_id})
    sig = "sha256=" + hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
    if "--bad-sig" in sys.argv:
        sig = "sha256=" + "0" * 64
    st, did, body = request("POST", f"/api/v1/webhooks/ingest/{tenant}/{provider}", payload.encode(), {
        "Content-Type": "application/json", "X-Hub-Signature-256": sig,
        "X-Event-ID": event_id, "X-HookShield-Target-Endpoint": target})
    print(st, did or body)
else:
    method, path, cred = sys.argv[2:5]
    body = sys.argv[5].encode() if len(sys.argv) > 5 else b""
    auth = "Basic " + base64.b64encode(cred.encode()).decode()
    st, _, resp = request(method, path, body, {"Authorization": auth, "Content-Type": "application/json"})
    print(st, resp)
