"""Local credential endpoint for the Grafana container.

`aws login` credentials last ~15 minutes per export, so static keys in an env file expire
mid-demo. AWS SDKs instead support a "container credentials" endpoint: they call it for
credentials and call it again shortly before the returned Expiration. This server is that
endpoint. It runs on the Mac, listens on 127.0.0.1 only, requires a random bearer token,
and answers with fresh credentials from `aws configure export-credentials --profile aqi`.

    python3 aws/grafana/cred_server.py --port 9911 --token-file aws/grafana/.cred_token

Started and stopped by start.sh / stop.sh. Standard library only.
"""
import argparse
import hmac
import json
import subprocess
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_lock = threading.Lock()
_cache = {"creds": None, "expires": datetime.min.replace(tzinfo=timezone.utc)}


def fresh_credentials(profile):
    """Return SDK container-credentials JSON, re-exporting when < 5 minutes remain."""
    with _lock:
        now = datetime.now(timezone.utc)
        if _cache["creds"] is None or _cache["expires"] - now < timedelta(minutes=5):
            out = subprocess.run(
                ["aws", "configure", "export-credentials", "--profile", profile, "--format", "process"],
                check=True, capture_output=True, text=True, timeout=60).stdout
            c = json.loads(out)
            expiration = c.get("Expiration") or (now + timedelta(minutes=10)).isoformat()
            _cache["creds"] = {"AccessKeyId": c["AccessKeyId"], "SecretAccessKey": c["SecretAccessKey"],
                               "Token": c.get("SessionToken", ""), "Expiration": expiration}
            _cache["expires"] = datetime.fromisoformat(expiration.replace("Z", "+00:00"))
        return _cache["creds"]


def make_handler(token, profile):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/creds" or not hmac.compare_digest(self.headers.get("Authorization", ""), token):
                self.send_error(403)
                return
            try:
                body = json.dumps(fresh_credentials(profile)).encode()
            except Exception as exc:  # expired login, CLI missing, ...
                self.send_error(500, f"credential export failed: {type(exc).__name__} (run: aws login --profile {profile})")
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt, *args):  # keep the log free of request noise
            pass

    return Handler


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9911)
    ap.add_argument("--profile", default="aqi")
    ap.add_argument("--token-file", required=True)
    args = ap.parse_args()
    token = open(args.token_file).read().strip()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(token, args.profile))
    print(f"credential endpoint on 127.0.0.1:{args.port} for profile {args.profile}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
