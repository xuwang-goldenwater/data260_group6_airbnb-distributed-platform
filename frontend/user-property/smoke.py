"""Read-only local HTTP checks for the browser relay, using trusted development JWTs."""
import argparse
import json
from pathlib import Path
import sys
import time
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'services/user'))
import httpx
import jwt
from listings_core.config import Settings
from server import local_url


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--url', default='http://127.0.0.1:8007')
    p.add_argument('--guest-sub', default='guest-1001')
    p.add_argument('--host-sub', default='host-501')
    args = p.parse_args()
    url = local_url(args.url)
    cfg = Settings.from_env()
    if not cfg.jwt_secret:
        raise SystemExit('Configure JWT_SECRET in services/user/.env first')
    def headers(sub, role):
        c = {'sub': sub, 'role': role, 'iat': int(time.time()), 'exp': int(time.time()) + 300}
        if cfg.jwt_issuer: c['iss'] = cfg.jwt_issuer
        return {'Authorization': 'Bearer ' + jwt.encode(c, cfg.jwt_secret, algorithm='HS256')}
    checks = []
    with httpx.Client(base_url=url, timeout=20) as client:
        def request(method, path, **kwargs):
            r = client.request(method, path, **kwargs)
            if not r.is_success: raise SystemExit(f'FAIL {path}: HTTP {r.status_code}; check service readiness and JWT settings')
            return r
        for path in ('/', '/assets/app.js', '/assets/app.css'): request('GET', path)
        checks.append('local React page and bundled assets')
        result = request('POST', '/api/property/properties/search', json={'location': 'San Jose', 'guest_count': 2, 'page_size': 5}).json()
        if not result['items']: raise SystemExit('FAIL: expected seeded San Jose listings')
        prop = request('POST', '/api/property/properties/get', json={'property_id': result['items'][0]['property_id']}).json()
        assert prop['property_id'] == result['items'][0]['property_id']
        checks.append('real anonymous Property search and details')
        guest = headers(args.guest_sub, 'guest')
        request('POST', '/api/user/guests/get', json={'guest_id': args.guest_sub}, headers=guest)
        saved = request('GET', '/api/property/properties/saved', headers=guest).json()
        assert isinstance(saved['items'], list)
        checks.append('authenticated Guest profile and saved stays')
        owned = request('GET', '/api/property/properties/mine', headers=headers(args.host_sub, 'host')).json()
        assert all(row['host_id'] == args.host_sub for row in owned['items'])
        checks.append('authenticated owned listings')
    print(json.dumps({'status': 'PASS', 'checks': checks, 'scope': 'HTTP reads through UI relay; no writes, Booking, Kafka acknowledgement or browser interactions tested by this script'}, indent=2))


if __name__ == '__main__': main()
