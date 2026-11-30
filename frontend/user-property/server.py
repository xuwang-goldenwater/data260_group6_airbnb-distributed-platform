"""Loopback-only static React client and bounded same-origin API relay. No token minting."""
import argparse
from pathlib import Path
import os
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
import httpx
import uvicorn

ROOT = Path(__file__).resolve().parent
ALLOWED = {
    'user': {'GET': {'/ready'}, 'POST': {'/guests/get', '/guests/create', '/guests/update', '/guests/delete',
                                       '/hosts/get', '/hosts/create', '/hosts/update'}},
    'property': {'GET': {'/ready', '/properties/mine', '/properties/saved'},
                 'POST': {'/properties/search', '/properties/get', '/properties/availability', '/properties/save',
                          '/properties/create', '/properties/update', '/properties/delete'}},
    'booking': {'GET': {'/ready'}, 'POST': {'/bookings/create', '/bookings/get'}},
}


def local_url(value):
    p = urlsplit(value)
    if (p.scheme != 'http' or p.hostname not in {'127.0.0.1', 'localhost', '::1'} or
            p.username or p.password or p.path not in {'', '/'} or p.query or p.fragment or
            p.port is None or not 1024 <= p.port <= 65535):
        raise ValueError('UI upstreams must be explicit loopback HTTP URLs')
    return value.rstrip('/')


def create_app(upstreams=None, transport=None):
    urls = upstreams or {'user': os.getenv('UI_USER_URL', 'http://127.0.0.1:8001'),
                         'property': os.getenv('UI_PROPERTY_URL', 'http://127.0.0.1:8003'),
                         'booking': os.getenv('UI_BOOKING_URL', 'http://127.0.0.1:8002')}
    urls = {name: local_url(urls[name]) for name in ALLOWED}
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware('http')
    async def local_only(request, call_next):
        if request.url.hostname not in {'localhost', '127.0.0.1', '::1', 'testserver'}:
            return JSONResponse({'error': {'message': 'Use the local client address.'}}, status_code=403)
        origin = request.headers.get('origin')
        if origin and origin.rstrip('/') != str(request.base_url).rstrip('/'):
            return JSONResponse({'error': {'message': 'Cross-origin requests are not allowed.'}}, status_code=403)
        response = await call_next(request)
        response.headers['Cache-Control'] = 'no-store'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'no-referrer'
        response.headers['Content-Security-Policy'] = "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
        return response

    @app.get('/')
    async def index():
        return FileResponse(ROOT / 'index.html')

    @app.api_route('/api/{service}/{path:path}', methods=['GET', 'POST'])
    async def relay(service: str, path: str, request: Request):
        target = '/' + path
        if target not in ALLOWED.get(service, {}).get(request.method, set()) or request.url.query:
            return JSONResponse({'error': {'message': 'This operation is not exposed by the client relay.'}}, status_code=404)
        raw = await request.body()
        if len(raw) > 65536:
            return JSONResponse({'error': {'message': 'Request body is too large.'}}, status_code=413)
        headers = {key: request.headers[key] for key in ('authorization', 'content-type', 'idempotency-key', 'x-trace-id') if key in request.headers}
        try:
            async with httpx.AsyncClient(timeout=20, transport=transport, follow_redirects=False) as client:
                upstream = await client.request(request.method, urls[service] + target, headers=headers, content=raw)
            keep = {key: upstream.headers[key] for key in ('content-type', 'x-trace-id', 'x-search-cache', 'idempotent-replay', 'idempotent-replayed') if key in upstream.headers}
            return Response(upstream.content, status_code=upstream.status_code, headers=keep)
        except httpx.RequestError:
            return JSONResponse({'error': {'code': 'DEPENDENCY_UNAVAILABLE', 'message': f'The {service} service is unavailable. Please try again.', 'retryable': True}}, status_code=503)

    app.mount('/assets', StaticFiles(directory=ROOT / 'assets'), name='assets')
    return app


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--port', type=int, default=8007)
    args = p.parse_args()
    if not 1024 <= args.port <= 65535: p.error('Use an unprivileged local port')
    uvicorn.run(create_app(), host='127.0.0.1', port=args.port, access_log=False)
