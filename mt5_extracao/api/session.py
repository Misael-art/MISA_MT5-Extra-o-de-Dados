"""Sessão local do MT5 Plus: chave aleatória, conferência de Host/Origin e cookie da janela (§13.4).

Mesmas regras do painel vivo (`robots/panel_server.py`), agora para HTTP e WebSocket:

1. só 127.0.0.1 ou localhost na porta da sessão (cabeçalho Host);
2. Origin, quando presente, precisa ser a própria página;
3. uma chave aleatória por sessão. O launcher abre ``/entrar#k=<chave>``: o fragmento não vai para o servidor
   nem para logs; a página troca a chave por um cookie HttpOnly/SameSite=Strict e apaga o fragmento.
"""
from __future__ import annotations

import hmac
import json
import secrets
from typing import Iterable, Optional
from urllib.parse import unquote

HOST = "127.0.0.1"
ALLOWED_HOSTS = ("127.0.0.1", "localhost")
KEY_HEADER = "x-mt5p-key"
COOKIE = "mt5p_session"
# Caminhos que respondem sem a chave (ainda conferindo Host/Origin): página de entrada, troca da chave e arquivos
# estáticos públicos (o código do frontend não é segredo).
PUBLIC_PATHS = ("/entrar", "/api/session")
PUBLIC_PREFIXES = ("/assets/",)


class SessionGuard:
    """Estado e regras de acesso de uma sessão da API."""

    def __init__(self, key: Optional[str] = None, port: int = 0):
        self.key = key or secrets.token_urlsafe(32)
        self.port = int(port)

    # --- conferências -------------------------------------------------------------------------------

    def origins(self) -> tuple:
        return tuple(f"http://{host}:{self.port}" for host in ALLOWED_HOSTS)

    def host_ok(self, host_header: str) -> bool:
        host, separator, port = (host_header or "").rpartition(":")
        return bool(separator) and host in ALLOWED_HOSTS and port == str(self.port)

    def origin_ok(self, origin: Optional[str]) -> bool:
        return origin is None or origin in self.origins()

    def key_ok(self, given: Optional[str]) -> bool:
        return bool(given) and hmac.compare_digest(str(given), self.key)

    def entry_url(self) -> str:
        return f"http://{HOST}:{self.port}/entrar#k={self.key}"

    @staticmethod
    def is_public(path: str) -> bool:
        return path in PUBLIC_PATHS or path.startswith(PUBLIC_PREFIXES)


def _headers(scope) -> dict:
    return {name.decode("latin-1").lower(): value.decode("latin-1") for name, value in scope.get("headers", [])}


def cookie_value(cookie_header: str, name: str = COOKIE) -> Optional[str]:
    for part in (cookie_header or "").split(";"):
        key, _, value = part.strip().partition("=")
        if key == name:
            return unquote(value)
    return None


class GuardMiddleware:
    """Middleware ASGI aplicado a HTTP e WebSocket antes de qualquer rota."""

    def __init__(self, app, guard: SessionGuard, csp: Optional[str] = None):
        self.app, self.guard = app, guard
        self.csp = csp

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)
        headers = _headers(scope)
        path = scope.get("path", "")
        problem = None
        if not self.guard.host_ok(headers.get("host", "")):
            problem = "O MT5 Plus só atende na própria máquina (Host recusado)."
        elif not self.guard.origin_ok(headers.get("origin")):
            problem = "Pedido de outra página recusado (Origin)."
        elif not self.guard.is_public(path):
            given = headers.get(KEY_HEADER) or cookie_value(headers.get("cookie", ""))
            if not self.guard.key_ok(given):
                problem = "Sessão ausente ou inválida. Abra o MT5 Plus pelo atalho ou pelo endereço do launcher."
        if problem is None:
            if scope["type"] == "http" and self.csp:
                return await self.app(scope, receive, self._with_headers(send))
            return await self.app(scope, receive, send)
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1008, "reason": problem[:120]})
            return
        body = json.dumps({"error": problem}, ensure_ascii=False).encode("utf-8")
        await send({"type": "http.response.start", "status": 403,
                    "headers": [(b"content-type", b"application/json; charset=utf-8"),
                                (b"content-length", str(len(body)).encode()),
                                (b"cache-control", b"no-store")]})
        await send({"type": "http.response.body", "body": body})

    def _with_headers(self, send):
        policy = (b"content-security-policy", self.csp.encode())
        extra = [(b"x-content-type-options", b"nosniff"), (b"referrer-policy", b"no-referrer"),
                 (b"x-frame-options", b"DENY")]

        async def wrapped(message):
            if message["type"] == "http.response.start":
                message = dict(message)
                headers = list(message.get("headers", []))
                # Uma rota com CSP própria (o documento do Dossiê: sem rede, só o script embutido com hash) fica com
                # ela; as demais recebem a da casca.
                own = any(name.lower() == b"content-security-policy" for name, _ in headers)
                message["headers"] = headers + ([] if own else [policy]) + extra
            await send(message)
        return wrapped


def content_security_policy(origins: Iterable[str]) -> str:
    sockets = " ".join(origin.replace("http://", "ws://") for origin in origins)
    # style-src 'unsafe-inline': a biblioteca do gráfico aplica estilos em elementos criados por script.
    return ("default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
            f"connect-src 'self' {sockets}; font-src 'self'; object-src 'none'; base-uri 'none'; "
            "frame-ancestors 'none'; form-action 'self'")
