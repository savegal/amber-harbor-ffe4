"""Bounded connectivity checks through a proxy supplied by the owner."""
import asyncio
from ipaddress import IPv6Network, ip_address
import socket
from ssl import SSLError
from time import monotonic
from urllib.parse import unquote, urlsplit

from aiohttp import (ClientError, ClientHttpProxyError, ClientSession, ClientSSLError, ClientTimeout, DummyCookieJar,
                     TCPConnector, encode_basic_auth)
from aiohttp.resolver import ThreadedResolver
from aiohttp_socks import ProxyConnectionError, ProxyConnector, ProxyError, ProxyTimeoutError
from yarl import URL

PROBE_TARGET = 'https://www.gstatic.com/generate_204'
PROBE_LIMIT = 20
PROBE_CONCURRENCY = 4
PROBE_SECONDS = 7
NATIVE_IPV6 = IPv6Network('2000::/3')


class NonPublicProxy(ValueError):
    pass


def require_public_proxy_ip(host):
    address = ip_address(host)
    if (not address.is_global or address.is_multicast or address.is_reserved
            or (address.version == 6 and (address not in NATIVE_IPV6 or address.sixtofour or address.teredo))):
        raise NonPublicProxy()


class PublicProxyResolver(ThreadedResolver):
    async def resolve(self, host, port=0, **kwargs):
        addresses = await super().resolve(host, port, **kwargs)
        # Validate the same addresses the connector will use, with no second DNS lookup.
        for address in addresses:
            require_public_proxy_ip(address['host'])
        return addresses


async def probe_target(session, **proxy_options):
    async with session.get(PROBE_TARGET, allow_redirects=False, **proxy_options) as response:
        return response.status


async def probe_socks5(proxy, resolver):
    async with asyncio.timeout(PROBE_SECONDS):
        addresses = await resolver.resolve(proxy.hostname, proxy.port, family=socket.AF_UNSPEC)
        for host in dict.fromkeys(address['host'] for address in addresses):
            connector = ProxyConnector(
                host=host, port=proxy.port, rdns=True,
                username=unquote(proxy.username) if proxy.username is not None else None,
                password=unquote(proxy.password or ''), force_close=True,
            )
            async with ClientSession(connector=connector, cookie_jar=DummyCookieJar(), trust_env=False) as session:
                try:
                    return await probe_target(session)
                except ProxyConnectionError:
                    continue
        raise ProxyConnectionError()


async def probe_proxy(session, resolver, line):
    proxy = urlsplit(line)
    try:
        # aiohttp bypasses the resolver for IP literals.
        try:
            ip_address(proxy.hostname)
        except ValueError:
            pass
        else:
            require_public_proxy_ip(proxy.hostname)
        start = monotonic()
        if proxy.scheme == 'socks5':
            status = await probe_socks5(proxy, resolver)
        else:
            endpoint = URL.build(scheme=proxy.scheme, host=proxy.hostname, port=proxy.port)
            proxy_headers = None
            if proxy.username is not None:
                auth = encode_basic_auth(unquote(proxy.username), unquote(proxy.password or ''))
                proxy_headers = {'Proxy-Authorization': auth}
            status = await probe_target(session, proxy=endpoint, proxy_headers=proxy_headers)
        if status != 204:
            return False, f'Контрольный запрос · HTTP {status}'
        return True, f'HTTPS работает · {round((monotonic() - start) * 1000)} мс'
    except NonPublicProxy:
        return False, 'Нужен публичный IP-адрес'
    except ClientHttpProxyError as exc:
        if exc.status == 407:
            return False, 'Прокси отклонил авторизацию · 407'
        return False, f'Прокси отклонил HTTPS-туннель · {exc.status}'
    except (TimeoutError, ProxyTimeoutError):
        return False, 'Время ожидания истекло'
    except ProxyError:
        return False, 'SOCKS5 отклонил подключение или авторизацию'
    except (ClientSSLError, SSLError):
        return False, 'Не удалось установить защищённое соединение'
    except (ClientError, OSError, ProxyConnectionError):
        return False, 'Не удалось установить соединение'
    except ValueError:
        return False, 'Проверь адрес и данные авторизации'


async def probe_proxy_list(lines):
    resolver = PublicProxyResolver()
    async with ClientSession(
        connector=TCPConnector(resolver=resolver, limit=PROBE_CONCURRENCY, force_close=True),
        timeout=ClientTimeout(total=PROBE_SECONDS), cookie_jar=DummyCookieJar(), trust_env=False,
    ) as session:
        slots = asyncio.Semaphore(PROBE_CONCURRENCY)

        async def check(line):
            async with slots:
                return await probe_proxy(session, resolver, line)

        return await asyncio.gather(*(check(line) for line in lines))
