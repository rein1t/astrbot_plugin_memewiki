"""Bounded reads of explicitly supplied correction sources; never search or follow subresources."""
from __future__ import annotations

import asyncio
import ipaddress
import re
import socket
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit, urlunsplit

import aiohttp

MAX_URLS = 3
MAX_BYTES = 1024 * 1024
MAX_TEXT = 10000
MAX_REDIRECTS = 3
PAGE_TIMEOUT = 10.0
TOTAL_TIMEOUT = 20.0


class SourceReadError(ValueError):
    """Specified source failed; callers must retain the draft and saved archive."""


def _public_ip(value: str):
    address = ipaddress.ip_address(value)
    if (not address.is_global or address.is_multicast or address.is_unspecified
            or (address.version == 6 and address not in ipaddress.ip_network("2000::/3"))
            or getattr(address, "ipv4_mapped", None) is not None
            or getattr(address, "sixtofour", None) is not None
            or getattr(address, "teredo", None) is not None):
        raise ValueError("non-public address")
    return address


def public_url(value: str) -> str:
    if len(value) > 2048 or re.search(r"[\s\x00-\x1f\x7f\\]", value):
        raise SourceReadError("网页地址无效或过长")
    try:
        parsed = urlsplit(value)
        host, port = parsed.hostname, parsed.port
        if (parsed.scheme.lower() not in ("http", "https") or not host
                or parsed.username is not None or parsed.password is not None
                or "%" in host or port not in (None, 443 if parsed.scheme.lower() == "https" else 80)):
            raise ValueError
        host = host.rstrip(".").encode("idna").decode("ascii").lower()
        try:
            _public_ip(host)
            authority = "[" + host + "]" if ":" in host else host
        except ValueError:
            if (len(host) > 253 or "." not in host or host.endswith((".local", ".localhost", ".internal", ".home", ".lan"))
                    or any(not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in host.split("."))):
                raise ValueError
            if re.fullmatch(r"[0-9.]+", host) or ":" in host:
                raise ValueError
            authority = host
        return urlunsplit((parsed.scheme.lower(), authority, parsed.path or "/", parsed.query, ""))
    except (ValueError, UnicodeError) as exc:
        raise SourceReadError("只允许无凭证、默认端口的公开 HTTP(S) 网页地址") from exc


def correction_urls(direction: str) -> list[str]:
    values = re.findall(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s<>\"'，。；！？、【】「」]+", direction)
    urls = []
    for value in values:
        url = public_url(value.rstrip(").,;!]}）〉》"))
        if url not in urls:
            urls.append(url)
    if len(urls) > MAX_URLS:
        raise SourceReadError(f"每次纠错最多指定 {MAX_URLS} 个网页")
    return urls


async def _public_addresses(url: str) -> tuple[str, list[tuple[int, str]]]:
    parsed = urlsplit(url)
    host = parsed.hostname
    try:
        address = _public_ip(host)
        return host, [(socket.AF_INET6 if address.version == 6 else socket.AF_INET, str(address))]
    except ValueError:
        pass
    try:
        answers = await asyncio.get_running_loop().getaddrinfo(
            host, 443 if parsed.scheme == "https" else 80, type=socket.SOCK_STREAM)
        addresses = []
        for family, _, _, _, sockaddr in answers:
            address = _public_ip(sockaddr[0])
            item = (family, str(address))
            if item not in addresses:
                addresses.append(item)
        if not addresses:
            raise ValueError("empty DNS")
        return host, addresses
    except (OSError, ValueError) as exc:
        raise SourceReadError("网页域名无法解析为公网地址，已拒绝读取") from exc


class _PinnedResolver(aiohttp.abc.AbstractResolver):
    def __init__(self, host: str, addresses: list[tuple[int, str]]):
        self.host, self.addresses = host, addresses

    async def resolve(self, host, port=0, family=socket.AF_UNSPEC):
        if host.rstrip(".").lower() != self.host:
            raise OSError("unexpected DNS target")
        return [{"hostname":host, "host":address, "port":port, "family":kind,
                 "proto":socket.IPPROTO_TCP, "flags":socket.AI_NUMERICHOST}
                for kind, address in self.addresses if family in (socket.AF_UNSPEC, kind)]

    async def close(self):
        pass


class _ArticleParser(HTMLParser):
    _void = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
    _skip = {"script", "style", "noscript", "svg", "nav", "footer", "aside", "form", "button", "iframe", "template"}
    _blocks = {"p", "div", "article", "section", "main", "li", "h1", "h2", "h3", "br", "blockquote", "tr"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack, self.candidates = [], []
        self.title, self.heading, self.published = "", "", ""

    def handle_starttag(self, tag, attrs):
        if len(self.stack) >= 128 or len(self.candidates) >= 20000:
            raise SourceReadError("网页结构过于复杂，已停止取材")
        attributes = dict(attrs)
        marker = (attributes.get("class") or "") + " " + (attributes.get("id") or "")
        skip = (tag in self._skip or "hidden" in attributes or attributes.get("aria-hidden") == "true"
                or re.search(r"display\s*:\s*none", attributes.get("style") or "", re.I)
                or re.search(r"related|recommend|copyright|comment|sidebar|breadcrumb|navbar|navigation|entry-tag|entry-bar|(?:^|[\s_-])ads?(?:$|[\s_-])", marker, re.I))
        blocked = bool(skip or (self.stack and self.stack[-1]["blocked"]))
        rank = 5 if re.search(r"(?:entry|post|article|story)[-_](?:content|body)|content[-_]body", marker, re.I) else {"article":3,"main":2,"body":1}.get(tag, 0)
        node = {"tag":tag, "blocked":blocked, "rank":rank, "parts":[]}
        if tag == "time" and not blocked and not self.published:
            self.published = (attributes.get("datetime") or "")[:100]
        if tag in self._void:
            if tag in self._blocks and self.stack and not blocked:
                self.stack[-1]["parts"].append("\n")
        else:
            self.stack.append(node)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self._void:
            self.handle_endtag(tag)

    def handle_data(self, data):
        if self.stack and not self.stack[-1]["blocked"]:
            self.stack[-1]["parts"].append(data)

    def handle_endtag(self, tag):
        index = next((i for i in range(len(self.stack)-1, -1, -1) if self.stack[i]["tag"] == tag), None)
        if index is None:
            return
        while len(self.stack) > index:
            node = self.stack.pop()
            if node["blocked"]:
                continue
            text = "".join(node["parts"])
            if node["tag"] == "title" and not self.title:
                self.title = text
            if node["tag"] == "h1" and not self.heading:
                self.heading = text
            if node["rank"]:
                self.candidates.append((node["rank"], text))
            if self.stack:
                self.stack[-1]["parts"].append(("\n" if node["tag"] in self._blocks else "") + text + ("\n" if node["tag"] in self._blocks else ""))

    def article(self):
        while self.stack:
            self.handle_endtag(self.stack[-1]["tag"])
        text = max(self.candidates, key=lambda item:(item[0], len(item[1])), default=(0,""))[1]
        text = "\n".join(re.sub(r"[ \t\r\f\v]+", " ", line).strip() for line in text.splitlines())
        text = re.sub(r"\n{3,}", "\n\n", text).strip()
        return {"title":re.sub(r"\s+", " ", self.heading or self.title).strip()[:300],
                "published":self.published, "text":text[:MAX_TEXT], "truncated":len(text) > MAX_TEXT}


def extract_article(content: str, content_type: str) -> dict:
    if content_type == "text/plain":
        result = {"title":"", "published":"", "text":content.strip()[:MAX_TEXT], "truncated":len(content) > MAX_TEXT}
    else:
        parser = _ArticleParser()
        parser.feed(content)
        result = parser.article()
    if len(re.sub(r"\s", "", result["text"])) < 80:
        raise SourceReadError("网页没有足够的可读正文（可能需要登录、执行脚本或已拒绝访问）")
    return result


async def _fetch_page(url: str, permit) -> dict:
    requested, current = url, url
    for redirect in range(MAX_REDIRECTS + 1):
        # Shared archive gate surrounds each DNS/HTTP attempt; no SQLite transaction spans IO.
        with permit() as allowed:
            if not allowed:
                raise SourceReadError("档案已回收或回收站许可不可用")
            current = public_url(current)
            host, addresses = await _public_addresses(current)
            connector = aiohttp.TCPConnector(resolver=_PinnedResolver(host, addresses), use_dns_cache=False, force_close=True)
            async with aiohttp.ClientSession(connector=connector, trust_env=False, cookie_jar=aiohttp.DummyCookieJar(),
                                             timeout=aiohttp.ClientTimeout(total=PAGE_TIMEOUT),
                                             headers={"User-Agent":"AstrBot-memewiki/2.0.1", "Accept":"text/html,application/xhtml+xml,text/plain"}) as session:
                async with session.get(current, allow_redirects=False) as response:
                    if response.status in (301, 302, 303, 307, 308):
                        location = response.headers.get("Location", "")
                        if redirect == MAX_REDIRECTS or not location:
                            raise SourceReadError("网页重定向次数过多或缺少目标地址")
                        target = public_url(urljoin(current, location))
                        if current.startswith("https:") and not target.startswith("https:"):
                            raise SourceReadError("拒绝从 HTTPS 降级到 HTTP 的重定向")
                    else:
                        if response.status != 200:
                            raise SourceReadError(f"网页读取返回 HTTP {response.status}")
                        kind = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                        if kind not in ("text/html", "application/xhtml+xml", "text/plain"):
                            raise SourceReadError("网页不是可读取的 HTML 或纯文本")
                        if response.content_length is not None and response.content_length > MAX_BYTES:
                            raise SourceReadError("网页超过 1 MiB 大小限制")
                        body = bytearray()
                        async for chunk in response.content.iter_chunked(16384):
                            body.extend(chunk)
                            if len(body) > MAX_BYTES:
                                raise SourceReadError("网页解压后超过 1 MiB 大小限制")
                        encoding = response.charset
                        if not encoding:
                            match = re.search(br"charset\s*=\s*[\"']?([a-zA-Z0-9_-]+)", body[:4096])
                            encoding = match.group(1).decode("ascii") if match else "utf-8"
                        try:
                            text = body.decode(encoding, errors="replace")
                        except LookupError as exc:
                            raise SourceReadError("网页字符编码不受支持") from exc
                        return {"requested_url":requested, "url":current, **extract_article(text, kind)}
        # Redirect response closed and archive gate released before the next attempt.
        current = target
    raise SourceReadError("网页重定向次数过多")


async def fetch_correction_sources(urls: list[str], permit) -> list[dict]:
    async def fetch_all():
        return [await asyncio.wait_for(_fetch_page(url, permit), timeout=PAGE_TIMEOUT) for url in urls]
    try:
        return await asyncio.wait_for(fetch_all(), timeout=TOTAL_TIMEOUT)
    except SourceReadError:
        raise
    except asyncio.TimeoutError as exc:
        raise SourceReadError("指定网页读取超时") from exc
    except (aiohttp.ClientError, OSError, ValueError) as exc:
        raise SourceReadError("指定网页连接失败，未取得正文") from exc
