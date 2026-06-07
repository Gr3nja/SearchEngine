import asyncio
import time
import ssl
from collections import deque
from urllib.parse import (
    urljoin,
    urlparse,
    urlunparse,
    quote,
    unquote,
)
from html.parser import HTMLParser

import aiohttp

from setting import (
    SEED_URLS,
    MAX_PAGES,
    MAX_DEPTH,
    MAX_CONCURRENT,
    MAX_LINKS,
    TIMEOUT,
    ALLOW_DOMAIN_EXPANSION,
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 "
        "Chrome/124 Safari/537.36"
    )
}


class ContentParser(HTMLParser):

    def __init__(self, base_url):
        super().__init__()
        self.base_url = base_url
        self.title = ""
        self.links = []
        self._in_title = False
        self._skip = False

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "title":
            self._in_title = True
        elif tag in ("script", "style"):
            self._skip = True
        elif tag == "a":
            href = attrs.get("href")
            if href:
                abs_url = urljoin(self.base_url, href)
                self.links.append(abs_url)

    def handle_endtag(self, tag):
        if tag == "title":
            self._in_title = False
        elif tag in ("script", "style"):
            self._skip = False

    def handle_data(self, data):
        if self._skip:
            return
        if self._in_title:
            self.title += data


def normalize_url(url: str) -> str:
    p = urlparse(url)
    return urlunparse((
        p.scheme.lower(),
        p.netloc.lower(),
        p.path,
        "",
        p.query,
        ""
    ))


def is_valid_url(url: str) -> bool:
    try:
        p = urlparse(url)
        if p.scheme not in ("http", "https"):
            return False
        if not p.netloc:
            return False
        bad_ext = (
            ".jpg",
            ".jpeg",
            ".png",
            ".gif",
            ".pdf",
            ".zip",
            ".exe",
            ".mp4",
            ".mp3"
        )
        if any(p.path.lower().endswith(x) for x in bad_ext):
            return False
        return True
    except:
        return False


def calc_keyword_score(url, title, keywords):
    if not keywords:
        return 0.0
    score = 0.0
    title_lower = title.lower()
    url_lower = url.lower()
    for kw in keywords:
        kw = kw.lower()
        if kw in title_lower:
            score += 1.0
        if kw in url_lower:
            score += 0.5
    return min(score / len(keywords), 1.0)


async def fetch(session, url):
    try:
        async with session.get(url, allow_redirects=True) as res:
            ctype = res.headers.get("Content-Type", "")
            if "text/html" not in ctype:
                return None
            return await res.text(errors="ignore")
    except:
        return None


def show_progress(current, total, pps=0):
    bar_length = 40
    filled = int(bar_length * current / total) if total > 0 else 0
    bar = '█' * filled + '░' * (bar_length - filled)
    percentage = int(100 * current / total) if total > 0 else 0
    print(f"\r[{bar}] {current}/{total} ({percentage}%) {pps:.1f} p/s", end='', flush=True)


async def crawl_async(keywords, status_writer=None):
    visited = set()
    visited_lock = asyncio.Lock()
    results = []
    start_time = time.time()
    stop_event = asyncio.Event()
    q = quote(" ".join(keywords))
    seed_urls = [s.format(q=q) if "{q}" in s else s for s in SEED_URLS]
    keywords = [kw for kw in keywords if kw]  # Ensure no empty keywords
    lower_keywords = [kw.lower() for kw in keywords]  # Lowercase keywords for relevance

    def url_likely_relevant(url: str) -> bool:
        if not lower_keywords:
            return True
        lower = url.lower()
        decoded = unquote(url).lower()
        return any(kw in lower or kw in decoded for kw in lower_keywords)

    seed_queues = {i: deque() for i in range(len(seed_urls))}
    seed_order = deque(range(len(seed_urls)))
    pending = 0
    unfinished_tasks = 0
    queue_not_empty = asyncio.Condition()

    async def put_item(item, seed_id):
        nonlocal pending, unfinished_tasks
        async with queue_not_empty:
            seed_queues[seed_id].append(item)
            pending += 1
            unfinished_tasks += 1
            queue_not_empty.notify()

    async def get_item():
        nonlocal pending
        while True:
            async with queue_not_empty:
                while pending == 0 and not stop_event.is_set():
                    await queue_not_empty.wait()
                if pending == 0:
                    raise asyncio.CancelledError
                for _ in range(len(seed_order)):
                    sid = seed_order[0]
                    if seed_queues[sid]:
                        item = seed_queues[sid].popleft()
                        seed_order.rotate(-1)
                        pending -= 1
                        return item
                    seed_order.rotate(-1)
                await queue_not_empty.wait()

    async def task_done():
        nonlocal unfinished_tasks
        async with queue_not_empty:
            unfinished_tasks -= 1
            if unfinished_tasks <= 0:
                unfinished_tasks = 0
                queue_not_empty.notify_all()

    async def join_queue():
        async with queue_not_empty:
            while unfinished_tasks > 0:
                await queue_not_empty.wait()

    async def clear_pending_items():
        nonlocal pending, unfinished_tasks
        async with queue_not_empty:
            total_cleared = 0
            for q in seed_queues.values():
                total_cleared += len(q)
                q.clear()
            pending = 0
            unfinished_tasks = max(0, unfinished_tasks - total_cleared)
            if unfinished_tasks == 0:
                queue_not_empty.notify_all()

    for i, s in enumerate(seed_urls):
        await put_item((normalize_url(s), 0, i), i)

    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE

    connector = aiohttp.TCPConnector(ssl=ssl_ctx, limit=MAX_CONCURRENT, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=TIMEOUT)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=HEADERS) as session:

        async def worker():
            while not stop_event.is_set():
                try:
                    url, depth, seed_id = await get_item()
                except asyncio.CancelledError:
                    return
                try:
                    url = normalize_url(url)
                    async with visited_lock:
                        if url in visited:
                            continue
                        visited.add(url)
                    if not is_valid_url(url):
                        continue
                    html = await fetch(session, url)
                    if not html:
                        continue
                    parser = ContentParser(url)
                    parser.feed(html)
                    title = parser.title.strip()
                    if not title:
                        title = "(no title)"
                    score = calc_keyword_score(url, title, keywords)
                    page_text_relevant = any(kw in title.lower() or kw in html.lower() for kw in lower_keywords)
                    is_relevant_page = score >= 0.3 or url_likely_relevant(url) or page_text_relevant
                    # 許可ドメイン内のページは例外的に関連ありと見なす
                    try:
                        url_netloc = urlparse(url).netloc.lower()
                    except Exception:
                        url_netloc = ''
                    if any(a in url_netloc for a in ALLOW_DOMAIN_EXPANSION):
                        is_relevant_page = True

                    if is_relevant_page:
                        final_score = score
                        try:
                            url_netloc = urlparse(url).netloc.lower()
                        except Exception:
                            url_netloc = ''
                        # 許可ドメイン内のページは最低スコアを0.30に引き上げる
                        if any(a in url_netloc for a in ALLOW_DOMAIN_EXPANSION) and final_score < 0.3:
                            final_score = 0.3
                        results.append({
                            "url": url,
                            "title": title[:150],
                            "_score": final_score
                        })
                    elif depth > 0:
                        continue

                    elapsed = max(time.time() - start_time, 0.1)
                    pps = len(results) / elapsed
                    show_progress(len(results), MAX_PAGES, pps)
                    if status_writer:
                        try:
                            status_writer.write(f"STATUS {len(results)}/{MAX_PAGES} {pps:.1f}\n".encode())
                            await status_writer.drain()
                        except Exception:
                            pass
                    if len(results) >= MAX_PAGES:
                        stop_event.set()
                        await clear_pending_items()
                        return
                    if depth < MAX_DEPTH:
                        seed_netloc = urlparse(seed_urls[seed_id]).netloc.lower()
                        for link in parser.links[:MAX_LINKS]:
                            if stop_event.is_set():
                                break
                            nl = normalize_url(link)
                            if not is_valid_url(nl):
                                continue
                            # 深掘りする際は、URLにキーワードが含まれていない場合はスキップするが、
                            # シードと同一ドメイン内のリンク、または許可ドメインリストに含まれるサイトは展開する
                            nl_netloc = urlparse(nl).netloc.lower()
                            domain_allowed = any(a in seed_netloc or a in nl_netloc for a in ALLOW_DOMAIN_EXPANSION)
                            if depth > 0 and not url_likely_relevant(nl) and not domain_allowed and nl_netloc != seed_netloc:
                                continue
                            async with visited_lock:
                                if nl in visited:
                                    continue
                            await put_item((nl, depth + 1, seed_id), seed_id)
                finally:
                    await task_done()

        workers = [asyncio.create_task(worker()) for _ in range(MAX_CONCURRENT)]
        await join_queue()
        stop_event.set()
        for w in workers:
            w.cancel()
        try:
            await asyncio.gather(*workers, return_exceptions=True)
        except asyncio.CancelledError:
            pass

    print()
    elapsed = time.time() - start_time
    print("\n" + "=" * 70)
    print(f"完了: {len(results)}ページ")
    print(f"時間: {elapsed:.1f}秒")
    print("=" * 70)
    return results


def display_results(pages, keywords):
    print("\n" + "=" * 160)
    print(f"検索結果: {' '.join(keywords)} ({len(pages)}件)")
    print("=" * 160)
    if not pages:
        print("結果なし\n")
        return
    # スコア閾値を 1.0 に設定して上位 N 件（デフォルト 50）を表示
    pages_sorted = sorted(pages, key=lambda x: x.get('_score', 0), reverse=True)
    filtered_pages = [p for p in pages_sorted if p.get('_score', 0) >= 1.0]
    for i, page in enumerate(filtered_pages[:50], 1):
        title = page.get('title', '(no title)')[:60]
        url = page.get('url', '')[:120]
        score = page.get('_score', 0)
        print(f"[{i:2d}] {title:<60} | Score: {score:.2f} | {url}")
    print("=" * 160 + "\n")
