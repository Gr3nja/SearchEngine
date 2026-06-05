
import asyncio
import sys
import time
import ssl
import subprocess
import os
from collections import deque

from urllib.parse import (
    urljoin,
    urlparse,
    urlunparse,
    quote
)

from html.parser import HTMLParser

import aiohttp

# =========================================================
# Windows対応
# VSCode/bash実行でも別CMDを開く
# =========================================================
if sys.platform == "win32":

    asyncio.set_event_loop_policy(
        asyncio.WindowsSelectorEventLoopPolicy()
    )

# =========================================================
# 設定
# =========================================================
SEED_URLS = [

"https://www.bbc.com/news",
"https://time.com",
]

MAX_PAGES = 300
MAX_DEPTH = 3
MAX_CONCURRENT = 10
MAX_LINKS = 10
TIMEOUT = 8

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 "
        "Chrome/124 Safari/537.36"
    )
}

# =========================================================
# HTML Parser
# =========================================================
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


# =========================================================
# URL Utility
# =========================================================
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

        if any(
            p.path.lower().endswith(x)
            for x in bad_ext
        ):
            return False

        return True

    except:
        return False




# =========================================================
# スコア
# =========================================================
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


# =========================================================
# Fetch
# =========================================================
async def fetch(session, url):

    try:

        async with session.get(
            url,
            allow_redirects=True
        ) as res:

            ctype = res.headers.get(
                "Content-Type",
                ""
            )

            if "text/html" not in ctype:
                return None

            return await res.text(
                errors="ignore"
            )

    except:
        return None


# =========================================================
# プログレスバー
# =========================================================
def show_progress(current, total, pps=0):
    """シンプルなプログレスバーを表示"""
    bar_length = 40
    filled = int(bar_length * current / total) if total > 0 else 0
    bar = '█' * filled + '░' * (bar_length - filled)
    percentage = int(100 * current / total) if total > 0 else 0
    print(f"\r[{bar}] {current}/{total} ({percentage}%) {pps:.1f} p/s", end='', flush=True)


# =========================================================
# Crawl
# =========================================================
async def crawl_async(keywords, status_writer=None):

    visited = set()
    visited_lock = asyncio.Lock()

    results = []

    start_time = time.time()

    stop_event = asyncio.Event()

    q = quote(" ".join(keywords))
    seed_urls = [s.format(q=q) if "{q}" in s else s for s in SEED_URLS]

    # シードごとにキューを分け、ラウンドロビンで消化する
    seed_queues = {
        i: deque()
        for i in range(len(seed_urls))
    }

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

            return await get_item()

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
        await put_item((
            normalize_url(s),
            0,
            i
        ), i)

    # -----------------------------------------
    # SSL
    # -----------------------------------------
    ssl_ctx = ssl.create_default_context()
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE

    connector = aiohttp.TCPConnector(
        ssl=ssl_ctx,
        limit=MAX_CONCURRENT,
        ttl_dns_cache=300
    )

    timeout = aiohttp.ClientTimeout(
        total=TIMEOUT
    )

    # -----------------------------------------
    # Session
    # -----------------------------------------
    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        headers=HEADERS
    ) as session:

        # =====================================
        # Worker
        # =====================================
        async def worker():

            while not stop_event.is_set():

                try:
                    url, depth, seed_id = await get_item()
                except asyncio.CancelledError:
                    return

                try:
                    url = normalize_url(url)

                    # -----------------------------
                    # visited
                    # -----------------------------
                    async with visited_lock:

                        if url in visited:
                            continue

                        visited.add(url)

                    # -----------------------------
                    # URL検査
                    # -----------------------------
                    if not is_valid_url(url):
                        continue

                    # -----------------------------
                    # fetch
                    # -----------------------------
                    html = await fetch(
                        session,
                        url
                    )

                    if not html:
                        continue

                    # -----------------------------
                    # parse
                    # -----------------------------
                    parser = ContentParser(url)

                    parser.feed(html)

                    title = parser.title.strip()

                    if not title:
                        title = "(no title)"

                    # -----------------------------
                    # score
                    # -----------------------------
                    score = calc_keyword_score(
                        url,
                        title,
                        keywords
                    )

                    results.append({
                        "url": url,
                        "title": title[:150],
                        "_score": score
                    })

                    # -----------------------------
                    # status
                    # -----------------------------
                    elapsed = max(
                        time.time() - start_time,
                        0.1
                    )

                    pps = len(results) / elapsed

                    # プログレスバー表示のみ
                    show_progress(len(results), MAX_PAGES, pps)

                    if status_writer:
                        try:
                            status_writer.write(f"STATUS {len(results)}/{MAX_PAGES} {pps:.1f}\n".encode())
                            await status_writer.drain()
                        except Exception:
                            pass

                    # -----------------------------
                    # 最大到達
                    # -----------------------------
                    if len(results) >= MAX_PAGES:
                        stop_event.set()
                        await clear_pending_items()
                        return

                    # -----------------------------
                    # 深掘り
                    # -----------------------------
                    if depth < MAX_DEPTH:
                        for link in parser.links[:MAX_LINKS]:
                            if stop_event.is_set():
                                break

                            nl = normalize_url(link)

                            if is_valid_url(nl):
                                async with visited_lock:
                                    if nl in visited:
                                        continue

                                await put_item((
                                    nl,
                                    depth + 1,
                                    seed_id
                                ), seed_id)

                finally:
                    await task_done()

        # =====================================
        # Worker起動
        # =====================================
        workers = [

            asyncio.create_task(worker())

            for _ in range(MAX_CONCURRENT)
        ]

        # =====================================
        # 完了待機: キュー内のすべてのタスクが完了するまで待機する
        # =====================================
        await join_queue()

        # Worker 停止
        stop_event.set()

        for w in workers:
            w.cancel()

        try:
            await asyncio.gather(
                *workers,
                return_exceptions=True
            )
        except asyncio.CancelledError:
            # crawl_async がキャンセルされた場合でも安全に終了する
            pass

    # =====================================================
    # 完了
    # =====================================================
    elapsed = time.time() - start_time

    # プログレスバーをクリア
    print()

    print("\n" + "=" * 70)
    print(f"完了: {len(results)}ページ")
    print(f"時間: {elapsed:.1f}秒")
    print("=" * 70)

    return results


# =========================================================
# 結果表示
# =========================================================
def display_results(pages, keywords):
    """見やすくフォーマットされた検索結果を表示"""
    
    print("\n" + "=" * 160)
    print(f"検索結果: {' '.join(keywords)} ({len(pages)}件)")
    print("=" * 160)
    
    if not pages:
        print("結果なし\n")
        return
    
    # スコアが0.5を超えるもののみをフィルタリング
    filtered_pages = [p for p in pages if p.get('_score', 0) > 0.5]
    
    if not filtered_pages:
        print(f"スコア > 0.5の結果はありません。\n")
        print("全結果（トップ10）:")
        for i, page in enumerate(pages[:10], 1):
            title = page.get('title', '(no title)')[:60]
            url = page.get('url', '')[:80]
            score = page.get('_score', 0)
            print(f"[{i:2d}] {title:<60} | Score: {score:.2f} | {url}")
        return
    
    count = 0
    for page in filtered_pages:
        if count >= 50:
            break
        
        count += 1
        title = page.get('title', '(no title)')[:60]
        url = page.get('url', '')[:80]
        score = page.get('_score', 0)
        
        print(f"[{count:2d}] {title:<60} | Score: {score:.2f} | {url}")
    
    print("=" * 160 + "\n")


# =========================================================
# Main
# =========================================================
def main():

    print("=" * 70)
    print(" 非同期検索クローラー ")
    print("=" * 70)

    # 非対話モード: コマンドライン引数があれば1回だけ実行して終了する
    if len(sys.argv) > 1:

        keywords = [
            x.strip()
            for x in " ".join(sys.argv[1:]).split()
            if x.strip()
        ]

        try:
            pages = asyncio.run(crawl_async(keywords))
        except KeyboardInterrupt:
            print("\n中断されました。")
            return

        pages.sort(key=lambda x: x["_score"], reverse=True)

        display_results(pages, keywords)

        return

    while True:

        try:

            query = input("\n検索キーワード > ").strip()

            if not query:
                print("\n終了します。")
                break

            keywords = [
                x.strip()
                for x in query.split()
                if x.strip()
            ]

            pages = asyncio.run(crawl_async(keywords))

            pages.sort(key=lambda x: x["_score"], reverse=True)

            display_results(pages, keywords)

        except KeyboardInterrupt:

            print("\n\n終了します。")
            break

        except Exception as e:

            print("\nERROR:")
            print(e)


# =========================================================
# Entry
# =========================================================
if __name__ == "__main__":
    main()