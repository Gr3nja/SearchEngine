
import asyncio
import sys
import time
import ssl
import subprocess
import os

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

    # 子プロセスでは再生成しない
    if os.environ.get("CRAWLER_CHILD") != "1":

        env = os.environ.copy()
        env["CRAWLER_CHILD"] = "1"

        subprocess.Popen(
            ["cmd", "/k", sys.executable, __file__],
            env=env,
            creationflags=subprocess.CREATE_NEW_CONSOLE
        )

        sys.exit()

# =========================================================
# 設定
# =========================================================
SEED_URLS = [
    "https://zenn.dev/",
    "https://qiita.com/",
    "https://github.com/",
    "https://ja.wikipedia.org/",
    "https://note.com/",
]

MAX_PAGES = 60
MAX_DEPTH = 1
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
# 検索URL生成
# =========================================================
def generate_search_urls(keywords):

    q = quote(" ".join(keywords))

    return [

        # DuckDuckGo HTML版
        f"https://html.duckduckgo.com/html/?q={q}",

        # GitHub
        f"https://github.com/search?q={q}",

        # Qiita
        f"https://qiita.com/search?q={q}",

        # Zenn
        f"https://zenn.dev/search?q={q}",

        # Wikipedia
        f"https://ja.wikipedia.org/w/index.php?search={q}",
    ]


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
# Crawl
# =========================================================
async def crawl_async(keywords):

    visited = set()
    visited_lock = asyncio.Lock()

    results = []

    start_time = time.time()

    stop_event = asyncio.Event()

    queue = asyncio.Queue()

    # -----------------------------------------
    # 初期URL
    # -----------------------------------------
    seed_urls = (
        SEED_URLS
        + generate_search_urls(keywords)
    )

    for s in seed_urls:
        await queue.put((
            normalize_url(s),
            0
        ))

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

                # ---------------------------------
                # queue待機
                # ---------------------------------
                # get を呼んだかどうか。キャンセル時に task_done() を誤呼び出ししないためのフラグ。
                got = False

                try:
                    try:
                        url, depth = await asyncio.wait_for(
                            queue.get(),
                            timeout=1
                        )

                        got = True

                    except asyncio.TimeoutError:
                        continue

                    except asyncio.CancelledError:
                        return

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

                    print(
                        f"[{len(results):3d}/{MAX_PAGES}] "
                        f"[{score:.2f}] "
                        f"{title[:50]:50} "
                        f"{pps:.1f} p/s"
                    )

                    # -----------------------------
                    # 最大到達
                    # -----------------------------
                    if len(results) >= MAX_PAGES:

                        stop_event.set()

                        # queueを空にする
                        while not queue.empty():

                            try:
                                queue.get_nowait()
                                queue.task_done()

                            except:
                                break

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

                                await queue.put((
                                    nl,
                                    depth + 1
                                ))

                finally:
                    if got:
                        try:
                            queue.task_done()
                        except Exception:
                            pass

        # =====================================
        # Worker起動
        # =====================================
        workers = [

            asyncio.create_task(worker())

            for _ in range(MAX_CONCURRENT)
        ]

        # =====================================
        # 完了待機
        # =====================================
        while not stop_event.is_set():

            if queue.empty():
                break

            await asyncio.sleep(0.1)

        # =====================================
        # Worker停止
        # =====================================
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

    print("\n" + "=" * 70)
    print(f"完了: {len(results)}ページ")
    print(f"時間: {elapsed:.1f}秒")
    print("=" * 70)

    return results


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

        # 結果表示
        pages.sort(key=lambda x: x["_score"], reverse=True)

        print("\n")
        print("=" * 100)
        print(f"検索結果: {' '.join(keywords)}")
        print("=" * 100)

        if not pages:
            print("\n結果なし\n")
            return

        for i, page in enumerate(pages[:20], 1):

            print(
                f"\n{i}. "
                f"[score={page['_score']:.2f}]"
            )

            print(page["title"]) 

            print(page["url"]) 

        print("\n" + "=" * 100)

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

            print("\n")
            print("=" * 100)
            print(f"検索結果: {' '.join(keywords)}")
            print("=" * 100)

            if not pages:
                print("\n結果なし\n")
                continue

            for i, page in enumerate(pages[:20], 1):

                print(
                    f"\n{i}. "
                    f"[score={page['_score']:.2f}]"
                )

                print(page["title"])

                print(page["url"])

            print("\n" + "=" * 100)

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