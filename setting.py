SEED_URLS = [
    "https://nhentai.net/search/?q={q}",
    "https://www.dlsite.com/maniax/search/=/searchstr/{q}",
    "https://www.dlsite.com/eng/search/search?searchword={q}",
    "https://www.dmm.co.jp/search/top?searchstr={q}",

    # 既存の成人向けランディングも残す（万が一のフォールバック）
    "https://www.dlsite.com/maniax/",
    "https://www.dmm.co.jp/top/",
    "https://nhentai.xxx/",
]

# デフォルトのクロール設定
MAX_PAGES = 300
MAX_DEPTH = 6
MAX_CONCURRENT = 30
MAX_LINKS = 50
TIMEOUT = 8

# ドメイン内展開を常に許可するサイト（部分マッチで判定）
ALLOW_DOMAIN_EXPANSION = [
    "dlsite.com",
    "nhentai.net",
    "nhentai.xxx",
    "dmm.co.jp",
]
