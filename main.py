
import asyncio
import sys

from crawler import crawl_async, display_results

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def main():

    print("=" * 70)
    print(" エロ専用クローラー ")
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