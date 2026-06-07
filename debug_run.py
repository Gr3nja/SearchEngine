import asyncio
import json
from crawler import crawl_async

async def main():
    pages = await crawl_async(["百合"]) 
    print(json.dumps(pages, ensure_ascii=False, indent=2))

if __name__ == '__main__':
    asyncio.run(main())
