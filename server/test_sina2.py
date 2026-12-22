import asyncio
import sys
sys.path.insert(0, '.')
from datasources.sina import SinaDataSource, RANK_URL, HEADERS
import httpx

async def test():
    client = httpx.AsyncClient()
    # test single node
    params = {
        "page": 1,
        "num": 5,
        "sort": "changepercent",
        "asc": 0,
        "node": "new_dzxx",
        "symbol": "",
        "_s_r_a": "init",
    }
    try:
        res = await client.get(RANK_URL, params=params, headers=HEADERS, timeout=10)
        print(f"Status: {res.status_code}")
        print(f"Content (first 500 chars): {res.text[:500]}")
        data = res.json()
        print(f"Type: {type(data)}, Len: {len(data) if isinstance(data, list) else 'N/A'}")
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()
    finally:
        await client.aclose()

asyncio.run(test())
