import asyncio
import sys
sys.path.insert(0, '.')
import httpx

RANK_URL = "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://vip.stock.finance.sina.com.cn/",
}

async def test():
    client = httpx.AsyncClient(headers=HEADERS, timeout=15.0)
    
    # test 1: industry node
    print("=== Test 1: new_dzxx (electronics info) ===")
    try:
        params = {"page": 1, "num": 3, "sort": "changepercent", "asc": 0, "node": "new_dzxx", "symbol": "", "_s_r_a": "init"}
        res = await client.get(RANK_URL, params=params)
        print(f"Status: {res.status_code}")
        print(f"Content: {res.text[:300]}")
    except Exception as e:
        print(f"Error: {e}")
    
    # test 2: sh_a
    print("\n=== Test 2: sh_a (Shanghai A) ===")
    try:
        params = {"page": 1, "num": 3, "sort": "changepercent", "asc": 0, "node": "sh_a", "symbol": "", "_s_r_a": "init"}
        res = await client.get(RANK_URL, params=params)
        print(f"Status: {res.status_code}")
        print(f"Content: {res.text[:300]}")
    except Exception as e:
        print(f"Error: {e}")
    
    await client.aclose()

asyncio.run(test())
