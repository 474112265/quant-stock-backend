import asyncio
import sys
sys.path.insert(0, '.')
from datasources.sina import SinaDataSource

async def test():
    ds = SinaDataSource(0)
    try:
        result = await ds._fetch_all_industry_stocks()
        print('Total industries:', len(result))
        total_stocks = sum(len(v) for v in result.values())
        print('Total stocks:', total_stocks)
        for k, v in list(result.items())[:3]:
            print(f'  {k}: {len(v)} stocks')
            if v:
                s = v[0]
                print(f'    sample: name={s.get("name")} changepercent={s.get("changepercent")}')
    except Exception as e:
        print('Error:', e)
        import traceback
        traceback.print_exc()

asyncio.run(test())
