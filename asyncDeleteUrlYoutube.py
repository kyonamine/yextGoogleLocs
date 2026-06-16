import aiohttp
import asyncio
import pandas as pd
import os

async def asyncDeleteUrlYoutube(locationIds, headers):
    df = pd.DataFrame(columns=['Google Location ID', 'Field', 'API Response Code'])
    os.write(1, f"{len(locationIds)} location(s) to clear url_youtube\n".encode())

    async with aiohttp.ClientSession() as session:
        tasks = [
            delete_single_url_youtube(session, loc_id, headers, df)
            for loc_id in locationIds
        ]
        await asyncio.gather(*tasks)
    return df

async def delete_single_url_youtube(session, location_id, headers, df):
    url = f"https://mybusinessbusinessinformation.googleapis.com/v1/locations/{location_id}/attributes?attributeMask=attributes%2Furl_youtube"
    body = {
        "attributes": [
            {
                "name": "attributes/url_youtube",
                "uriValues": [],
                "values": [True]
            }
        ],
        "name": f"locations/{location_id}/attributes"
    }
    async with session.patch(url, headers=headers, json=body) as r_info:
        response = r_info.status
        os.write(1, f"{location_id} got {response}\n".encode())
        df.loc[len(df)] = [location_id, 'url_youtube', response]
