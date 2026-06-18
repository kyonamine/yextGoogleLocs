import aiohttp
import asyncio
import pandas as pd
import os

async def asyncDeleteUriAttribute(locationIds, headers, attribute_name):
    df = pd.DataFrame(columns=['Google Location ID', 'Field', 'API Response Code'])
    os.write(1, f"{len(locationIds)} location(s) to clear {attribute_name}\n".encode())

    async with aiohttp.ClientSession() as session:
        tasks = [
            delete_single_uri_attribute(session, loc_id, headers, df, attribute_name)
            for loc_id in locationIds
        ]
        await asyncio.gather(*tasks)
    return df

async def asyncDeleteUrlYoutube(locationIds, headers):
    return await asyncDeleteUriAttribute(locationIds, headers, 'url_youtube')

async def asyncDeleteUrlWhatsapp(locationIds, headers):
    return await asyncDeleteUriAttribute(locationIds, headers, 'url_whatsapp')

async def delete_single_uri_attribute(session, location_id, headers, df, attribute_name):
    url = f"https://mybusinessbusinessinformation.googleapis.com/v1/locations/{location_id}/attributes?attributeMask=attributes%2F{attribute_name}"
    body = {
        "attributes": [
            {
                "name": f"attributes/{attribute_name}",
                "uriValues": [],
                "values": [True]
            }
        ],
        "name": f"locations/{location_id}/attributes"
    }
    async with session.patch(url, headers=headers, json=body) as r_info:
        response = r_info.status
        os.write(1, f"{location_id} got {response}\n".encode())
        df.loc[len(df)] = [location_id, attribute_name, response]
