import aiohttp
import asyncio
import pandas as pd
import os

async def asyncDeleteLocations(locationIds, headers):
    df = pd.DataFrame(columns=['Google Location ID', 'API Response Code'])
    os.write(1, f"{len(locationIds)} location(s) to delete\n".encode())

    async with aiohttp.ClientSession() as session:
        tasks = [
            delete_single_location(session, loc_id, headers, df)
            for loc_id in locationIds
        ]
        await asyncio.gather(*tasks)
    return df

async def delete_single_location(session, location_id, headers, df):
    # DELETE https://mybusinessbusinessinformation.googleapis.com/v1alpha/{name=locations/*}
    url = f"https://mybusinessbusinessinformation.googleapis.com/v1alpha/locations/{location_id}"
    async with session.delete(url, headers=headers) as r_info:
        response = r_info.status
        os.write(1, f"{location_id} got {response}\n".encode())
        df.loc[len(df)] = [location_id, response]
