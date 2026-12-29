import aiohttp
import asyncio
import pandas as pd

async def localPostGet(googleAccountNum, externalId, headers):
    baseApi = f'https://mybusiness.googleapis.com/v4/accounts/{googleAccountNum}/locations/{externalId}/localPosts'
    params = {'pageSize': '100'}
    allPosts = []
    async with aiohttp.ClientSession() as session:
        while True:
            async with session.get(baseApi, headers=headers, params=params) as r_info:
                responseCode = r_info.status
                # An error on any page fails the whole location, so we never delete from a partial list
                if responseCode != 200:
                    if responseCode == 404:
                        return 'Could not find location ' + str(externalId)
                    elif responseCode == 401:
                        return 'Need authorization token for ' + str(externalId) + '!'
                    return 'Failed for ' + str(externalId)

                response = await r_info.json()

            allPosts.extend(response.get('localPosts', []))
            nextPageToken = response.get('nextPageToken')
            if not nextPageToken:
                break
            params['pageToken'] = nextPageToken

    if not allPosts:
        return 'No localPosts for ' + str(externalId)

    return pd.DataFrame(allPosts)
