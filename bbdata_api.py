import os
import requests
import pandas as pd
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed


class ApiError(Exception):
    def __init__(self, status):
        self.status = status
    def __str__(self):
        return f"APIError: status={self.status}"


class BBDataAPI:
    def __init__(self, userId=None, secret=None, max_workers=20):
        self.userId = userId or os.environ.get('BBDATA_USERID')
        self.secret = secret or os.environ.get('BBDATA_KEY')
        self.max_workers = max_workers

        self.session = requests.Session()
        self.session.headers.update({
            'bbuser': self.userId,
            'bbtoken': self.secret
        })

    # ----------------------------------------------------------------------
    def get_sensors_list(self):
        try:
            resp = self.session.get('https://bbdata.smartlivinglab.ch/objects', timeout=15)
            resp.raise_for_status()
        except Exception as e:
            print("Error getting sensors list:", e)
            return []

        return [(obj['id'], obj['name']) for obj in resp.json()]

    # ----------------------------------------------------------------------
    def __fetch_data(self, sensor_id, start_iso, end_iso):
        url = f'https://bbdata.smartlivinglab.ch/objects/{sensor_id}/values'
        params = {"from": start_iso, "to": end_iso}

        try:
            r = self.session.get(url, params=params, timeout=20)
            r.raise_for_status()
            return sensor_id, pd.DataFrame(r.json())
        except Exception:
            return sensor_id, pd.DataFrame()

    # ----------------------------------------------------------------------
    def __get_data(self, sensor_ids, start_iso, end_iso):
        results = []
        futures = {}

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            for sid in sensor_ids:
                f = executor.submit(self.__fetch_data, sid, start_iso, end_iso)
                futures[f] = sid

            for f in as_completed(futures):
                sid, df = f.result()
                results.append((df, sid))

        return results

    # ----------------------------------------------------------------------
    @staticmethod
    def __week_chunks(start_dt, end_dt):
        start = start_dt
        while start < end_dt:
            chunk_end = min(start + timedelta(days=7), end_dt)
            yield start.isoformat(), chunk_end.isoformat()
            start = chunk_end

    # ----------------------------------------------------------------------
    def get_sensors_data(self, sensor_ids=[], start_datetime=None, end_datetime=None, id_name_map={}):
        if not sensor_ids:
            return pd.DataFrame()

        chunks = list(self.__week_chunks(start_datetime, end_datetime))
        results_json = []

        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [
                executor.submit(self.__get_data, sensor_ids, start_iso, end_iso)
                for (start_iso, end_iso) in chunks
            ]

            for f in as_completed(futures):
                results_json.extend(f.result())

        # Combine results
        all_dfs = []
        for sensor_df, sensor_id in results_json:
            if sensor_df.empty:
                continue
            sensor_df["sensor"] = id_name_map.get(sensor_id, sensor_id)
            all_dfs.append(sensor_df)

        if not all_dfs:
            return pd.DataFrame()

        df = pd.concat(all_dfs, ignore_index=True)
        df = df.drop(columns=["objectId", "comment"], errors="ignore")

        try:
            df = df[["sensor", "timestamp", "value"]]
        except Exception:
            pass

        return df
    


import asyncio
import aiohttp
import pandas as pd
import os
import ujson
from datetime import timedelta
from tqdm.asyncio import tqdm # Progress bar for async

class BBDataAPIAsync:
    def __init__(self, userId=None, secret=None, max_concurrency=40):
        self.userId = userId or os.environ.get('BBDATA_USERID')
        self.secret = secret or os.environ.get('BBDATA_KEY')
        self.max_concurrency = max_concurrency
        self.headers = {'bbuser': self.userId, 'bbtoken': self.secret}
        self.base_url = 'https://bbdata.smartlivinglab.ch/objects'

    async def fetch_chunk(self, session, sem, sid, s_iso, e_iso, sname): # Removed pbar
        url = f'{self.base_url}/{sid}/values'
        params = {"from": s_iso, "to": e_iso}
        
        async with sem:
            try:
                async with session.get(url, params=params, timeout=60) as resp:
                    if resp.status == 200:
                        data = await resp.json(loads=ujson.loads)
                        if not data: return None
                        
                        df = pd.DataFrame(data)
                        df["sensor"] = sname
                        if "timestamp" in df.columns:
                            df["timestamp"] = pd.to_datetime(df["timestamp"])
                            return df[["sensor", "timestamp", "value"]]
            except Exception as e:
                # print(f"Error fetching {sid}: {e}") # Optional: for debugging
                return None
        return None

    async def run_download(self, sensor_ids, start_dt, end_dt, id_name_map, max_days=30, out_file="data.parquet"):
        sem = asyncio.Semaphore(self.max_concurrency)
        
        # 1. Prepare work items
        work_items = []
        curr = start_dt
        while curr < end_dt:
            c_end = min(curr + timedelta(days=max_days), end_dt)
            s_iso, e_iso = curr.isoformat(), c_end.isoformat()
            for sid in sensor_ids:
                work_items.append((sid, s_iso, e_iso, id_name_map.get(sid, sid)))
            curr = c_end

        async with aiohttp.ClientSession(headers=self.headers) as session:
            # 2. Create tasks WITHOUT passing a pbar
            tasks = [
                self.fetch_chunk(session, sem, sid, s_iso, e_iso, sname) 
                for sid, s_iso, e_iso, sname in work_items
            ]
            
            # 3. tqdm.gather does all the progress bar work for you!
            results = await tqdm.gather(*tasks, desc="Downloading Data")

        # 4. Filter and Save
        valid_dfs = [df for df in results if df is not None and not df.empty]
        if valid_dfs:
            print(f"Combining {len(valid_dfs)} chunks...")
            pd.concat(valid_dfs, ignore_index=True).to_parquet(out_file, engine='pyarrow')
            print(f"✅ Success: {out_file}")
        else:
            print("❌ No data retrieved.")

# Usage:
# api = BBDataAPIAsync(max_concurrency=50)
# asyncio.run(api.run_download(ids, start, end, mapping))