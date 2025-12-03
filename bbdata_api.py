
import requests
import os
import pandas as pd
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

'''
# BBData Helpers
'''
class ApiError(Exception):
  """An API Error Exception"""

  def __init__(self, status):
      self.status = status

  def __str__(self):
      return "APIError: status={}".format(self.status)
    

'''
# BBData API class
'''
class BBDataAPI:
  def __init__(self, userId=os.environ.get('BBDATA_USERID'), secret=os.environ.get('BBDATA_KEY')):
    self.headers = {'bbuser': userId, 'bbtoken': secret}

  # Get list of sensors from BBData
  def get_sensors_list(self):
    try:
      resp = requests.get('https://bbdata.smartlivinglab.ch/objects', headers=self.headers)

      objects = resp.json()

      sensors = []

      for obj in objects:
        sensors.append((obj['id'], obj['name']))

      return sensors
    except Exception as e:
      print("Error getting sensors list:", e)
      return []
    
  # Synchronous method to fetch data for a single sensor
  def __fetch_data(self, sensor_id, start, end):
      url = f'https://bbdata.smartlivinglab.ch/objects/{sensor_id}/values?from={start}&to={end}'
      
      response = requests.get(url, headers=self.headers)
      
      if response.status_code == 200:
        data = response.json()
        return pd.DataFrame(data)
      else:
        print("Error fetching data for sensor", sensor_id)
        print(response.text)
        return pd.DataFrame()

  # Multithreaded method to fetch data for all sensor IDs in a given time range
  def __get_data(self, sensor_ids, start, end):
    # Define a function that wraps __fetch_data with additional parameters
    def fetch_data_wrapper(sensor_id):
      return self.__fetch_data(sensor_id, start, end)

    # Use ThreadPoolExecutor to fetch data concurrently
    with ThreadPoolExecutor() as executor:
      results = list(executor.map(fetch_data_wrapper, sensor_ids))
    
    return results

  # Synchronous method to get data for all sensors in an experiment -- Build 1-week chunks to avoid timeouts and speed everything up even further
  def get_sensors_data(self, sensor_ids=[], start_datetime=None, end_datetime=None, id_name_map={}):
    # Helper to generate week-long chunks
    def week_chunks(start, end):
      while start < end:
        chunk_end = min(start + timedelta(days=7), end)
        yield start.isoformat(), chunk_end.isoformat()
        start = chunk_end

    # Fetch data for each time chunk in parallel (each using __get_data internally)
    def fetch_chunk(start_iso, end_iso):
      return self.__get_data(sensor_ids, start_iso, end_iso)

    # Parallel execution over chunks
    results_json = []
    with ThreadPoolExecutor(max_workers=4) as executor:
      futures = executor.map(lambda r: fetch_chunk(*r), week_chunks(start_datetime, end_datetime))
      for result in futures:
        results_json.extend(result)  # Flatten all chunked results

    # Combine data into a single DataFrame
    df = pd.DataFrame()
    for i, sensor_df in enumerate(results_json):
      df1 = pd.DataFrame(sensor_df)
      if df1.empty:
        continue
      
      df1['sensor'] = id_name_map.get(sensor_ids[i], sensor_ids[i])
      df = pd.concat([df, df1], ignore_index=True)

    df = df.drop(columns=["objectId", "comment"], errors="ignore")

    try:
        df = df[["sensor", "timestamp", "value"]]
    except:
        pass

    return df