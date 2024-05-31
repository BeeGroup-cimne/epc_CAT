import requests
import pandas as pd
from io import StringIO
import os

def get_page_socrata_dataset(url, limit, df=None):

    r = requests.get(url)
    while r.status_code != 200:
        r = requests.get(url)

    r.encoding = 'utf-8'
    df_ = pd.read_csv(StringIO(r.text), sep=",", encoding="utf-8", low_memory=False)

    if len(df_.index) < limit:
        next_ = False
    else:
        next_ = True
    if df is not None:
        df_ = df.append(df_)

    return {'df': df_, 'continue': next_}


def get_complete_socrata_dataset(url, file, limit):
    offset = 0
    url = f"{url}$select=:*, *&$order=:updated_at"
    if os.path.exists(file):
        print(f"Reusing the already downloaded data, loading the dataset...")
        df = pd.read_csv(file, sep="\t")
        last_date = max(df[':updated_at'])
        url = f"{url}&$where=:updated_at > '{last_date}'"
    else:
        df = None

    print(f"Downloading dataset from {offset + 1} to {offset + limit}")
    result = get_page_socrata_dataset(f"{url}&$limit={limit}&$offset={offset}", limit, df=df)
    del df

    while result['continue']:
        offset += limit
        print(f"\tfrom {offset + 1} to {offset + limit}")
        result = get_page_socrata_dataset(f"{url}&$limit={limit}&$offset={offset}", limit, df=result['df'])

    result['df'].drop_duplicates(subset=[':id'],keep="last",inplace=True)
    result['df'].to_csv(file, sep="\t", index=False)

    return result['df']
