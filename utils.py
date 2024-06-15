import requests
import polars as pl
from io import StringIO
import os

def get_page_socrata_dataset(url, limit, df=None):

    r = requests.get(url)
    while r.status_code != 200:
        r = requests.get(url)

    r.encoding = 'utf-8'
    sample_df = pl.read_csv(StringIO(r.text), n_rows=1)
    schema = {col: pl.Utf8 for col in sample_df.columns}

    df_ = pl.read_csv(StringIO(r.text), schema_overrides=schema)

    if len(df_) < limit:
        next_ = False
    else:
        next_ = True
    if len(df_)>0:
        if df is not None and len(df)>0:
            # Ensure both DataFrames have the same schema
            for col in df.columns:
                if col not in df_.columns:
                    df_ = df_.with_column(pl.lit(None).alias(col).cast(pl.Utf8))
            for col in df_.columns:
                if col not in df.columns:
                    df = df.with_column(pl.lit(None).alias(col).cast(pl.Utf8))
            df_ = df.vstack(df_)
    else:
        df_ = df

    return {'df': df_, 'continue': next_}


def get_complete_socrata_dataset(url, file, limit):

    offset = 0
    url = f"{url}$select=:*, *&$order=:updated_at"

    if os.path.exists(file):
        print(f"Reusing the already downloaded data, loading the dataset...")
        df = pl.read_parquet(file)
        last_date = df.select(pl.col(':updated_at').max()).to_numpy()[0][0]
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

    result['df'] = result['df'].unique(subset=[':id'])
    result['df'].write_parquet(file)

    return result['df']
