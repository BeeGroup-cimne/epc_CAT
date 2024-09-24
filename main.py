import os
from utils import get_complete_socrata_dataset, cleaning_epcs, cleaning_envelopes, cleaning_hvacs

data_dir = "/home/gmor/Nextcloud2/Beegroup/data/epc_CAT/"
os.makedirs(data_dir, exist_ok=True)

# EPCs dataset, ingest new data
epcs = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/j6ii-t3w2.csv?",
    file = f"{data_dir}/epcs.parquet",
    limit = 1000,
    update = False)

# HVAC systems characteristics dataset
hvacs = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/cmnw-duhh.csv?",
    file=f"{data_dir}/hvacs.parquet",
    limit=1000,
    update = False)

# Envelope characteristics dataset
envelopes = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/725p-iafq.csv?",
    file = f"{data_dir}/envelopes.parquet",
    limit = 1000,
    update = False)

epcs = cleaning_epcs(df=epcs)
envelopes = cleaning_envelopes(df=envelopes, epcs=epcs)
hvacs = cleaning_hvacs(df=hvacs)

# epcs = integrate_envelopes_to_epcs(epcs, envelopes)
# epcs = integrate_hvacs_to_epcs(epcs, hvacs)