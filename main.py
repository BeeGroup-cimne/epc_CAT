import os
from utils import get_complete_socrata_dataset
import pandas as pd

data_dir = "data"
os.makedirs(data_dir, exist_ok=True)

# EPCs dataset
epcs = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/j6ii-t3w2.csv?",
    file = f"{data_dir}/epcs.csv",
    limit = 100000)

# Envelope characteristics dataset
envelopes = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/725p-iafq.csv?",
    file = f"{data_dir}/envelopes.csv",
    limit = 100000)

# HVAC systems characteristics dataset
hvacs = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/cmnw-duhh.csv?",
    file=f"{data_dir}/hvacs.csv",
    limit=100000)
