# epc_CAT

This is a Python library to ingest the most updated energy performance certificates (epc) and the heating, ventilation and air conditioning (hvac) data per building.

## How to install the library?
Python 3.10 or later.

```bash
pip install epc_CAT
```

For development, from a clone of the repository: `pip install -e .`

## How to use it?
```python
import epc_CAT as epc

path = "data"

# Return the available collections.
collections = epc.available_collections()

# Download raw data in the `path: str` from the specified `collections: list`. Decide whether to `update`: bool` (True =  Do not take into account that datasets have already been downloaded). 
epc_dfs = epc.load(collections=collections, wd=path, update=False)

# Pre-process the data and merge all the energy performance certificates (epc) and the heating, ventilation and air conditioning (hvac) per building.
# It writes `{path}/ingested.parquet` and returns nothing.
epc.merge(wd=path)
```

## Authors
- Jose Manuel Broto - jmbroto@cimne.upc.edu
- Gerard Mor - gmor@cimne.upc.edu
- Míriam Méndez

## License

This project is licensed under the **EUPL v1.2**; see the `LICENSE` file.

Copyright (c) 2024 Jose Manuel Broto, Gerard Mor
