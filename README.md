# epc_CAT

This is a Python library to ingest the most updated energy performance certificates (epc) and the heating, ventilation and air conditioning (hvac) data per building.

## How to install the library?
1. Download the repository in your own system: git clone
2. Use the virtualenv where you want to install the library
3. Install setuptools: pip install setuptools
4. Create the library: python setup.py sdist
5. Install library: pip install dist/epc_cat-1.0.0.tar.gz

## How to use it?
```python
import epc_CAT as epc

path = "data"

# Return the available collections.
collections = epc.available_collections()

# Download raw data in the `path: str` from the specified `collections: list`. Decide whether to `update`: bool` (True =  Do not take into account that datasets have already been downloaded). 
epc_dfs = epc.load(collections=collections, wd=path, update=False)

# # Pre-process the data and merge all the energy performance certificates (epc) and the heating, ventilation and air conditioning (hvac) per building
# result = epc_CAT.merge(wd=path)
```

## Authors
- Jose Manuel Broto - jmbroto@cimne.upc.edu
- Gerard Mor - gmor@cimne.upc.edu
- Míriam Méndez - miriam.mendez.serrano@estudiantat.upc.edu

Copyright (c) 2024 Jose Manuel Broto, Gerard Mor
