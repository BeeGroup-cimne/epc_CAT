# epc_CAT

This is a Python library to ingest the most updated energy performance certificates (epc) and the heating, ventilation and air conditioning (hvac) data per building.

## How to install the library?
1. Download the repository in your own system: git clone

2. Create library: python setup.py sdist

3. Install library: pip install dist/epc_CAT-0.0.3.tar.gz

## How to use it?
```python
import epc_CAT

path = "data"

# Return the available collections.
collections = epc_CAT.available_collections()

# Download raw data in the `path: str` from the specified `collections: list`. Decide whether to `update`: bool` (True =  Do not take into account that datasets have already been downloaded). 
raw_data = epc_CAT.download(collections=collections, wd=path,update=False)

# Pre-process the data and merge all the energy performance certificates (epc) and the heating, ventilation and air conditioning (hvac) per building
result = epc_CAT.merge(wd=path)
```

## Authors
- Jose Manuel Broto - jmbroto@cimne.upc.edu
- Gerard Mor - gmor@cimne.upc.edu
- Míriam Méndez - miriam.mendez.serrano@estudiantat.upc.edu

Copyright (c) 2024 Jose Manuel Broto, Gerard Mor
