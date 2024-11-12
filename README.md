# epc_CAT
```python
import epc_CAT


path = "data"

collections = epc_CAT.available_collections()
raw_data = epc_CAT.download(collections=collections, wd=path,update=False)
result = epc_CAT.merge(wd=path)
```


## Authors
- Jose Manuel Broto - jmbroto@cimne.upc.edu
- Gerard Mor - gmor@cimne.upc.edu
  
Copyright (c) 2024 Jose Manuel Broto, Gerard Mor
