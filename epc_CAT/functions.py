import os
from epc_CAT import utils

endpoints = {
    'epcs':f"https://analisi.transparenciacatalunya.cat/resource/j6ii-t3w2.csv?", # https://analisi.transparenciacatalunya.cat/Energia/Certificats-d-efici-ncia-energ-tica-d-edificis/j6ii-t3w2/data_preview
    'hvacs':f"https://analisi.transparenciacatalunya.cat/resource/cmnw-duhh.csv?", 
    'envelopes':f"https://analisi.transparenciacatalunya.cat/resource/725p-iafq.csv?" # https://analisi.transparenciacatalunya.cat/Energia/Certificats-d-efici-ncia-energ-tica-d-edificis-tan/725p-iafq/data_preview
}


def available_collections():
    collections = ['epcs','hvacs','envelopes']
    return collections


def load(collections=None, wd='data',update=False):
    if collections == None:
        collections = available_collections()
    elif 'epcs' not in collections:
        collections = ['epcs'] + collections
    results = {}
    
    os.makedirs(wd,exist_ok=True)
    for idx, collec in enumerate(collections):    
        results[collec] = utils.get_complete_socrata_dataset(
            url=endpoints[collec],
            file=f"{wd}/{collec}.parquet",
            limit=50000,
            update = update)
        if collec == 'epcs':
            results[collec] = utils.cleaning_epcs(results[collec])
        elif collec == 'envelopes':
            results[collec] = utils.cleaning_envelopes(results[collec], epcs = results['epcs'])
        elif collec == 'hvacs':
            results[collec] = utils.cleaning_hvacs(results[collec])
    return results



def merge(wd='data'):
    # Check all data exists
    collections = available_collections()
    results = [None] * len(collections)
    
    for idx, collec in enumerate(collections):
        print(collec)
        if not os.path.exists(f"{wd}/{collec}.parquet"):
            inp = input(f"{wd}/{collec}.parquet not found. Do you want to download it? (Y/n) ")
            if inp == "Y":
                results[idx] = utils.get_complete_socrata_dataset(
                    url=endpoints[collec],
                    file=f"{wd}/{collec}.parquet",
                    limit=50000,
                    update = True)
            else:
                print("Data not integrated")
                return
        else:
            results[idx] = utils.get_complete_socrata_dataset(
                    url=endpoints[collec],
                    file=f"{wd}/{collec}.parquet",
                    limit=50000,
                    update = False)
        
    epcs = utils.cleaning_epcs(df=results[0])
    envelopes = utils.cleaning_envelopes(df=results[2], epcs=epcs)
    hvacs = utils.cleaning_hvacs(df=results[1])
    # os.makedirs("clean",exist_ok=True)
    # epcs.write_parquet("clean/epcs.parquet")
    # envelopes.write_parquet("clean/envelopes.parquet")
    # hvacs.write_parquet("clean/hvacs.parquet")
    epcs = utils.integrate_envelopes_to_epcs(epcs, envelopes)
    epcs = utils.integrate_hvacs_to_epcs(epcs, hvacs)
    epcs.write_parquet(f"{wd}/ingested.parquet")
    return epcs