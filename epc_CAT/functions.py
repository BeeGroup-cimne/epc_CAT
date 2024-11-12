import os
import utils

endpoints = {
    'epcs':f"https://analisi.transparenciacatalunya.cat/resource/j6ii-t3w2.csv?",
    'hvacs':f"https://analisi.transparenciacatalunya.cat/resource/cmnw-duhh.csv?",
    'envelopes':f"https://analisi.transparenciacatalunya.cat/resource/725p-iafq.csv?"
}


def available_collections():
    collections = ['epcs','hvacs','envelopes']
    print(','.join(collections))

    return collections


def download_data(collections=None, wd='data',update=False):
    if collections == None:
        collections = available_collections()
    results = [None] * len(collections)
    
    os.makedirs(wd,exist_ok=True)
    for idx, collec in enumerate(collections):    
        results[idx] = utils.get_complete_socrata_dataset(
            url=endpoints[collec],
            file=f"{wd}/{collec}.parquet",
            limit=1000,
            update = update)
    return results



def integrate_data(wd='data'):
    # Check all data exists
    collections = available_collections()
    results = [None] * len(collections)
    
    for idx, collec in enumerate(collections):
        if not os.path.exists(f"{wd}/{collec}.parquet"):
            inp = input(f"{wd}/{collec}.parquet not found. Do you want to download it? Y/n")
            if inp == "Y":
                results[idx] = utils.get_complete_socrata_dataset(
                    url=endpoints[collec],
                    file=f"{wd}/{collec}.parquet",
                    limit=1000,
                    update = True)
            else:
                print("Data not integrated")
                return
        else:
            results[idx] = utils.get_complete_socrata_dataset(
                    url=endpoints[collec],
                    file=f"{wd}/{collec}.parquet",
                    limit=1000,
                    update = True)
        
    epcs = utils.cleaning_epcs(df=results[0])
    envelopes = utils.cleaning_envelopes(df=results[2], epcs=results[0])
    hvacs = utils.cleaning_hvacs(df=results[1])

    epcs = utils.integrate_envelopes_to_epcs(epcs, envelopes)
    epcs = utils.integrate_hvacs_to_epcs(epcs, hvacs)
    
    return epcs

integrate_data()