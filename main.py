import os
import polars as pl
from utils import get_complete_socrata_dataset

data_dir = "data"
os.makedirs(data_dir, exist_ok=True)

# EPCs dataset, ingest new data
epcs = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/j6ii-t3w2.csv?",
    file = f"{data_dir}/epcs.parquet",
    limit = 1000)

def cleaning_epcs():

    mapping_epcs_columns = {
        'num_cas': 'IdFromOrganization',
         'pis': 'Floor',
         'referencia_cadastral': 'CadastralReference',
         'metres_cadastre': 'CertifiedBuiltArea',
         'any_construccio': 'YearOfConstruction',
         'us_edifici': 'MainUse',
         'qualificaci_de_consum_d': 'ConsumptionScore',
         'energia_prim_ria_no_renovable': 'PrimaryEnergyNonRenewable',
         'qualificacio_d_emissions': 'CO2EmissionsScore',
         'emissions_de_co2': 'CO2Emissions',
         'consum_d_energia_final': 'FinalEnergy',
         'vehicle_electric': 'HasElectricCar',
         'solar_termica': 'HasSolarThermalSystem',
         'solar_fotovoltaica': 'HasSolarPhotovoltaicSystem',
         'sistema_biomassa': 'HasBiomassSystem',
         'xarxa_districte': 'HasDistrictHeating',
         'energia_geotermica': 'HasGeothermalEnergy',
         'eina_de_certificacio': 'CertificationTool',
         'normativa_construcci': 'BasedOnBuildingCode',
         'tipus_terciari': 'SecondaryUse',
         'qualificaci_emissions': 'CO2EmissionsHeatingScore',
         'emissions_calefacci': 'CO2EmissionsHeating',
         'qualificaci_emissions_1': 'CO2EmissionsCoolingScore',
         'emissions_refrigeraci': 'CO2EmissionsCooling',
         'qualificaci_emissions_acs': 'CO2EmissionsDHWScore',
         'emissions_acs': 'CO2EmissionsDHW',
         'qualificaci_emissions_2': 'CO2EmissionsLightingScore',
         'emissions_enllumenament': 'CO2EmissionsLighting',
         'qualificaci_energia_calefacci': 'PrimaryEnergyNonRenewableHeatingScore',
         'energia_calefacci': 'PrimaryEnergyNonRenewableHeating',
         'qualificaci_energia': 'PrimaryEnergyNonRenewableCoolingScore',
         'energia_refrigeraci': 'PrimaryEnergyNonRenewableCooling',
         'qualificaci_energia_acs': 'PrimaryEnergyNonRenewableDHWScore',
         'energia_acs': 'PrimaryEnergyNonRenewableDHW',
         'qualificaci_energia_1': 'PrimaryEnergyNonRenewableLightingScore',
         'energia_enllumenament': 'PrimaryEnergyNonRenewableLighting',
         'qualificaci_energia_calefacci_1': 'ThermalDemandHeatingScore',
         'energia_calefacci_demanda': 'ThermalDemandHeating',
         'qualificaci_energia_2': 'ThermalDemandCoolingScore',
         'energia_refrigeraci_demanda': 'ThermalDemandCooling',
         'ventilacio_us_residencial': 'AirChangesPerHour',
         'longitud': 'LongitudeWGS84',
         'latitud': 'LatitudeWGS84',
         'rehabilitacio_energetica': 'HasBeenEnergyEfficiencyRetrofitted'
    }

    # Change the column names
    epcs = epcs.select(list(mapping_epcs_columns.keys()))
    epcs = epcs.rename(mapping_epcs_columns)

    # Check if the cadastral reference has a correct format, and avoid EPCs without it
    epcs = epcs.filter(pl.col('CadastralReference').str.contains(r"^[a-zA-Z0-9]{14,}$"))
    # Coarce the cadastral reference to the building level
    epcs.insert_column(0, pl.Series('DwellingCadastralReference', epcs['CadastralReference'].str.head(n=20)))
    # Coarce the cadastral reference to the building level
    epcs.insert_column(0,pl.Series('BuildingCadastralReference', epcs['CadastralReference'].str.head(n=14)))
    # Coarce the cadastral reference to the building island level
    epcs.insert_column(0, pl.Series('BuildingIslandCadastralReference', epcs['CadastralReference'].str.head(n=8)))

    epcs.columns
    list(epcs2['zona_climatica'].unique())
    epcs2['codi_poblacio'].unique()
    epcs2['referencia_cadastral']
    (epcs[''])

# Envelope characteristics dataset
envelopes = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/725p-iafq.csv?",
    file = f"{data_dir}/envelopes.parquet",
    limit = 1000)

# HVAC systems characteristics dataset
hvacs = get_complete_socrata_dataset(
    url=f"https://analisi.transparenciacatalunya.cat/resource/cmnw-duhh.csv?",
    file=f"{data_dir}/hvacs.parquet",
    limit=1000)
