import requests
import polars as pl
from io import StringIO
import os
import glob
import shutil
import time
import numpy as np

def get_page_socrata_dataset(url, params, max_retries=10):
    """
    Download one page of a Socrata dataset. All the columns are read as strings.
    Failed requests are retried, waiting a bit longer after each attempt.
    :param url: Socrata CSV endpoint of the dataset.
    :param params: SoQL query parameters ($select, $where, $order, $limit...).
    :param max_retries: number of attempts before raising an error.
    :return: DataFrame with the rows of the page (empty when there are no more rows).
    """
    for attempt in range(1, max_retries + 1):
        try:
            r = requests.get(url, params=params, timeout=300)
            if r.status_code == 200:
                r.encoding = 'utf-8'
                return pl.read_csv(StringIO(r.text), infer_schema=False)
            print(f"\tHTTP {r.status_code}, retrying ({attempt}/{max_retries})...")
        except requests.RequestException as e:
            print(f"\t{e}, retrying ({attempt}/{max_retries})...")
        time.sleep(5 * attempt)
    raise RuntimeError(f"Could not download {url} with {params}")


def get_complete_socrata_dataset(url, file, limit, update=True):
    """
    Download a complete Socrata dataset paging by the row identifier (:id), so every page takes
    the same time wherever it is in the dataset. Each page is saved to `{file}.parts/` as soon as
    it is downloaded: if the download is interrupted, calling the function again resumes it.
    When all the pages are downloaded, they are merged into `file` and the parts are removed.
    If `file` already exists, it is reused and, if `update` is True, only the rows modified after
    its last `:updated_at` are downloaded and added.
    :return: DataFrame with the dataset (all the columns as strings).
    """
    where = None
    if os.path.exists(file):
        print(f"Reusing the already downloaded data, loading the dataset...")
        df = pl.read_parquet(file)
        if not update:
            return df
        last_date = df.select(pl.col(':updated_at').max()).item()
        where = f":updated_at > '{last_date}'"
    else:
        df = None

    parts_dir = f"{file}.parts"
    os.makedirs(parts_dir, exist_ok=True)
    parts = sorted(glob.glob(f"{parts_dir}/part_*.parquet"))
    n_parts = len(parts)
    last_id = None
    if parts:
        last_id = pl.read_parquet(parts[-1], columns=[':id'])[':id'][-1]
        print(f"Resuming the download after {n_parts} already downloaded pages...")

    print(f"Downloading dataset from {n_parts * limit + 1} to {(n_parts + 1) * limit}")
    while True:
        conditions = [c for c in [where, f":id > '{last_id}'" if last_id else None] if c]
        params = {'$select': ':*, *', '$order': ':id', '$limit': limit}
        if conditions:
            params['$where'] = ' AND '.join(conditions)
        page = get_page_socrata_dataset(url, params)
        if len(page) == 0:
            break
        page.write_parquet(f"{parts_dir}/part_{n_parts:05d}.parquet")
        n_parts += 1
        last_id = page[':id'][-1]
        if len(page) < limit:
            break
        print(f"\tfrom {n_parts * limit + 1} to {(n_parts + 1) * limit}")

    if n_parts > 0:
        new = pl.read_parquet(f"{parts_dir}/part_*.parquet")
        df = new if df is None else pl.concat([df, new], how='diagonal_relaxed')
        df = df.unique(subset=[':id'])
        df.write_parquet(f"{file}.tmp")
        os.replace(f"{file}.tmp", file)
    shutil.rmtree(parts_dir)
    return df


def cleaning_epcs(df):
    """
    Mapping EPCs columns define the name and dtype of each original column. In addition,
    it provides a validation schema depending on the dtype of each column.
    :param df:
    :return:
    """
    mapping_epcs_columns = {
        'num_cas': {
            'name': 'IdFromOrganization',
            'dtype': pl.Utf8
        },
        'referencia_cadastral': {
            'name': 'CadastralReference',
            'dtype': pl.Utf8,
            'required': True
        },
        'data_entrada': {
            'name': 'Date',
            'dtype': pl.Utf8,
            'required': True
        },
        'metres_cadastre': {
            'name': 'CertificateBuiltArea',
            'dtype': pl.Float32,
            'validation': {
                'min': 0,
                'max': 100000,
                'default': None
            }
        },
        'any_construccio': {
            'name': 'YearOfConstruction',
            'dtype': pl.Int16
        },
        'us_edifici': {
            'name': 'MainUse',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'Vivienda individual en bloque de viviendas': 'ResidentialDwelling',
                    'Bloc d\'habitatges plurifamiliar': 'ResidentialMultiFamilyBuilding',
                    'Bloque de viviendas plurifamiliar': 'ResidentialMultiFamilyBuilding',
                    'Vivienda unifamiliar': 'ResidentialSingleFamilyBuilding',
                    'Terciario': 'TertiaryBuilding',
                    'Bloque de viviendas': 'ResidentialMultiFamilyBuilding',
                    'Terciari': 'TertiaryBuilding',
                    'Habitatge individual en bloc d\'habitatges': 'ResidentialDwelling',
                    'Bloc d\'habitatges': 'ResidentialMultiFamilyBuilding',
                    'Habitatge unifamiliar': 'ResidentialSingleFamilyBuilding'
                },
                'default': None
            },
            'required': True
        },
        'qualificaci_de_consum_d': {
            'name': 'Total__PrimaryNonRenewableRate',
            'dtype': pl.Utf8,
            'required': True
        },
        'energia_prim_ria_no_renovable': {
            'name': 'Total__PrimaryNonRenewableIntensity',
            'dtype': pl.Float32,
            'required': True
        },
        'metres_cadastre': {
            'name': 'BuiltArea',
            'dtype': pl.Float32,
            'required': False
        },
        'qualificacio_d_emissions': {
            'name': 'Total__CO2EmissionsRate',
            'dtype': pl.Utf8,
            'required': True
        },
        'emissions_de_co2': {
            'name': 'Total__CO2Emissions',
            'dtype': pl.Float32,
            'required': True
        },
        'consum_d_energia_final': {
            'name': 'Total__EnergyConsumptionIntensity',
            'dtype': pl.Float32,
            'required': True
        },
        'vehicle_electric': {
            'name': 'HasElectricCar',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
        'solar_termica': {
            'name': 'HasSolarThermalSystem',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
        'solar_fotovoltaica': {
            'name': 'HasSolarPhotovoltaicSystem',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
        'sistema_biomassa': {
            'name': 'HasBiomassSystem',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
        'xarxa_districte': {
            'name': 'HasDistrictHeating',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
        'energia_geotermica': {
            'name': 'HasGeothermalEnergy',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
        'eina_de_certificacio': {
            'name': 'CertificationTool',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'CE3x': 'CE3X'
                }
            }
        },
        'normativa_construcci': {
            'name': 'RelatedBuildingCode',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    '0': None
                },
                'default': None
            }
        },
        'tipus_terciari': {
            'name': 'SecondaryUse',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'Local': 'Other',
                    'Esportiu': 'Sports',
                    'Educación': 'Education',
                    'Restauración': 'FoodAndDrinks',
                    'Altres': 'Other',
                    'Otros': 'Other',
                    'Oficines': 'Office',
                    'Comerç': 'Commercial',
                    'Cultural': 'Culture',
                    'Comercio': 'Commercial',
                    'Deportivo': 'Sports',
                    'Educació': 'Education',
                    'Oficines en edifici industrial': 'Office',
                    'Comercial': 'Commercial',
                    'Restauració': 'FoodAndDrinks',
                    'Oficinas': 'Office',
                    'Hotel': 'Hotel',
                    'Sanidad': 'Healthcare',
                    'Oficinas en edificio industrial': 'Office',
                    'Sanitat': 'Healthcare'
                },
                'default': None
            }
        },
        'qualificaci_emissions': {
            'name': 'Heating__CO2EmissionsRate',
            'dtype': pl.Utf8
        },
        'emissions_calefacci': {
            'name': 'Heating__CO2Emissions',
            'dtype': pl.Float32
        },
        'qualificaci_emissions_1': {
            'name': 'Cooling__CO2EmissionsRate',
            'dtype': pl.Utf8
        },
        'emissions_refrigeraci': {
            'name': 'Cooling__CO2Emissions',
            'dtype': pl.Float32
        },
        'qualificaci_emissions_acs': {
            'name': 'DHW__CO2EmissionsRate',
            'dtype': pl.Utf8
        },
        'emissions_acs': {
            'name': 'DHW__CO2Emissions',
            'dtype': pl.Float32
        },
        'qualificaci_emissions_2': {
            'name': 'Lighting__CO2EmissionsRate',
            'dtype': pl.Utf8
        },
        'emissions_enllumenament': {
            'name': 'Lighting__CO2Emissions',
            'dtype': pl.Float32
        },
        'qualificaci_energia_calefacci': {
            'name': 'Heating__PrimaryNonRenewableRate',
            'dtype': pl.Utf8
        },
        'energia_calefacci': {
            'name': 'Heating__PrimaryNonRenewableIntensity',
            'dtype': pl.Float32
        },
        'qualificaci_energia': {
            'name': 'Cooling__PrimaryNonRenewableRate',
            'dtype': pl.Utf8
        },
        'energia_refrigeraci': {
            'name': 'Cooling__PrimaryNonRenewableIntensity',
            'dtype': pl.Float32
        },
        'qualificaci_energia_acs': {
            'name': 'DHW__PrimaryNonRenewableRate',
            'dtype': pl.Utf8
        },
        'energia_acs': {
            'name': 'DHW__PrimaryNonRenewableIntensity',
            'dtype': pl.Float32
        },
        'qualificaci_energia_1': {
            'name': 'Lighting__PrimaryNonRenewableRate',
            'dtype': pl.Utf8
        },
        'energia_enllumenament': {
            'name': 'Lighting__PrimaryNonRenewableIntensity',
            'dtype': pl.Float32
        },
        'qualificaci_energia_calefacci_1': {
            'name': 'Heating__ThermalDemandRate',
            'dtype': pl.Utf8
        },
        'energia_calefacci_demanda': {
            'name': 'Heating__ThermalDemandIntensity',
            'dtype': pl.Float32
        },
        'qualificaci_energia_2': {
            'name': 'Cooling__ThermalDemandRate',
            'dtype': pl.Utf8
        },
        'energia_refrigeraci_demanda': {
            'name': 'Cooling__ThermalDemandIntensity',
            'dtype': pl.Float32
        },
        'ventilacio_us_residencial': {
            'name': 'AirChangesPerHour',
            'dtype': pl.Float32
        },
        'longitud': {
            'name': 'LongitudeWGS84',
            'dtype': pl.Float32,
            'validation': {
                'min': 0.1,
                'max': 3.4,
                'default': None
            }
        },
        'latitud': {
            'name': 'LatitudeWGS84',
            'dtype': pl.Float32,
            'validation': {
                'min': 40.4,
                'max': 42.9,
                'default': None
            }
        },
        'rehabilitacio_energetica': {
            'name': 'EnergyEfficiencyRetrofittedBuilding',
            'dtype': pl.Boolean,
            'validation': {
                'mapping': {
                    'SI': True,
                    'NO': False
                },
                'default': None
            }
        },
    }

    df = filter_and_map(df, mapping_epcs_columns)

    # Check if the cadastral reference has a correct format, and avoid df without it
    df = df.filter(pl.col('CadastralReference').str.contains(r"^[a-zA-Z0-9]{14,}$"))

    # Coarce the cadastral reference to the building level
    df = df.with_columns(
        pl.when(df["CadastralReference"].str.len_chars() == 20)
        .then(df["CadastralReference"].str.slice(0, 20))
        .otherwise(np.nan)
        .alias("BuildingSpaceCadastralReference")
    )
    # Coarce the cadastral reference to the building level
    df.insert_column(0, pl.Series('BuildingCadastralReference', df['CadastralReference'].str.head(n=14)))
    # Coarce the cadastral reference to the building island level
    df.insert_column(0, pl.Series('BuildingIslandCadastralReference', df['CadastralReference'].str.head(n=8)))

    return df

def CTE2023_max_transmittance_per_element(spanishClimateZoneWinter, commercialUse=False):
    """
    Data extracted from https://www.codigotecnico.org/pdf/Documentos/HE/DcmHE.pdf
    :param spanishClimateZoneWinter:
    :param commercialUse:
    :return:
    """
    mult = 1
    if commercialUse:
        mult = 1.5
    if spanishClimateZoneWinter not in ['alpha','A','B','C','D','E']:
        raise ValueError('Spanish climate zone not supported')

    limits = {
        'AirContactEnvelope': {'alpha':0.8, 'A': 0.7, 'B': 0.56, 'C': 0.49, 'D': 0.41, 'E': 0.37},
        'AirContactRoof': {'alpha':0.55, 'A': 0.5, 'B': 0.44, 'C': 0.4, 'D': 0.35, 'E': 0.33},
        'NonHabitableAreaContactEnvelope': {'alpha':0.9, 'A': 0.8, 'B': 0.75, 'C': 0.7, 'D': 0.65, 'E': 0.59},
        'TerrainContactEnvelope': {'alpha':0.9, 'A': 0.8, 'B': 0.75, 'C': 0.7, 'D': 0.65, 'E': 0.59},
        'IndoorEnvelope': {'alpha':0.9, 'A': 0.8, 'B': 0.75, 'C': 0.7, 'D': 0.65, 'E': 0.59},
        'Window': {'alpha': 3.2*mult, 'A': 2.7*mult, 'B': 2.3*mult, 'C': 2.1*mult, 'D': 1.8*mult, 'E': 1.8*mult},
        'Door': {'alpha':5.7, 'A': 5.7, 'B': 5.7, 'C': 5.7, 'D': 5.7, 'E': 5.7}
    }

    return {k: v[spanishClimateZoneWinter] for k, v in limits.items()}

def cleaning_envelopes(df, epcs):
    """
    Mapping and validate the building envelope characteristics dataset of the EPCs.
    :param df:
    :return:
    """
    mapping_envelopes_columns = {
        'num_cas': {
            'name': 'IdFromOrganization',
            'dtype': pl.Utf8,
            'required': True
        },
        'tipus_tancament': {
            'name': 'BuildingEnvelopeType',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'Puente térmico encuentro de fachada con solera': 'ThermalBridge',
                    'Esquina hacia el exterior': 'ThermalBridge',
                    'Separación No Habitable': 'NonHabitableAreaContactEnvelope',
                    'Trobada de fa�ana amb forjat': 'ThermalBridge',
                    'PILLAR': 'ThermalBridge',
                    'UNION_SOLERA_PAREDEXT': 'ThermalBridge',
                    'ESQUINA_CONVEXA_FORJADO': 'ThermalBridge',
                    'Pilar en Esquina': 'ThermalBridge',
                    "Cantonada entrant de faC'anes": 'ThermalBridge',
                    'Puente térmico encuentro de fachada con cubierta': 'ThermalBridge',
                    'Encuentro de fachada con suelo en contacto con el aire': 'ThermalBridge',
                    'Encuentro de fachada con solera': 'ThermalBridge',
                    'ESQUINA_CONCAVA_CERRAMIENTO': 'ThermalBridge',
                    'Frente de forjado': 'ThermalBridge',
                    'Encuentro de fachada con voladizo': 'ThermalBridge',
                    'Trobada de fa�ana amb coberta': 'ThermalBridge',
                    'Jamba': 'ThermalBridge',
                    'Puente térmico lineal Capialzado en huecos': 'ThermalBridge',
                    "Cantonada sortint de faC'anes": 'ThermalBridge',
                    'Buit de finestra': 'Window',
                    'Alfeizar': 'ThermalBridge',
                    'Hueco de ventana': 'Window',
                    'Esquina': 'ThermalBridge',
                    'Fachada': 'AirContactEnvelope',
                    'Esquina hacia el interior': 'ThermalBridge',
                    'UNION_CUBIERTA': 'ThermalBridge',
                    'Puente térmico lineal Jamba en huecos': 'ThermalBridge',
                    'Trobada de façana amb forjat': 'ThermalBridge',
                    'Muro Contacto Terreno': 'TerrainContactEnvelope',
                    "Trobada de faC'ana amb forjat": 'ThermalBridge',
                    'ParticionInteriorHorizontal': 'IndoorEnvelope',
                    'Puente térmico lineal Dintel en huecos': 'ThermalBridge',
                    'ESQUINA_CONVEXA_CERRAMIENTO': 'ThermalBridge',
                    'Dintel': 'ThermalBridge',
                    'Trobada de fa�ana amb solera': 'ThermalBridge',
                    'Trobada de façana amb voladís': 'ThermalBridge',
                    'FRENTE_FORJADO': 'ThermalBridge',
                    'Contorno de hueco': 'ThermalBridge',
                    'Adiabatico': 'IndoorEnvelope',
                    'Puente térmico encuentro de fachadas en esquina entrante': 'ThermalBridge',
                    'Cantonada entrant de façanes': 'ThermalBridge',
                    'Cantonada sortint de fa�anes': 'ThermalBridge',
                    'Trobada de fa�ana amb volad�s': 'ThermalBridge',
                    'HUECO_VENTANA': 'Window',
                    'Hueco': 'Window',
                    'Pilar integrado en fachada': 'ThermalBridge',
                    'Encuentro de fachada con cubierta': 'ThermalBridge',
                    'Puente térmico lineal pilares integrados en fachadas': 'ThermalBridge',
                    'Encuentro de fachada con forjado': 'ThermalBridge',
                    'Suelo': 'AirContactEnvelope',
                    'Cubierta': 'AirContactRoof',
                    'Caja de Persiana': 'ThermalBridge',
                    'Esquina entrante de fachadas': 'ThermalBridge',
                    'Esquina saliente de fachadas': 'ThermalBridge',
                    'Lucernario': 'Window',
                    'Trobada de façana amb coberta': 'ThermalBridge',
                    'Cantonada sortint de façanes': 'ThermalBridge',
                    "Trobada de faC'ana amb solera": 'ThermalBridge',
                    'ParticionInteriorVertical': 'IndoorEnvelope',
                    'Puente térmico encuentro de fachada con forjado': 'ThermalBridge',
                    'Muro Exterior': 'AirContactEnvelope',
                    "Trobada de faC'ana amb coberta": 'ThermalBridge',
                    'Puente térmico encuentro de fachadas en esquina saliente': 'ThermalBridge',
                    'Puente térmico lineal Alfeizar en huecos': 'ThermalBridge',
                    'Puente térmico encuentro de fachada con suelo en contacto con el aire': 'ThermalBridge',
                    'Cantonada entrant de fa�anes': 'ThermalBridge',
                    'Pilar': 'ThermalBridge',
                    'Trobada de façana amb solera': 'ThermalBridge'
                },
                'default': None,
                'printFaultyMappings': True
            },
            'required': True
        },
        'superficie_tancament': {
            'name': 'ElementArea',
            'dtype': pl.Float32
        },
        'orientacio_tancament': {
            'name': 'ElementOrientation',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'Est': 'E',
                    'Noreste':'NE',
                    'Este': 'E',
                    'S': 'S',
                    'Sud-est': 'SE',
                    'Sud-oest': 'SO',
                    'Noroeste': 'NO',
                    'E': 'E',
                    'O': 'O',
                    'Sud': 'S',
                    'Sureste': 'SE',
                    'SO': 'SO',
                    'Suroeste': 'SO',
                    'Nord': 'N',
                    'N': 'N',
                    'Nord-est': 'NE',
                    'NE': 'NE',
                    'Oeste': 'O',
                    'SE': 'SE',
                    'NO': 'NO',
                    'Oest': 'O',
                    'Sudoeste': 'SO',
                    'Sur': 'S',
                    'Nord-oest': 'NO',
                    'Norte': 'N'
                },
                'default': None,
                'printFaultyMappings': True
            },
            'required': True
        },
        'transmitancia_tancament': {
            'name': 'Transmittance',
            'dtype': pl.Float32,
            'required': True
        },
        'mode_obtencio_transmitancia': {
            'name': 'TransmittanceCalculationMethod',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'PorDefecto': "ByDefault",
                    'Estimado': "Estimated",
                    'Usuario': "DefinedByUser"
                },
                'default': None
            }
        },
        'factor_solar_tancament': {
            'name': 'SolarFactor',
            'dtype': pl.Float32
        },
        'mode_obtencio_factor_solar': {
            'name': 'SolarFactorCalculationMethod',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'PorDefecto': "ByDefault",
                    'Estimado': "Estimated",
                    'Usuario': "DefinedByUser"
                },
                'default': None
            }
        },
        'longitud_tancament': {
            'name': 'ElementLength',
            'dtype': pl.Float32
        }
    }

    df = filter_and_map(df, mapping_envelopes_columns)

    validate_fields = [
        {
            "filter": pl.col("BuildingEnvelopeType") == "AirContactEnvelope",
            "validate": [
                {"Transmittance": {"min": 0.05, "max": 6, 'coarce': False}}#,
                #{"ElementArea": {"min": 0.05, "max": 1000, 'coarce': False}}
            ]
        },
        {
            "filter": pl.col("BuildingEnvelopeType") == "AirContactRoof",
            "validate": [
                {"Transmittance": {"min": 0.05, "max": 6, 'coarce': False}}#,
                #{"ElementArea": {"min": 0.05, "max": 1000, 'coarce': False}}
            ]
        },
        {
            "filter": pl.col("BuildingEnvelopeType") == "IndoorEnvelope",
            "validate": [
                {"Transmittance": {"min": 0.05, "max": 6, 'coarce': False}}#,
                #{"ElementArea": {"min": 0.05, "max": 1000, 'coarce': False}}
            ]
        },
        {
            "filter": pl.col("BuildingEnvelopeType") == "ThermalBridges",
            "validate": [
                {"Transmittance": {"min": 0.05, "max": 6, 'coarce': False}}#,
                #{"ElementLength": {"min": 0.0, "max": 1000, 'coarce': False}},
                #{"ElementArea": {"min": 0.0, "max": 100, 'coarce': False}}
            ]
        },
        {
            "filter": pl.col("BuildingEnvelopeType") == "TerrainContactEnvelope",
            "validate": [
                {"Transmittance": {"min": 0.05, "max": 6, 'coarce': False}}#,
                #{"ElementArea": {"min": 0.05, "max": 1000, 'coarce': False}}
            ]
        },
        {
            "filter": pl.col("BuildingEnvelopeType") == "NonHabitableAreaContactEnvelop",
            "validate": [
                {"Transmittance": {"min": 0.05, "max": 6, 'coarce': False}}#,
                #{"ElementArea": {"min": 0.05, "max": 1000, 'coarce': False}}
            ]
        },
        {
            "filter": pl.col("SolarFactor") == 0.0,
            "validate": [
                {"SolarFactor": None}
            ]
        },
        {
            "filter": pl.col("SolarFactor") < 0.0,
            "validate": [
                {"SolarFactor": pl.col("SolarFactor") * pl.lit(-1.0)}
            ]
        },
        {
            "filter": pl.col("BuildingEnvelopeType") == "Window",
            "validate": [
                {"Transmittance": {"min": 0.1, "max": 12, 'coarce': False}},
                {"SolarFactor": {"min": 0, "max": 1, 'coarce': True}}#,
                #{"ElementArea": {"min": 0.05, "max": 150, 'coarce': False}}
            ]
        }
    ]

    df = validate_fields_df(df, validate_fields)

    df = df.join(epcs[['IdFromOrganization','BuiltArea','MainUse']],on='IdFromOrganization')

    return df


def cleaning_hvacs(df):
    """
    Mapping and validate the HVACs characteristics dataset of the EPCs.
    :param df:
    :return:
    """
    mapping_hvacs_columns = {
        'num_cas': {
            'name': 'IdFromOrganization',
            'dtype': pl.Utf8,
            'required': True
        },
        'it_gen_tipus': {
            'name': 'SystemType',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'ACS_ calentador de butano Ariston': 'Boiler',
                    'ATW-ACS-DV300': 'HeatPump',
                    'AHW-060HCDS1': 'HeatPump',
                    'Expansi�n directa bomba de calor aire-agua': 'HeatPump',
                    'ACS Ecoenergies': 'UrbanEnergyNetwork',
                    'caldera llenya': 'Boiler',
                    'Escalfador elèctric consultes': 'Resistance',
                    'Caldera Thema Condens': 'CondensingBoiler',
                    'CALDERA MIXTA': 'Boiler',
                    'ROCA NEOBIT 24/24F': 'Boiler',
                    'CALDERA 1': 'Boiler',
                    'Unidad exterior expansión directa aire-aire partido': 'HeatPump',
                    'Unitat climatitzadora, sistema tot aire de cabal constant': 'HeatPump',
                    'PUHZ-SW160 YKA': 'HeatPump',
                    'Caldera VAILLANT Ecotec Plus 486/5‐5': 'Boiler',
                    'RAM-53NYP3E & TAW-190RHC P1 - hab3': 'HeatPump',
                    'Caldera de condensación de GN': 'CondensingBoiler',
                    'Xarxa de districte': 'UrbanEnergyNetwork',
                    'Escalfador electric': 'Resistance',
                    'Unidad exterior en expansión directa': 'HeatPump',
                    'Previsió generació ACS': 'HeatPump',
                    'Caldera mixta combustión baja temperatura': 'Boiler',
                    'Máquina frigorífica - Caudal Ref. Variable': 'HeatPump',
                    'M�quina frigor�fica - Caudal Ref. Variable': 'HeatPump',
                    'AQ-RU 160': 'HeatPump',
                    'Sistema de generación alimentado por red de distrito RED2': 'UrbanEnergyNetwork',
                    'BAELUC B30 - BLCDAE500A': 'HeatPump',
                    'AEROMAX 100L': 'HeatPump',
                    'Aerotèrmia BAXI': 'HeatPump',
                    'PUHZ-SW200VAA': 'HeatPump',
                    '13 termos elèctrics de 2.2 kW': 'Resistance',
                    '5 un. Ochsner IWP': 'HeatPump',
                    'Aero ACS': 'HeatPump',
                    'Susbtitució': 'Boiler',
                    "Equip compacte d'aire condicionat (PTAC)": 'HeatPump',
                    'Caldera EstC!ndar': 'Boiler',
                    'ETA HACK 350': 'Boiler',
                    'EHST20C_VM2D': 'HeatPump',
                    'Caldera mixta gas (Saunier Duval)+ acumulador 150l': 'Boiler',
                    'Termo P1': 'Resistance',
                    'VIV P3 P2 1': 'HeatPump',
                    'BIOMASSA': 'Boiler',
                    'Aerotermia ACS - HYDRO KIT ARNH04GK3A4 x2': 'HeatPump',
                    'Termo Efecte Joule': 'Resistance',
                    'SAUNIER DUVAL 80 L': 'Resistance',
                    '01': 'Resistance',
                    'ERGA086EV + EHVX08S18E6V': 'HeatPump',
                    'VRV': 'HeatPump',
                    'ARNH018GK1A4': 'HeatPump',
                    'Booster ACS': 'Resistance',
                    'B1-PB-2': 'HeatPump',
                    'ACS ELEC': 'Resistance',
                    'Thermor aerotermia': 'HeatPump',
                    'WH-UD16HE5': 'HeatPump',
                    'Alezio S 8MR': 'HeatPump',
                    'Caldera CondensaciC3n': 'CondensingBoiler',
                    'ACS P2-1': 'HeatPump',
                    'B1-PB-4': 'HeatPump',
                    'Equipo aerotermia': 'HeatPump',
                    'B3-P2-3': 'HeatPump',
                    'BiomasaPellet': 'Boiler',
                    'KIT-ADC12': 'HeatPump',
                    'Mitsubishi ATW-ACS-DV200': 'HeatPump',
                    'TERMO ELECTRICO': 'Resistance',
                    'Aerotermia centralitzada': 'HeatPump',
                    'HEATANK-V4-AIHD-200L': 'HeatPump',
                    '300RDN3-F1': 'HeatPump',
                    'TERMO ED 01': 'Resistance',
                    'TERMOELECTRICO': 'Resistance',
                    'TERMO ACS 150L': 'Resistance',
                    'HIDROKIT': 'HeatPump',
                    'Ariston NUOS EVO A+ 110WH': 'HeatPump',
                    'Caldera mixta combustión de biomasa': 'Boiler',
                    'Bomba de calor ACS': 'HeatPump',
                    'Unidad exterior expansión directa aire-aire VRF': 'HeatPump',
                    'Ampliación caldera existente': 'Boiler',
                    'ACS termo eléctrico Contra 28l': 'Resistance',
                    'AE260TNWTEH/EU': 'HeatPump',
                    'AQUATHERM MULTIHYBRID': 'HeatPump',
                    '130L': 'CondensingBoiler',
                    'ERLA14DV3+UI EBBX16D6V': 'HeatPump',
                    'BSLDDS500A/BAESOL B30': 'HeatPump',
                    'ACS DESPI 2': 'HeatPump',
                    '2x Ariston NUOS 80 EVO': 'HeatPump',
                    'Termo Eléctrico 15 l': 'Resistance',
                    'condensacion': 'CondensingBoiler',
                    'BAXI V580': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC P3 - hab1': 'HeatPump',
                    'VIV P2 P1 1': 'HeatPump',
                    'Ariston Nuos Evo A+ 150': 'HeatPump',
                    'Producció ACS': 'Resistance',
                    'Aerotermia Baxi': 'HeatPump',
                    'SistemaUnizona bomba de calor en calor': 'HeatPump',
                    'SistemaMultizonaExpDirecta bomba de calor en calor': 'HeatPump',
                    'ELECTRICIDAD': 'Resistance',
                    'AEROTERMIA ACS': 'HeatPump',
                    'gas': 'Boiler',
                    'LG ARUM220LTE5+ARUM260LTE5': 'HeatPump',
                    'Caldera GN': 'Boiler',
                    'AOHD 40': 'HeatPump',
                    'ZRUN030GSS0 + ARNH18GK 041223': 'HeatPump',
                    'Aero': 'HeatPump',
                    'CALDERA FER PX G-N - producción ACS': 'Boiler',
                    'Termoacumulador elèctric': 'Resistance',
                    'Emisor eléctrico para calefacción': 'Resistance',
                    'Termos eléctricos': 'Resistance',
                    'Calentador de gas': 'Boiler',
                    'AEROTERMIA CENTRALIZADA LG': 'HeatPump',
                    'Hidrokit-ERST20D-VM2D_suma-7ud': 'HeatPump',
                    'CALENTADOR 200L': 'Resistance',
                    'Hidrokit Daikin': 'HeatPump',
                    'KIT-ADC16': 'HeatPump',
                    'BAXI / Platinum BC iPlus V200 8MR': 'HeatPump',
                    'THERMOR Aeromax VM150': 'HeatPump',
                    'Aerotermia Midea': 'HeatPump',
                    'AEROTERMIA SUZ-SWM60VA': 'HeatPump',
                    'ACS ELECETRICO': 'Resistance',
                    'AO SMITH G31': 'Boiler',
                    'Bomba de calor per a ACS': 'HeatPump',
                    'CLADERAGAS NOMES ACS': 'Boiler',
                    'Aerotermia baxi': 'HeatPump',
                    'termo': 'Resistance',
                    'B1-P2-1': 'HeatPump',
                    'Viessman Vitoplex 100': 'CondensingBoiler',
                    'Homologada como Baja Temperatura': 'Boiler',
                    'Caldera_Biomasa': 'Boiler',
                    'Lumelco QTON': 'HeatPump',
                    'Escalfador instantani atmosfèric': 'Boiler',
                    'B1-P2-3': 'HeatPump',
                    'Enfriadora': 'HeatPump',
                    'Caldera Baja Temperatura': 'Boiler',
                    'Eléctrico con recuperación de calor': 'HeatPump',
                    'AEROTERIA ACS': 'HeatPump',
                    'VIV P1 P5 2': 'HeatPump',
                    'BOMBA DE CALOR PLATINUM BCiPLUS V200 8MR': 'HeatPump',
                    'De Dietrich Alezio SV200/11': 'HeatPump',
                    'Acumulador electrico': 'Resistance',
                    'Aerotèrmia HITACHI': 'HeatPump',
                    'PUMY-P250YNW-A1': 'HeatPump',
                    'ACS BIOMASA': 'Boiler',
                    'THERMOR AEROMAX 100L': 'HeatPump',
                    'FE 120 BM, SAUNIER DUVAL': 'Resistance',
                    'Caldera mixta eléctrica': 'Resistance',
                    'caldera': 'Boiler',
                    'AEROTERMIA 3-1': 'HeatPump',
                    'ARUM300-4': 'HeatPump',
                    'aerotermia Vaillant aro therm VW115A': 'HeatPump',
                    'PLACAS SOLARES ACS': 'Solar',
                    'Termo eléctrico Fleck 50': 'Resistance',
                    'Calentador agua': 'Boiler',
                    'PUMY-SP112VKM': 'HeatPump',
                    'BC Mitsubishi QAHV-N560YA-HPB': 'HeatPump',
                    'BAETANC WE B30': 'HeatPump',
                    'Caldera Biomassa': 'Boiler',
                    'ACS ZRUN030': 'HeatPump',
                    'Termo elèctric 5 kW': 'Resistance',
                    'Caldera mixta combustión de condensación': 'CondensingBoiler',
                    'Aerotermia GREE MARINA SP 185 Bomba de calor': 'HeatPump',
                    '100L': 'HeatPump',
                    'KIT-ADC07JE5C': 'HeatPump',
                    'ARUM300-1': 'HeatPump',
                    'Calderes mixtes calefacció': 'Boiler',
                    'BdC Aerotérmica': 'HeatPump',
                    'Platinum BC iPlus V200 Smart 6': 'HeatPump',
                    'VIV P2 P7 2': 'HeatPump',
                    'Caldera Estàndar': 'Boiler',
                    'Caldera Butano': 'Boiler',
                    'Expansión directa aire-aire bomba de calor': 'HeatPump',
                    'Bomba de calor alta temperatura': 'HeatPump',
                    'ARUM180LTE5': 'HeatPump',
                    'Equipo de rendimiento constante': 'HeatPump',
                    'B3-PB-1': 'HeatPump',
                    'AERO': 'HeatPump',
                    'B2-PB-3': 'HeatPump',
                    'HIDROBOX EHSC-VM2D': 'HeatPump',
                    'Escalfadors instantanis': 'Boiler',
                    'B2-PB-4': 'HeatPump',
                    'Termo electrico': 'Resistance',
                    'Caldera gas': 'Boiler',
                    'ACS Mitsubishi - ATW-ACS-DV200': 'HeatPump',
                    'Termo 50 litros': 'Resistance',
                    'Termo': 'Resistance',
                    'ACUMULADOR': 'Resistance',
                    'DAIKIN EKHWS300D3V3': 'HeatPump',
                    'SistemaUnizona bomba solo frio': 'HeatPump',
                    'Caldera_Estandar o convencional': 'Boiler',
                    'Geotermia THERMIA DIPLOMAT INVERTER M': 'HeatPump',
                    'Caldera gas butà': 'Boiler',
                    "Equip d'ACS Aerotèrmia": 'HeatPump',
                    'Acumulador ACS-Bomba calor': 'HeatPump',
                    'Caldera eica o de combustible': 'Resistance',
                    'Caldera Mixta a gas': 'Boiler',
                    'LG ARUM160LTE5': 'HeatPump',
                    'Combustible': 'UnknownSystem',
                    'AEROMAX 100': 'HeatPump',
                    'Caldera pellets': 'Boiler',
                    'Bomba de calor reverisible bibloc E01': 'HeatPump',
                    'Aerotermia BAXI': 'HeatPump',
                    'Caldera Gas Condensación': 'CondensingBoiler',
                    'NUOS PLUS': 'HeatPump',
                    'VIV P2 P2 1': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC P2 - hab3': 'HeatPump',
                    'CALDERA DE CONDENSACIÓ': 'CondensingBoiler',
                    'EBVX11S23D6V': 'HeatPump',
                    'DE DIETRICH MCA 90': 'CondensingBoiler',
                    'Escalfador Elèctric': 'Resistance',
                    'DE DIETRICH HM 159 ME': 'Boiler',
                    'Thermor Aeromax Split 2': 'HeatPump',
                    'EHST20C-VM2C 200L': 'HeatPump',
                    'Caldera de gasoil existent': 'Boiler',
                    'Bomba de calor': 'HeatPump',
                    'CONJUNT ARUM160LTE +ARUM241LTE': 'HeatPump',
                    'Bomba de calor aerotèrmia': 'HeatPump',
                    '1º1º': 'Resistance',
                    'Hidrokit-ERST20D-VM2D_suma-5ud': 'HeatPump',
                    'TERMO ELÉCTRICO': 'Resistance',
                    'termo elèctric de BAXI model V510 (150 litres)': 'Resistance',
                    'Fujitsu Aquatermic Multi-Hybrid': 'HeatPump',
                    'BAESOL BSL500': 'HeatPump',
                    'MONOBLOC LOGIK AOWD 36': 'HeatPump',
                    'ARUM280LTE6': 'HeatPump',
                    'HU091MR U44': 'HeatPump',
                    'Caudal de refrigerante variable (VRF)': 'HeatPump',
                    'AEROTERMIA MITSUBISHI INDUSTRIES (LUMELCO)': 'HeatPump',
                    'Termoelectricidad': 'Resistance',
                    'MultizonaConductos solo frio': 'HeatPump',
                    'EFI AQ-R 180': 'HeatPump',
                    'AEROPACK MURAL AI EXTENSA 10 - ACS': 'HeatPump',
                    'HN0913T NK0': 'HeatPump',
                    'Hidrokit ARNH08GK3A4': 'HeatPump',
                    '0': 'HeatPump',
                    'FAGOR 50 L': 'Resistance',
                    'PWFY-P100VM-E-BU (B)': 'HeatPump',
                    'Caldera elèctrica o de combustible': 'Boiler',
                    'ERLA14DV3 + EBVX16S23D6V': 'HeatPump',
                    'Aerotermia ACS': 'HeatPump',
                    'BdC DE DIETRICH': 'HeatPump',
                    'Acumulador elèctric 500 litres': 'Resistance',
                    'Caldera de gasoil': 'Boiler',
                    'Calentador': 'Boiler',
                    'WH-UD12HES + WH-ADC1216H6E5C': 'HeatPump',
                    'Termo Eléctrico': 'Resistance',
                    'Termo 50L': 'Resistance',
                    'Panasonic Aquarea KIT WH-SF12F6E5': 'HeatPump',
                    'Expansión directa bomba de calor aire-agua': 'HeatPump',
                    'ExpansiC3n directa bomba de calor aire-agua': 'HeatPump',
                    'TERMO ELÈCTRIC 100L': 'Resistance',
                    'PUMY P112': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC P1 - hab1': 'HeatPump',
                    'Termoelèctric 2': 'Resistance',
                    'B3-P1-1': 'HeatPump',
                    'Caldera Saunier': 'Boiler',
                    'SAUNIER CONDENS 35': 'CondensingBoiler',
                    'Termoacumulador': 'Resistance',
                    'CARRIER 61AF 030-105': 'HeatPump',
                    'CALDERA COMUNITARIA': 'Boiler',
                    'ARISTON PRO B 200 V': 'HeatPump',
                    'ALTHERMA EHVX08S18E6V + ERGA08EV': 'HeatPump',
                    '12 calderas individuales E1 escalera 3': 'Boiler',
                    'BC BAELUC W B30 130L': 'HeatPump',
                    'Haier HP300SU': 'HeatPump',
                    'NIBE model S1155-12': 'HeatPump',
                    'VIV P1 P5 3': 'HeatPump',
                    'DHC DISTRICLIMA': 'UrbanEnergyNetwork',
                    'Acumulador 150L': 'Resistance',
                    'Caldera ACS eléctrica': 'Resistance',
                    'Termo enorme': 'Resistance',
                    'Caldera Wolf': 'Boiler',
                    'FDCW71VNX-A': 'HeatPump',
                    'HAIER': 'HeatPump',
                    'Hidrokit ACS': 'HeatPump',
                    'Aerotermia - monobloc': 'HeatPump',
                    'Hidrokit': 'HeatPump',
                    'Caldera gasoil': 'Boiler',
                    'Caldera ondensación': 'CondensingBoiler',
                    'Paneles solares': 'Solar',
                    'Nova GEotèrmia': 'HeatPump',
                    'AEROTERMIA PUHZ-SW75VAA': 'HeatPump',
                    'Aerotermo - Midea - RSJ-15/190RDN3-F': 'HeatPump',
                    '30 BdC individuals': 'HeatPump',
                    'TERMO ACUULADOR DE 100L': 'Resistance',
                    'BC BAELUCW B30 130L': 'HeatPump',
                    'Aerotermia-MITSUBISHI': 'HeatPump',
                    'ACS P1-2': 'HeatPump',
                    'Bdc': 'HeatPump',
                    'Aerotermia Aquatermic HT': 'HeatPump',
                    'Multisplit': 'HeatPump',
                    'Caldera condensació': 'CondensingBoiler',
                    'AEROTERMIA - HIDROKIT': 'HeatPump',
                    'Caldera mixta combustión de condensación': 'CondensingBoiler',
                    'Caldera mixta combusti�n de condensaci�n': 'CondensingBoiler',
                    'Bomba de calor Kosner KCA V4.1 300l': 'HeatPump',
                    'Panasonic Aquarea KIT-WXC09H3E5': 'HeatPump',
                    'Aerotermia Mitsubishi': 'HeatPump',
                    'AEROTERMIA-HIDROKIT': 'HeatPump',
                    'Caldera estandard': 'Boiler',
                    'WH-UDZ09KE5 + KIT-ADC09K3E5': 'HeatPump',
                    'Junkers ED6-2S': 'Boiler',
                    'Termo 100l': 'Resistance',
                    'Bomba de calor por conductos de aire': 'HeatPump',
                    'ERLA16DV': 'HeatPump',
                    'BAXI PLATINUM BC iPLUS V200': 'Boiler',
                    'KIT-ADC07': 'HeatPump',
                    'PUHZ-SW75VAA +ERST20D-VM2D': 'HeatPump',
                    'Bomba Calor': 'HeatPump',
                    'BC ACS 200 iR290-BAXI': 'HeatPump',
                    'TERMO elèctric habitatge 6e 2a': 'Resistance',
                    'CA-1': 'Resistance',
                    'Equipo expansión directa aire-agua sólo calor': 'HeatPump',
                    'Aerotermia general': 'HeatPump',
                    'Caldera de apoyo': 'Boiler',
                    'Escalfacor BAR': 'Resistance',
                    'Caldera ACS': 'Boiler',
                    'Bomba de Calor Geotérmica': 'HeatPump',
                    'Caldera de condensació': 'CondensingBoiler',
                    'VIV P3 P3 2': 'HeatPump',
                    'LG ARNH08GK3A4': 'HeatPump',
                    'Cldera': 'Boiler',
                    'PWFY-P100VM-E-BU': 'Resistance',
                    'Acs': 'Resistance',
                    'AQUAREA DHW 200l': 'Resistance',
                    'VIV P2 PB 2': 'HeatPump',
                    'Calentador a gas': 'Boiler',
                    'Caldera Viessmann Vitoplex 300': 'Boiler',
                    'Geotermoia': 'HeatPump',
                    'AEROTERMIA ACS+CLIMATITZACIO': 'HeatPump',
                    'Calentador eléctrico': 'Resistance',
                    'B2-P2-3': 'Resistance',
                    'Equip ACS_Aerotèrmia': 'HeatPump',
                    'Maquina frigorC-fica': 'HeatPump',
                    'Bomba de calor DAITSU HT AIHD 18': 'HeatPump',
                    'Astella': 'Boiler',
                    'BdC aire aigua': 'HeatPump',
                    'TermoElectric': 'Resistance',
                    'AQUE-120-V3': 'HeatPump',
                    'VIV P3 P3 1': 'HeatPump',
                    'EQUIP ACS': 'Boiler',
                    'termo eléctrico Ariston 49l': 'Resistance',
                    'Aerotermia - De Dietrich ALEZIO S V200 8 MR': 'HeatPump',
                    'AS1': 'HeatPump',
                    'CALDERA ECOTHERM 28': 'Boiler',
                    'b1': 'HeatPump',
                    'Bomba de Calor - Caudal Ref. Variable': 'HeatPump',
                    'Caldera Baxi Roca': 'Boiler',
                    'ACS fototèrmia': 'Resistance',
                    'CALDERRA GAS ACS+CALEF': 'Boiler',
                    'VM 150': 'HeatPump',
                    'Resistència elèctrica': 'Resistance',
                    'ATW-ACS -WPS300': 'HeatPump',
                    'CALDERA 2': 'Boiler',
                    'Caldera HeatMaster 85 TC': 'Boiler',
                    'Bomba de calor aire-agua': 'HeatPump',
                    'Caldera calefacción eléctrica': 'Resistance',
                    'BdC NRK 150': 'HeatPump',
                    'agua': 'UnknownSystem',
                    'Bomba de calor BAXI BC SPLIT 300L': 'HeatPump',
                    'Bomba de Calor': 'HeatPump',
                    'VIV P3 P6 2': 'HeatPump',
                    'HN0913T.NK0 200l': 'HeatPump',
                    "Bomab de calor d'aerotèrmia": 'HeatPump',
                    'B1-P1-1': 'HeatPump',
                    'Aerotèrmia (part proporcional)': 'HeatPump',
                    'KIT-ADC09': 'HeatPump',
                    'ARNH18GK1A4': 'HeatPump',
                    'E-SD 100 ES C3': 'Resistance',
                    'BC BAELUC B30 500L': 'Boiler',
                    'Calentador elèctric': 'Resistance',
                    'VIV P1 P4 2': 'HeatPump',
                    'Sistema de ACS': 'HeatPump',
                    'VIV P2 P4 2': 'HeatPump',
                    'Aerotermo': 'HeatPump',
                    'ACS centralitzada amb calderes de condensació : 3x65 kW': 'CondensingBoiler',
                    'VIV P2 P2 2': 'HeatPump',
                    'LG ARNH10GK2A4': 'HeatPump',
                    'Termo Bosch 80 l': 'Resistance',
                    'BC ACS 5': 'Boiler',
                    'Panasonic - PAW DHW100W': 'Resistance',
                    'Termat 200': 'Resistance',
                    'VM 100': 'HeatPump',
                    'ERST20C-VM2D': 'HeatPump',
                    'ACS - ELEC': 'Resistance',
                    'AEROacs': 'HeatPump',
                    'ECOFOREST ECO AIR PRO 3-12': 'HeatPump',
                    'BdC Aerotèrmica': 'HeatPump',
                    'aero': 'HeatPump',
                    'Bomba de Calor PUMY': 'HeatPump',
                    'BC BAELUC B30 200l': 'Boiler',
                    'Aerotermia-monobloc': 'HeatPump',
                    'YUTAKI SCOMBI 2.0 2,5CV': 'HeatPump',
                    'TERMOACUMULADOR ELÈCTRIC': 'Resistance',
                    'Termo eléctrico Baxi V520': 'Resistance',
                    'Termo eléctric Baxi V520': 'Resistance',
                    'SIST 2 _ACS': 'Resistance',
                    'Termo Vestuarios': 'Resistance',
                    'BOMBA DE CALOR PLATINUM BCiPLUS V200 11MR': 'HeatPump',
                    'PXZ-5F 85VG': 'HeatPump',
                    'VIV P3 P4 2': 'HeatPump',
                    'LG THERMA V': 'HeatPump',
                    'VIV P1 PB 2': 'HeatPump',
                    'VIV P2 P5 2': 'HeatPump',
                    'Caldera gas 34,4 kW': 'Boiler',
                    'EFI AQ-R 180l': 'Resistance',
                    'Aerotèrmia centralitzada LG': 'HeatPump',
                    'VIV P2 P3 2': 'HeatPump',
                    'BAXI ACS 300 1E': 'Boiler',
                    'ARISTON NUOS SPLIT 3069757': 'Resistance',
                    '600.00': 'HeatPump',
                    'Termos elèctrics': 'Resistance',
                    'EKHWS300D3V3': 'Resistance',
                    'Equipo Genérico': 'HeatPump',
                    'Baeluc B30 500': 'Boiler',
                    'Termoelèctric': 'Resistance',
                    'Aerotermia per ACS Alezio S V 200': 'HeatPump',
                    'Termi elèctric': 'Resistance',
                    'PAW-DHW200F': 'Resistance',
                    'NUOS PLUS S2 WIFI WH': 'Resistance',
                    'ERLA16DV3': 'HeatPump',
                    'B3-P1-4': 'HeatPump',
                    'Escalfacor 1.6': 'Resistance',
                    'Expansión directa aire-aire sólo frio': 'HeatPump',
                    'HAIER HP150M5  1500L': 'Resistance',
                    'ECODAN Hybrid, de MITSUBISHI ELECTRIC Model PUHZ-FRP71VHA': 'HeatPump',
                    'Altherma 3': 'HeatPump',
                    'Aerotermia PS__KCA V4 110L': 'HeatPump',
                    'BLCDAE200A': 'HeatPump',
                    'Unidad exterior en expansion directa': 'HeatPump',
                    'Rendimiento Constante': 'UnknownSystem',
                    'MPK - WWB0330': 'HeatPump',
                    'VIV P1 P1 1': 'HeatPump',
                    'Termo eléctrico 50 litros': 'Resistance',
                    'B2-PB-2': 'HeatPump',
                    'Aerotermia P2__KCA V4 110L': 'HeatPump',
                    'NUOS EVO A+ 150': 'Resistance',
                    'Caldera condesación Micraplus condens 30': 'CondensingBoiler',
                    'CALENTADOR ELÈCTRIC 50L': 'Resistance',
                    'BC ACS': 'Boiler',
                    'Hidrokit aerotermia ARNH08GK3A4 LG': 'HeatPump',
                    'Bomba de Calor Agua-Agua': 'HeatPump',
                    'Aerotermia PB_KCA V4 110L': 'HeatPump',
                    'Equipo ACS': 'Resistance',
                    'ACS DESPI 1': 'HeatPump',
                    'Caldera el�ctrica o de combustible': 'Resistance',
                    'ERGA008DV3': 'HeatPump',
                    'ACS Aerotermia': 'HeatPump',
                    'Geotèrmia': 'HeatPump',
                    'CALDERA GN': 'Boiler',
                    'Caldera de gas de condesació': 'CondensingBoiler',
                    'Caldera condensación ACS': 'CondensingBoiler',
                    'Caldera ACS ficticia Districlima': 'UrbanEnergyNetwork',
                    'Caldera Roca CPA-160': 'Boiler',
                    'Aerotèrmia Therma V': 'HeatPump',
                    'Caldera de condensacio': 'CondensingBoiler',
                    'YUTAKI 3.0': 'HeatPump',
                    'VIV P3 P2 2': 'HeatPump',
                    'Caldera Est��ndar': 'Boiler',
                    'ESCALFADOR GAS BUTA': 'Boiler',
                    'Sistemas Eléctricos de Tarifa Nocturna': 'Resistance',
                    'ESTUFA DE LEÑA CON PAILA': 'Boiler',
                    'MultizonaConductos bomba de calor en calor': 'HeatPump',
                    'AEROTERMIA THG-08CME (GABARRÓN)': 'HeatPump',
                    'Yutaki S80 4CV (2u)': 'HeatPump',
                    'SistemaMultizonaExpDirecta solo frio': 'HeatPump',
                    'ARUM240LTE5': 'HeatPump',
                    'BC aire-agua': 'HeatPump',
                    'Aerotèrmia Mitsubishi UE PUHZ -SW120VHA': 'HeatPump',
                    'ERST20D-VM2D': 'HeatPump',
                    'Hydrokit': 'HeatPump',
                    '(YUTAMPO TRIPLE C R32)': 'HeatPump',
                    'Acumulador elecreic': 'Resistance',
                    'Bomba de calor ACS Daitsu Heatank V4 AIHD 200L': 'HeatPump',
                    'Daitsu AOHD 54': 'Resistance',
                    'Termo eléctrico 150 litros': 'Resistance',
                    '3 unidades VRV HXHD125A8': 'HeatPump',
                    'LG ARUM241LTE5': 'HeatPump',
                    'Escalfacor 1.2': 'Resistance',
                    'AEROTERMIA PANASONIC WH-UDZ09KE5': 'HeatPump',
                    'Caldera calefacci�n combusti�n est�ndar': 'Boiler',
                    'Escalfador 01': 'Resistance',
                    'Genia Air 8 Genia Set': 'HeatPump',
                    'KIT-ADC12HE5-CL': 'HeatPump',
                    'VIV P3 P7 1': 'HeatPump',
                    'Escalfador instantani elèctric': 'Resistance',
                    'ACS': 'UnknownSystem',
                    'P0 1a - Aerotermia - ACS': 'HeatPump',
                    'NUOS EVO A+110': 'Resistance',
                    'YUTAKI SCOMBI 2.0 2CV': 'HeatPump',
                    'Termo 30L Dry Multis Slim': 'Resistance',
                    'B1-PB-3': 'HeatPump',
                    'Termo acumulador elèctric THERMOR GZT 500N': 'Resistance',
                    'VIV P2 P3 1': 'HeatPump',
                    'Aerotermia Thermor': 'HeatPump',
                    'CALDERA MGK 390': 'Boiler',
                    'dedicada': 'HeatPump',
                    'BOMBA DE CALOR ESA30EH-25': 'HeatPump',
                    'Arotherma Plus 12 T': 'HeatPump',
                    'ACS1': 'HeatPump',
                    'VIV P1 P4 1': 'HeatPump',
                    'Conexión ACS Districlima': 'UrbanEnergyNetwork',
                    'termos': 'Resistance',
                    'Caldera ACS combusti�n est�ndar': 'Boiler',
                    'Termo acumulador eléctrico': 'Resistance',
                    'Termo 100 l': 'Resistance',
                    'Acumulador ACS Efecto Joule': 'Resistance',
                    'VIV P1 PB 1': 'HeatPump',
                    'Termo elèctric acumulador ACS': 'Resistance',
                    'Caldera Saunier duval': 'Boiler',
                    'AEROTERMIA BAXI': 'HeatPump',
                    'VIV P2 P1 2': 'HeatPump',
                    'AOHD 54': 'Resistance',
                    'Termo Eléctrico Instantaneo': 'Resistance',
                    'Aerotermia ARUN80 LG': 'HeatPump',
                    'Condensacion': 'CondensingBoiler',
                    'Termoeléctrico': 'Resistance',
                    'Sistema de rendimiento estacional constante': 'UnknownSystem',
                    'SISTEMA CENTRAL HIDROKITS': 'UrbanEnergyNetwork',
                    'Vitodens 200': 'CondensingBoiler',
                    'BAXI HT PLUS 150': 'Boiler',
                    'Cabal de refrigerant variable (VRF)': 'HeatPump',
                    'ETA HACK': 'Boiler',
                    'Bomba de calor geotèrmica': 'HeatPump',
                    'Equip A.C.S': 'HeatPump',
                    'Equip de rendiment constant': 'HeatPump',
                    'termo eléctrico Fleck 50l': 'Resistance',
                    'AM250FNBFGB/EU - AM260KXVAGH/ET': 'HeatPump',
                    'refrigerante': 'HeatPump',
                    'Panasonic 9 kW': 'HeatPump',
                    'TNC plus 50 S Cointra': 'Resistance',
                    'Aeromax VM 100': 'HeatPump',
                    'DE DIETRICH ELENSIO 250H': 'Resistance',
                    'Aerotemria': 'HeatPump',
                    '-': 'HeatPump',
                    'Caldera elèctrica': 'Resistance',
                    'LG ARNH18GK1A4': 'HeatPump',
                    'B3-PB-4': 'HeatPump',
                    'VIV P1 P3 2': 'HeatPump',
                    'caldera masover': 'Boiler',
                    'BAETULENN BAELUC B30': 'Boiler',
                    'Escalfador elèctric': 'Resistance',
                    'hidrokit': 'HeatPump',
                    'B2-P2-2': 'HeatPump',
                    'Caldera mixta combusti�n est�ndar': 'Boiler',
                    'Se supera el límite de horas fuera de consigna': 'Boiler',
                    'Interacumulador': 'Resistance',
                    'ARUM300-3': 'HeatPump',
                    '4 calderes': 'Boiler',
                    'ECODAN': 'HeatPump',
                    'AerotC(rmia': 'HeatPump',
                    'Caldera Convencional': 'Boiler',
                    'VIV P2 PB 1': 'HeatPump',
                    'BC ACS R01': 'Boiler',
                    'Caldera condensación': 'CondensingBoiler',
                    "Equip d'ACS": 'HeatPump',
                    'Aerotermia nomes ACS': 'HeatPump',
                    'Termo eléctrico Bosch Tronic 2000T 50l': 'Resistance',
                    'VIV P3 P6 1': 'HeatPump',
                    'Termo 30L': 'Resistance',
                    'VIV P1 P1 2': 'HeatPump',
                    'RESISTÈNCIA': 'Resistance',
                    'PAW-DHW150W-1': 'HeatPump',
                    'RCB MINOR 2000': 'Boiler',
                    'escalfador': 'Boiler',
                    'PRODUCCION ACS': 'HeatPump',
                    'Caldera de biomassa': 'Boiler',
                    'VIV P3 P1 2': 'HeatPump',
                    'acs aerotèrmia LG': 'HeatPump',
                    'I02 DAIKIN EHVX04S18E3V': 'HeatPump',
                    'Aerotermia P1__KCA V4 110L': 'HeatPump',
                    'Termo acumulador': 'Resistance',
                    'Expansi�n directa aire-aire bomba de calor': 'HeatPump',
                    'Mitsubishi': 'HeatPump',
                    'Caldera calefacción combustión de condensación': 'CondensingBoiler',
                    'Caldera ACS ficiticia Districlima': 'UrbanEnergyNetwork',
                    'Aerotermia Samsung TDM Plus': 'HeatPump',
                    'Caldera elC)ctrica o de combustible': 'Boiler',
                    'BAESOL B30 500l': 'Boiler',
                    'Interacumulador de acero': 'Resistance',
                    'Calefacción eléctrica unizona': 'Resistance',
                    'BC Q-TON Lumelco ESA30E(H)-25': 'Boiler',
                    'Caldera convencional': 'Boiler',
                    'Hidrokit_ERST20D-VM2D': 'HeatPump',
                    'bomba de calor ACS BAXI': 'HeatPump',
                    'BC BAELUC W B30 130 L': 'Boiler',
                    'Aerotermia - monobloc - habitatge 1': 'HeatPump',
                    'CONJUNT ARUM241LTE5+ ARUM160LTE5': 'HeatPump',
                    'B1-P1-4': 'HeatPump',
                    'Caldera gas natural de condensación': 'CondensingBoiler',
                    'Termos elèctric 10 litres': 'Resistance',
                    'TERMO ACS': 'Resistance',
                    'Refredadora': 'HeatPump',
                    'Temo elèctric': 'Resistance',
                    'CALDERA CONDENSACIÓ': 'CondensingBoiler',
                    'Electrica': 'Resistance',
                    'CPR_CALDERA': 'Boiler',
                    'ACS AEROTERMIA': 'HeatPump',
                    'LG ZRUN040+ARNH24': 'HeatPump',
                    'ESCALFADOR GAS GLP': 'Boiler',
                    'Aerotèrmia ACS Comunitària': 'HeatPump',
                    'CALERA COMUNITARIA': 'Boiler',
                    'SistemaMultizonaExpDirecta bomba de calor en frio': 'HeatPump',
                    'Caldera Gasoil': 'Boiler',
                    'aire-agua': 'HeatPump',
                    'Rend_Estacional': 'Boiler',
                    'Bomba calor geotermia ACS': 'HeatPump',
                    'PAW-DHW150W-1 ACS independiente Panasonic': 'Resistance',
                    'La bomba de calor aerotermica aire/agua 30AWH-014P': 'HeatPump',
                    'AQUIP CENTRAL': 'Boiler',
                    'Acumulador Fototermic': 'Resistance',
                    'Nuos Plus S2 150': 'Resistance',
                    'ARUM080LTE6': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC PB - hab1': 'HeatPump',
                    'Termo Bar': 'Resistance',
                    'Aerotermia PA__KCA V4 110L': 'HeatPump',
                    'Caldera Roca Lidia 40 GT EM': 'Boiler',
                    'BC Aerotérmica': 'HeatPump',
                    'Bomba de calor ACS Daitsu Heatank V4 AIHD 200L (1) (1)': 'HeatPump',
                    'Depósito ACS EKHWP500B': 'HeatPump',
                    'Caldera de gas': 'Boiler',
                    'VIV P1 P4 3': 'HeatPump',
                    'Bomba de calor ACS mural': 'HeatPump',
                    'VIV P1 P6 1': 'HeatPump',
                    'DOMÉSTICO': 'Boiler',
                    'Caldera electrica instantanea': 'Resistance',
                    'Termo Elèctirc': 'Resistance',
                    'acs - AEROTERMIA MITSHUBISHI': 'HeatPump',
                    'BC CO2 1- PAC QAHV': 'Boiler',
                    'BC ACS AERMEC WWB0300XHL': 'Boiler',
                    'Aerotermia DAIKIN_EHVX08S23E6W': 'HeatPump',
                    'FDCW100VNX-A': 'HeatPump',
                    'VIV P3 P1 3': 'HeatPump',
                    'ACUMULADOR ELEC': 'Resistance',
                    'Caldera de gas ARISTON UNO 24 MFFI': 'Boiler',
                    'AT': 'Resistance',
                    'kosner': 'HeatPump',
                    'KOSNER KALICO TWH 300E': 'HeatPump',
                    'VIV P1 P3 1': 'HeatPump',
                    'Bomba de Calor NUOS EVO A+ 150 L': 'HeatPump',
                    'RESISTENCIA ELECTRICA ACUMULADOR': 'Resistance',
                    '15 calderas individuales Edificio 2': 'Boiler',
                    'Power HT Plus 90F': 'Boiler',
                    'EHST20C-VM2D': 'HeatPump',
                    'Efecto Joule': 'Resistance',
                    'B2-P2-1': 'HeatPump',
                    'Caldera mixta de gasoil': 'Boiler',
                    'PAW-DHW150W': 'HeatPump',
                    'Calentador ACS gas Beretta': 'Boiler',
                    'VIV P3 P3 3': 'HeatPump',
                    'BAXI - Platinum BC iplus 11MR': 'Boiler',
                    'Bibloc': 'HeatPump',
                    'B1-PB-1': 'HeatPump',
                    'Caldera c': 'Boiler',
                    'ACS De Dietrich Elensio': 'HeatPump',
                    'Aerotèrmia EAS Electric E150WHK': 'HeatPump',
                    'Aerotermia 2': 'HeatPump',
                    'Caldera de Gas Wolf': 'Boiler',
                    'ROOF-TOP': 'CondensingBoiler',
                    'CALDERA GAS': 'Boiler',
                    'TAW-190RHC': 'HeatPump',
                    'Caldera Gas ROCA CPA200': 'Boiler',
                    'BAETULENN BAESOL B30': 'Boiler',
                    'VIV P3 PB 1': 'HeatPump',
                    'CALDERA DE GASOIL C': 'Boiler',
                    'SW100 6 habitatges': 'HeatPump',
                    'Aerotermia LG': 'HeatPump',
                    'Termo Eléctrico 30 l 2/2': 'Resistance',
                    'Bomba de calor Kosner KCA V4.1 190L': 'HeatPump',
                    'Termoelectric': 'Resistance',
                    'Caldera calefacción combustión de biomasa': 'Boiler',
                    'E-SD 80 ES C3': 'HeatPump',
                    'SAMSUNG AE160MNYDEH 1': 'HeatPump',
                    'Compacto expansión directa aire-aire': 'HeatPump',
                    'PWFY-P100VM-E-BU (A)': 'HeatPump',
                    'Bomba de calor aerotérmica de CO2': 'HeatPump',
                    'VIV P1 P1 3': 'HeatPump',
                    'Caldera1': 'Boiler',
                    'Bomba calor Vestuarios Pabellones': 'HeatPump',
                    'Expansion directa bomba de calor aire-agua': 'HeatPump',
                    'Solar': 'Solar',
                    'Expansion directa aire-aire bomba de calor': 'HeatPump',
                    'thermor premium ceramics 100l': 'Resistance',
                    'Aerotermia - Monobloc - P1 2a': 'HeatPump',
                    'Interacumulador eléctrico': 'Resistance',
                    'Calentador Gas Junckers': 'Boiler',
                    'TERMO ELÈCTRIC 120L': 'Resistance',
                    'calentador cocina': 'Resistance',
                    'B3-P2-4': 'HeatPump',
                    'ERLA16': 'HeatPump',
                    'Termo Electrico': 'Resistance',
                    'ARUM200LTE5 ACS': 'HeatPump',
                    'Termo acumulador elèctric': 'Resistance',
                    'HWT-601 HW-E': 'HeatPump',
                    'Caldera_A.C.S. Eléctrica': 'Resistance',
                    'SWM140V': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC P2 - hab4': 'HeatPump',
                    'VIV P1 P2 3': 'HeatPump',
                    'KIT-ADC09L3E5': 'HeatPump',
                    'QTON - ESA30E': 'HeatPump',
                    'AEROTERMIA samsung AE200RNWSEG/EU': 'HeatPump',
                    'Equip aerotermia EPRA 18DV3': 'HeatPump',
                    'ACUMULADOR 35 L': 'Resistance',
                    'ERST30-VM2D': 'HeatPump',
                    'Aerotèrmia  - NUOS EVO A+ 150': 'HeatPump',
                    'Acumulador elec': 'Resistance',
                    'Termo eléctrico 15 L': 'Resistance',
                    'CALDERA ACS 1': 'Boiler',
                    'CALDERA CONDENSACION': 'CondensingBoiler',
                    'BC': 'HeatPump',
                    'Caldera 151 kW': 'Boiler',
                    'BC iPlus V200 Smart': 'HeatPump',
                    'Ecoenergies': 'UrbanEnergyNetwork',
                    'radiadores electricos': 'Resistance',
                    'KIT-WC09L3E5': 'HeatPump',
                    'AQ-RU 130': 'HeatPump',
                    'WH-SDC12H6E5': 'HeatPump',
                    'ND 200L VM 2200 W CABEL': 'Resistance',
                    'Hidrobox': 'HeatPump',
                    'electrico': 'Resistance',
                    'B3-P2-1': 'HeatPump',
                    'VIESSMANN VITOCAL 111-S B16': 'HeatPump',
                    'BOMBA DE CALOR. Nous plus 200': 'HeatPump',
                    'HU091MRU44': 'HeatPump',
                    'BdC Ochsner IWPL': 'HeatPump',
                    'Caldera de biomasa': 'Boiler',
                    'Termo P2': 'Resistance',
                    'Convencional': 'Boiler',
                    'caldera mural': 'Boiler',
                    'Caldera': 'Boiler',
                    'Booster': 'Resistance',
                    'Caldera convencional 125': 'Boiler',
                    'Caldera de Biomasa FM-250': 'Boiler',
                    'Acumulador eléctrico': 'Resistance',
                    'ROCA ANTIGA': 'Boiler',
                    'Caldera BIO': 'Boiler',
                    'BAELUC B30 BLCDAE500A': 'HeatPump',
                    'Ariston Nuos A+ 110': 'HeatPump',
                    'calder gas': 'Boiler',
                    'Bomba de calor aire-aigua': 'HeatPump',
                    'Escalfador elèctric estàndar': 'Resistance',
                    'Aerotermia Panasonic KIT-ADC12HE5-CL': 'HeatPump',
                    'Bomba Aerotérmica': 'HeatPump',
                    'Compresor eléctrico': 'HeatPump',
                    'Escalfadors instantani': 'Resistance',
                    'Termo eléctrico 200 litros': 'Resistance',
                    "Climatitzador d'aire primari": 'HeatPump',
                    'CALDERA GAS NATURAL HM70N': 'Boiler',
                    'Bomba de calor geotèrmia': 'HeatPump',
                    'Aerotermia PANASONIC PAW-DHW150W-1': 'HeatPump',
                    'Otros sistemas de producci�n de calor': 'Boiler',
                    'BC CAHV-P500YB-HPB': 'HeatPump',
                    'Bomba de calor ACS compacta': 'HeatPump',
                    'MultizonaConductos bomba de calor en frio': 'HeatPump',
                    'VIV P2 P6 1': 'HeatPump',
                    'ACS aerotermia': 'HeatPump',
                    'Panasonic PAW-DHW150W': 'HeatPump',
                    'SAMSUNG ACS AE090MXTPEH/EU': 'HeatPump',
                    'Caldera Roca GO 50/40 GT': 'Boiler',
                    'BC Aerotérmica BAETULENN': 'HeatPump',
                    'Alezio S 8MR V200': 'HeatPump',
                    'ACS DESPI 3': 'Resistance',
                    'EHST20C': 'HeatPump',
                    'Q-Ton': 'HeatPump',
                    'ADI LT 400': 'CondensingBoiler',
                    'VIV P1 P2 1': 'HeatPump',
                    'Mitsubishi SUZ-SWM80VA': 'HeatPump',
                    'Termo eléctric 80L': 'Resistance',
                    'Condensación': 'CondensingBoiler',
                    'Acumulador electric': 'Resistance',
                    'RAM-53NYP3E & TAW-190RHC P3 - hab2': 'HeatPump',
                    'Unitat polivalent': 'HeatPump',
                    'Aerotermia': 'HeatPump',
                    'termo elèctric': 'Resistance',
                    'RAM-53NYP3E & TAW-190RHC PB - hab2': 'HeatPump',
                    'Producció ACS amb BdC CO2': 'HeatPump',
                    'CALDERA CENTRALIZADA': 'Boiler',
                    'Equipo de Rendimiento Constante': 'Boiler',
                    'Thermor': 'HeatPump',
                    'NUOS PRIMO HC': 'HeatPump',
                    'LG': 'HeatPump',
                    'ZRUN40GSS0': 'HeatPump',
                    'calentadors electrics': 'Resistance',
                    'Aéromax VM 100L': 'HeatPump',
                    'M1/M2': 'HeatPump',
                    'Absorción simple etapa': 'HeatPump',
                    'null': 'HeatPump',
                    'Aerotèrmia Mitsubishi Ecodan Hybrid': 'HeatPump',
                    'B2-P1-2': 'HeatPump',
                    'ALEZIO S V200 6-MR': 'HeatPump',
                    'ERLA 16DW1': 'HeatPump',
                    'ZRUN': 'HeatPump',
                    'Bomba de Calor Aerotèrmia': 'HeatPump',
                    'ALEZIO S V200 11-MR': 'HeatPump',
                    'BC1': 'HeatPump',
                    'S1155-12': 'HeatPump',
                    'cALDERA': 'Boiler',
                    'AEROTERMIA PUHZ-SW100VAA': 'HeatPump',
                    'aerotermia comunitària': 'HeatPump',
                    'Aerotermia Ariston': 'HeatPump',
                    '16 calderas individuales E1 escalera 2': 'Boiler',
                    'MITSUBISbomba de calor aerotèrmica de 30kWHI INDUSTRIES (LUMELCO)': 'HeatPump',
                    'De Dietrich Alezio SV200/8': 'HeatPump',
                    '1D': 'HeatPump',
                    'generador electrico instantaneo': 'Resistance',
                    'Acumulador eléctric': 'Resistance',
                    'VIV P1 P6 2': 'HeatPump',
                    'Hitachi Yutaki S-Combi 6 hp': 'HeatPump',
                    'AEROTERMIA 1-1': 'HeatPump',
                    'Otros sistemas eléctricos': 'Resistance',
                    'ARUM160LTE5': 'HeatPump',
                    'Caldera gas 1º': 'Boiler',
                    'Caldera a Gas + Roca Deposito 500E': 'Boiler',
                    'ESCALFADOR ACUMULADOR ELÈCTRIC': 'Resistance',
                    'Acs Ariston Nuos Plus 200': 'HeatPump',
                    'Producción ACS': 'Boiler',
                    'KIT ADC-16': 'HeatPump',
                    'aerotermia 1': 'HeatPump',
                    'Sistema de referencia de ACS': 'Boiler',
                    'termo acs': 'Resistance',
                    'Caldera gas natural': 'Boiler',
                    'P3 1a - Aerotermia - ACS': 'HeatPump',
                    'Bomba de calor geotérmica': 'HeatPump',
                    'B2-PB-1': 'HeatPump',
                    'BC2': 'HeatPump',
                    'Ariston 300 STAB 570 THER TM EU': 'Resistance',
                    'Mitsubishi SUZ-SWM80VA 10': 'HeatPump',
                    'ERLA11DV3 + EBVX11S23D6V': 'HeatPump',
                    'Sistema aerotèrmia 5 bombes cascada': 'HeatPump',
                    'CALDERA SUPORT': 'Boiler',
                    'Maquina frigorífica': 'HeatPump',
                    'EfectoJoule': 'Resistance',
                    'Caldera Existente': 'Boiler',
                    '(YUTAMPO TRIPLE C R32) R AM-90NYP5E & TAW-190RHC': 'HeatPump',
                    'VIV P3 P1 1': 'HeatPump',
                    'YUTAKI 2.0': 'HeatPump',
                    'C': 'Boiler',
                    'CALDERA GAS PROPÀ': 'Boiler',
                    'VMW 286/7-2': 'Boiler',
                    'RAM-53NYP3E & TAW-190RHC P2 - hab2': 'HeatPump',
                    'EQ-380-E': 'Boiler',
                    'EG': 'Boiler',
                    'Condensació Gasoil': 'CondensingBoiler',
                    'ERLA 14DV3': 'HeatPump',
                    'Thermor Aeromax VM 100L': 'HeatPump',
                    'Butano': 'Boiler',
                    'Equipo compacto de aire acondicionado (PTAC)': 'HeatPump',
                    'aerotemia baxi': 'HeatPump',
                    'ERO': 'HeatPump',
                    'ARUM140LTE6': 'HeatPump',
                    'Tub Verd': 'UrbanEnergyNetwork',
                    'EQ_Caldera-Electrica-Defecto': 'Boiler',
                    'Caldera 3 ACS': 'Boiler',
                    'termo electric': 'Resistance',
                    'Suport a sistema solar tèrmic': 'Boiler',
                    'Caldera Gas': 'Boiler',
                    'Caldera_Baja temperatura': 'Boiler',
                    'Termo eléctrico de 500 litros': 'Resistance',
                    'Ariston NUOS EVO A+ 110WH': 'HeatPump',
                    'Ariston  NUOS EVO A+ 110WH': 'HeatPump',
                    'ACS centralitzada amb calderes de condensació 3*65w': 'CondensingBoiler',
                    'Ariston Nuos A+ 80': 'HeatPump',
                    'ehvx08s18e6v': 'HeatPump',
                    'VIV P1 PB 3': 'HeatPump',
                    'BdC': 'HeatPump',
                    'B1-P1-2': 'HeatPump',
                    'Saunier Duval 150C3': 'Resistance',
                    'Caldera pel·lets': 'Boiler',
                    'KIT-ADC09JE5C-1': 'HeatPump',
                    'VIV P1 P7 1': 'HeatPump',
                    'Termo elèctric 100l': 'Resistance',
                    'ACS P3': 'HeatPump',
                    'AIRLAN NRK0300': 'HeatPump',
                    'Eléctrica': 'Resistance',
                    'VIV P3 P5 1': 'HeatPump',
                    'B3-P1-2': 'HeatPump',
                    "Sistema de cabal d'aire constant": 'HeatPump',
                    'aerotermia ACS': 'HeatPump',
                    'Platinum BC iPlus V200 Integra 6': 'HeatPump',
                    'ACS P1-1': 'HeatPump',
                    '6 Bombas de Calor aire-agua': 'HeatPump',
                    'Sistema de rendiment estacional constant': 'Boiler',
                    'Termo elèctric THERMOR': 'Resistance',
                    'RAM-90NYP5E': 'HeatPump',
                    'YUTAKI SCOMBI 2.0 3CV': 'HeatPump',
                    'Aerotèrmia Mitshibishi Ecodan Hybrid': 'HeatPump',
                    'Caldera gas sin condensación': 'Boiler',
                    'Unidad exterior en expansi�n directa': 'HeatPump',
                    'Unidad exterior en expansiC3n directa': 'HeatPump',
                    'Caldera de suport': 'Boiler',
                    'ARUM240-1': 'HeatPump',
                    'Rooftop': 'HeatPump',
                    'Caldera de gas natural': 'Boiler',
                    'Termo elèctric Vestuaris 1': 'Resistance',
                    'VIV P2 P7 1': 'HeatPump',
                    'Equip de producció ACS - Biomassa': 'Boiler',
                    'Aerotermia - Bomba de calor': 'HeatPump',
                    'Caldera Junkers Supraline': 'Boiler',
                    'DH ECOENERGIES': 'UrbanEnergyNetwork',
                    'Termo Eléctrico 30 l 1/2': 'Resistance',
                    'Calentador ACS': 'Resistance',
                    'EQUIPO': 'HeatPump',
                    'PUD-SHWM140VAA- ACS': 'HeatPump',
                    'NUOS PRIMO 200 - ARISTON': 'HeatPump',
                    'BAESOL B30': 'HeatPump',
                    'NOFER SIE-N 120 L': 'Resistance',
                    'RAS-5': 'HeatPump',
                    'Equipo compacto bomba de calor (PTHP)': 'HeatPump',
                    'Termo electric 1': 'Resistance',
                    'CALDERA GAS-OIL': 'Boiler',
                    'BAXI Platinum BC iPLUS': 'HeatPump',
                    'Hidrokit-ERST20D-VM2D': 'HeatPump',
                    'Mitsibishi Ecodan': 'HeatPump',
                    'BC aire-agua QTON': 'HeatPump',
                    'ADISA AKI LT475 ( 3 unitats )': 'CondensingBoiler',
                    'BC Aerotèrmica ACS PB': 'HeatPump',
                    'BDC': 'HeatPump',
                    'Ecodan Power+': 'HeatPump',
                    'BSLDDS500A/BAESOL': 'HeatPump',
                    'Caldera mixta combustión estándar': 'Boiler',
                    'Caldera particular': 'Boiler',
                    'PAW-DHW-150W-1': 'HeatPump',
                    'FERROLI EGEA 260 LT': 'HeatPump',
                    'LG Hidrokit ARNH18GK1A4': 'HeatPump',
                    'Panel solar': 'Resistance',
                    'B2-P2-4': 'HeatPump',
                    'TERMO ELECTRIC': 'Resistance',
                    'Caldera_A.C.S. Convencional': 'Boiler',
                    'U-250PE2E8A': 'HeatPump',
                    'ACS centralitzada calderes condensació': 'CondensingBoiler',
                    'BC ACS Split 150 litres': 'HeatPump',
                    'B3-P2-2': 'HeatPump',
                    'Caldera ficticia Tub Verd': 'UrbanEnergyNetwork',
                    'aerotermia': 'HeatPump',
                    'Escalfador instantani ACS gas natural': 'Boiler',
                    'Termo aerotèrmic': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC P2 - hab1': 'HeatPump',
                    'Otros sistemas de producción de calor': 'Boiler',
                    'CALDERA DE GAS': 'Boiler',
                    'TERMO ELÈCTRIC': 'Resistance',
                    'BdC ACS': 'HeatPump',
                    'RAM-53NYP3E & TAW-190RHC P1 - hab2': 'HeatPump',
                    'DH_biomassa': 'Boiler',
                    'P1 1a - Aerotermia - ACS': 'HeatPump',
                    'Bomba de calor agua-aire': 'HeatPump',
                    'CALENTADOR GAS': 'Boiler',
                    'Hidrokit LG': 'HeatPump',
                    'Caldera instantanea': 'Boiler',
                    'CALDERA DE APOYO': 'Boiler',
                    'B1-P1-3': 'HeatPump',
                    'Maquina frigor�fica': 'HeatPump',
                    'ARUM320LTE6': 'HeatPump',
                    'HAB01': 'Resistance',
                    'ARUM200LTE5': 'HeatPump',
                    'Ariston Nuos': 'HeatPump',
                    'CALDERA CONDENSACIÓN INDIVIDUAL': 'CondensingBoiler',
                    'Aerotermia DAIKIN_EHVX04S18E3W': 'HeatPump',
                    'Alezio s 8MR': 'HeatPump',
                    'Termo electric': 'Resistance',
                    'Hydrobox ERST20C-VM2D': 'HeatPump',
                    'B2-P1-3': 'HeatPump',
                    'PXZ - 5F 85VG': 'HeatPump',
                    'Termo Acumulador': 'Resistance',
                    'Equip compacte bomba de calor (PTHP)': 'HeatPump',
                    'Acumulador Fotoelectric': 'Resistance',
                    'PUMY-SP140VKM2': 'HeatPump',
                    'adisa 400': 'CondensingBoiler',
                    'CALENTADOR EDESA 30L': 'Resistance',
                    'BC AC Split': 'HeatPump',
                    'ARUM140LTE5': 'HeatPump',
                    'Termo eléctrico': 'Resistance',
                    'Termo elèctric': 'Resistance',
                    '320000': 'Boiler',
                    'DAIKIN': 'HeatPump',
                    'Cladera Biomassa': 'Boiler',
                    'BC QAHV-N560YA-HPB': 'HeatPump',
                    'PAW-HW150W-1': 'HeatPump',
                    'Caldera de gas para ACS': 'Boiler',
                    'Caldera gas-oil': 'Boiler',
                    'Equipo Jule': 'Resistance',
                    'Caldera Condensacion': 'CondensingBoiler',
                    'DAIKIN ERLA14DV3- ACS': 'HeatPump',
                    'Termo Elèctric': 'Resistance',
                    'Junkers': 'Boiler',
                    'Equipo ideal refrigeración rendimiento constante': 'HeatPump',
                    'YUTAKI 2.5': 'HeatPump',
                    'Caldera Biomasa Ecoenergias': 'Boiler',
                    'Caldera Gas ROCA CPA580': 'Boiler',
                    'Bomba de calor 2T': 'HeatPump',
                    'GREENHEIS TERMO FIVE 100L': 'Resistance',
                    'ACS PB': 'HeatPump',
                    'Biomassa': 'Boiler',
                    'Acumulador ACS 200': 'Resistance',
                    'caldera gas': 'Boiler',
                    'PUD-SHWM140VAA': 'HeatPump',
                    'Caldera de consació': 'CondensingBoiler',
                    'Thermoelectric': 'Resistance',
                    'Equipo(s) tipo split/multisplit': 'HeatPump',
                    'Bombacaloraerotermia': 'HeatPump',
                    'Aerotermia Elensio': 'HeatPump',
                    'CALDERA GAS NATURAL': 'Boiler',
                    'DeDietrich THS 100 MV': 'Resistance',
                    'No se supera el límite de horas fuera de consigna': 'UnknownSystem',
                    'Nuos 110': 'HeatPump',
                    'ARUM120LTE5': 'HeatPump',
                    'SWM140V 6 habitatges': 'HeatPump',
                    'Expansión directa bomba de calor aire-agua': 'HeatPump',
                    'BC ACS 230': 'HeatPump',
                    'Termos electrics': 'Resistance',
                    'BAXI neodens plus 28': 'Boiler',
                    'WH-ADF0309J3E5CM': 'HeatPump',
                    'ZRUN030': 'HeatPump',
                    'Baetulen - aerotermia': 'HeatPump',
                    'ARUM260-1': 'HeatPump',
                    'BC ACS SPLIT 300': 'HeatPump',
                    'ARUM300-2': 'HeatPump',
                    'Caldera ACS BonGioanni IMEA30IP': 'Boiler',
                    'termo eléctrico 76 l Bosch': 'Resistance',
                    'RAM-53NYP3E & TAW-190RHC P1 - hab4': 'HeatPump',
                    'AEROTERMIA': 'HeatPump',
                    'HIDORKIT1': 'HeatPump',
                    'KIT-ADC07JE5B S / 7 kW / 6,7 kW': 'HeatPump',
                    'ACS WH-UD09HE5': 'HeatPump',
                    'Termo electrico ACS': 'Resistance',
                    'Equipo de ACS': 'HeatPump',
                    'acs - AEROTERMIA panasonic': 'HeatPump',
                    'B3-PB-2': 'HeatPump',
                    'acs': 'Resistance',
                    'Aerotermia - monobloc - P1 1a': 'HeatPump',
                    'BC ACS PANASONIC PAW-DHW200F': 'HeatPump',
                    'Escalfador estanc  JUNKERS gas natural': 'Boiler',
                    'Aerotermia Panasonic KIT-ADC07HE5-CL': 'HeatPump',
                    'Bomba de calor reverisible bibloc E02': 'HeatPump',
                    'Gas Natural': 'Boiler',
                    'Aerotermia - Hidrokit': 'HeatPump',
                    'Panasonic KIT-ADC16': 'HeatPump',
                    'PUHZ-SW100VAA': 'HeatPump',
                    'Ochsner Europa DK': 'HeatPump',
                    'Caldera BAXI': 'Boiler',
                    'termo eléctrico 76 l Bosch tronic 6000 nuevo': 'Resistance',
                    'MC!quina frigorC-fica - Caudal Ref. Variable': 'HeatPump',
                    'ARUM200LTE6': 'HeatPump',
                    'Caldera 1º1º': 'Boiler',
                    'BAETULENN BAEDENS B30 HC': 'HeatPump',
                    'EQUIP GENERIC': 'HeatPump',
                    'Fototermia': 'Resistance',
                    'Red de distrito': 'UrbanEnergyNetwork',
                    'B3-P1-3': 'HeatPump',
                    'SistemaUnizona bomba de calor en frio': 'HeatPump',
                    'LG Therma V Monobloc R32 HM16': 'HeatPump',
                    'OMNIA M 3.2.16': 'HeatPump',
                    'BC Daitsu AIHD HT 18': 'HeatPump',
                    'Acumulador 80L': 'Resistance',
                    'Semia Condens 25 A': 'CondensingBoiler',
                    'Supuesto1-termos_por_planta': 'Resistance',
                    'TERMO ELÉCTRICOS ELACELL JUNKERS 30L': 'Resistance',
                    '2D': 'HeatPump',
                    'OF': 'HeatPump',
                    'BTHBTE030A': 'HeatPump',
                    'Equipo expansión directa aire-agua': 'HeatPump',
                    'PUD-SHWM140V/YAA': 'HeatPump',
                    'ZRUN040GSS0': 'HeatPump',
                    'Biomasa': 'Boiler',
                    'ACS local': 'Resistance',
                    'Aerotermia ZRUN40 LG': 'HeatPump',
                    'Ferroli Energy Top 625': 'CondensingBoiler',
                    'Termoacumulador Junkers Elacell Comfort 120L': 'Resistance',
                    'EQUIP GENERAL': 'HeatPump',
                    'KIT-ADC12HE5C': 'HeatPump',
                    'ACS calentador eléctrico': 'Resistance',
                    'CALDERA ACS 2': 'Boiler',
                    'Resistència elètrica acumulador': 'Resistance',
                    'Termo FLECK MACRO': 'Resistance',
                    'DH ACS': 'HeatPump',
                    '12 calderas individuales E1 escalera 1': 'Boiler',
                    'Caldera 1': 'Boiler',
                    'Ecodan Hybrid': 'HeatPump',
                    'Bomba calor ACS 500 L': 'HeatPump',
                    'termos elèctrics': 'Resistance',
                    'WH-UD12HE5': 'HeatPump',
                    'ATW-ACS-DV200': 'HeatPump',
                    'ACS - Aerotèrmia': 'HeatPump',
                    'Mitsubishi PUHZ-SW75VAA': 'HeatPump',
                    'PUHZ-SHW112VAA': 'HeatPump',
                    'P2 1a': 'HeatPump',
                    'THEMAFAST NOx F 30': 'Boiler',
                    'ACS_ Calentador de agua butano Cointra': 'Boiler',
                    'Termo 1': 'Resistance',
                    'Electricitat': 'Resistance',
                    'caldera gas natural': 'Boiler',
                    'ACS aier HP200M3': 'HeatPump',
                    'PUHZ-SW100VAA +ERST20C-VM2D': 'HeatPump',
                    'VIESSMANN VITOPLEX 300': 'CondensingBoiler',
                    'Aerotermia - bibloc -hidrokit': 'HeatPump',
                    'ARISTON NUOS PLUS WIFI 200': 'HeatPump',
                    'Bomba calor ACS': 'HeatPump',
                    'Caldera Condensación': 'CondensingBoiler',
                    'VIV P1 P7 2': 'HeatPump',
                    'Bomba de calor Geotèrmia NIBE': 'HeatPump',
                    'Caldera calefacción combustión estándar': 'Boiler',
                    'SAMSUNG_AE260 (260litres)': 'HeatPump',
                    'Rendimiento Cte': 'UnknownSystem',
                    'Hidrokit ARNH04GK3A4': 'HeatPump',
                    'acumulador': 'Resistance',
                    'aerotermo': 'HeatPump',
                    'VIESSMANN VITOPEND 100': 'Boiler',
                    'Termo eléctrico 30 L': 'Resistance',
                    'Solar Termico': 'Resistance',
                    'HYDROBOX ERSE-YM9ED': 'HeatPump',
                    'Caldera 290.7 kW': 'Boiler',
                    'Acumulador elèctric': 'Resistance',
                    'ZRUN30GSS0': 'HeatPump',
                    'ACS INDIVIDUAL': 'HeatPump',
                    'Hidro': 'Boiler',
                    'ACS ARO 1': 'HeatPump',
                    'BOMBA DE CALOR': 'HeatPump',
                    'C1': 'Boiler',
                    'LG ZRUN30': 'HeatPump',
                    '2 unitats WWB0300XHL': 'HeatPump',
                    'Escalfador instantani': 'Resistance',
                    'AQ-RU 200': 'HeatPump',
                    'Equipo con distribución de aire por conductos': 'HeatPump',
                    'Equipo con distribuci�n de aire por conductos': 'HeatPump',
                    'NUOS': 'HeatPump',
                    'Delfis CTFS 24': 'Boiler',
                    'VIV P1 P3 3': 'HeatPump',
                    'ZRUN060GSS0': 'HeatPump',
                    'Caldera a gas': 'Boiler',
                    '13 acumuladores TP 30': 'Resistance',
                    'CALDERA ACS': 'Boiler',
                    'Sistema de generación alimentado por red de distrito ElectricidadPeninsular': 'UrbanEnergyNetwork',
                    'Termoacumulador 30 litros': 'Resistance',
                    'Máquina frigorífica - Caudal Ref. Variable': 'HeatPump',
                    'VIV P1 P6 3': 'HeatPump',
                    'DAYTSU AOHD 40': 'HeatPump',
                    'SIST 1 - calef + ACS': 'Boiler',
                    'Aeortèrmia etapa 2': 'HeatPump',
                    'Expansión directa aire-aire sólo frio': 'HeatPump',
                    'Expansi�n directa aire-aire s�lo frio': 'HeatPump',
                    'Caldera Estandar- Gas Natural': 'Boiler',
                    'Calderes Bosch': 'CondensingBoiler',
                    'VIV P3 P5 2': 'HeatPump',
                    'HYDRPBOX EHSC-VM2D': 'HeatPump',
                    'Caldera mixta GN': 'Boiler',
                    'VIV P3 PB 2': 'HeatPump',
                    'Bomba de calor para ACS': 'HeatPump',
                    '3D': 'HeatPump',
                    'Gas sin condensación': 'Boiler',
                    'Aerotermia individual ACS': 'HeatPump',
                    'KI-ADC09': 'HeatPump',
                    'Llar de Foc': 'Boiler',
                    'Caldera Mural 24kW': 'Boiler',
                    'Caldera de Gas': 'Boiler',
                    'termo eléctrico': 'Resistance',
                    'Centralitzat': 'HeatPump',
                    'termo ACS': 'Resistance',
                    'TERMO ELÈCTRIC 100 l': 'Resistance',
                    'Escalfador': 'Boiler',
                    'ARUM180LTE6': 'HeatPump',
                    'Caldera Pèllets': 'Boiler',
                    'Baja temperatura': 'UnknownSystem',
                    'Acumulador elèctric 02': 'Resistance',
                    'Termo elèctric de suport': 'Resistance',
                    'Equipo ideal calefacción rendimiento constante': 'HeatPump',
                    'Caldera calefacción combustión baja temperatura': 'Boiler',
                    'ACS WH-UD07HE5': 'HeatPump',
                    'bomba de calor': 'HeatPump',
                    'Caldera Condensación': 'CondensingBoiler',
                    'Caldera Condensaci�n': 'CondensingBoiler',
                    'ERGA08EV': 'HeatPump',
                    'calentador 2': 'Resistance',
                    'Equipo calefactor efecto Joule': 'Resistance',
                    'Dee Dietrich "MCA 115"""': 'CondensingBoiler',
                    'VIV P3 P4 3': 'HeatPump',
                    'Caldera  mixta': 'Boiler',
                    'Estufa llenya': 'Boiler',
                    'kit hidráulico PLATINUM BC IPLUS V200': 'HeatPump',
                    'Termo ACS': 'Resistance',
                    'Thermor Aeromax VS 270': 'HeatPump',
                    'Aerotèrmia': 'HeatPump',
                    'DAIKI_ERLA16DW': 'HeatPump',
                    'Geotermia': 'HeatPump',
                    'DOMÈSTIC': 'Boiler',
                    'Termos': 'Resistance',
                    'Termo elèctric 12 kW': 'Resistance',
                    'Samsung AE260TNWTEH/EU': 'HeatPump',
                    'ACS PLATINUM BC IPLUS V200 INTEGRA 11MR': 'HeatPump',
                    'CALENTADOR': 'Boiler',
                    'VIV P1 P5 1': 'HeatPump',
                    'ERLA 14DV1': 'HeatPump',
                    'Caldera Pellets': 'Boiler',
                    'Aerotèmia ACS': 'HeatPump',
                    'Sistema de generación alimentado por red de distrito RED1': 'UrbanEnergyNetwork',
                    'Climatizador de aire primario': 'HeatPump',
                    'EHST20C VM2D': 'HeatPump',
                    'termo electrico': 'Resistance',
                    'ACS WH-UD16HE5': 'HeatPump',
                    'PUHZ-SHW80VAA': 'HeatPump',
                    'FIVE SE ERP': 'Resistance',
                    'Termo elèctric efecte joule': 'Resistance',
                    'Escalfador vestuari': 'Resistance',
                    'Aldes': 'HeatPump',
                    'HYDROBOX': 'HeatPump',
                    'Thermor Aeromax': 'HeatPump',
                    'Acumulador amb caldera Gas': 'Boiler',
                    'PUHZ-SW120VHA Mitsubishi': 'HeatPump',
                    'ERST20C-MV2D': 'HeatPump',
                    'Caldera ficticia Districlima': 'UrbanEnergyNetwork',
                    'I01 DAIKIN EBVX11S23D6V': 'HeatPump',
                    'CALDERA': 'Boiler',
                    'Caldera ACS Condensación': 'CondensingBoiler',
                    'TERMO': 'Resistance',
                    'Aerotermia - monobloc - habitatge 2': 'HeatPump',
                    'PAW-DHW150-1': 'HeatPump',
                    'OSHW-100F': 'HeatPump',
                    '7000': 'HeatPump',
                    'ARUM220LTE6': 'HeatPump',
                    'Acumulador eléctrico De Dietrich Cor-email 200 L': 'Resistance',
                    'VIV P3 P6 3': 'HeatPump',
                    'BC ALTHERMA ERLA16BV3 BIBLOC': 'HeatPump',
                    'Combustion': 'Boiler',
                    'Acumulador 100L': 'Resistance',
                    '555337-Termo Concept': 'Resistance',
                    'Bomba de calor tipo split/multisplit': 'HeatPump',
                    'ROCA CPA 50': 'Boiler',
                    'Unidad exterior en expansión directa': 'HeatPump',
                    'LG HM121MR': 'HeatPump',
                    'Aerotermia HITACHI': 'HeatPump',
                    'SAUNIER DUVAL modelo GAMA SUPERCONFORT 80 S3': 'Resistance',
                    'Caldera de gas 1º1º': 'Boiler',
                    'Caldera_Condensación': 'CondensingBoiler',
                    'B2-P1-1': 'HeatPump',
                    'VIV P1 P2 2': 'HeatPump',
                    "Equip d'ACS Termo": 'Resistance',
                    "Sistema de referència d'ACS": 'Boiler',
                    'Aerotermia BAXI V200 11kW': 'HeatPump',
                    'Emissor elèctric per a calefacció': 'Resistance',
                    'Acumulador elèctric 01': 'Resistance',
                    'EQUIPO ACS': 'UnknownSystem',
                    'TERMO EWH 100': 'Resistance',
                    'ERLA': 'HeatPump',
                    'B1-P2-4': 'HeatPump',
                    'Bomba de Calor Para ACS': 'HeatPump',
                    'Otros sistemas de producción de frío': 'UnknownSystem',
                    'AEROTERMIA PARA ACS Y SUELO RADIANTE': 'HeatPump',
                    'TERMO elèctric habitatge 6e 1a': 'Resistance',
                    'Termo amb acumulació de 150L (Efecte Joule)': 'Resistance',
                    'Bomba de calor aerotermia 11MR': 'HeatPump',
                    'Caldera existent': 'Boiler',
                    'AristonSplit': 'HeatPump',
                    'BC_ACS_200l': 'HeatPump',
                    'Tank model PAW-VP750LDHW': 'HeatPump',
                    'ALEZIO S V200 8-MR': 'HeatPump',
                    'Panasonic KIT-ADC09': 'HeatPump',
                    "Equip d'ACS_Aerotèrmia": 'HeatPump',
                    'Caldera de condensación': 'CondensingBoiler',
                    'Caldera estanca de gas': 'Boiler',
                    'AO SMITH EQ380 (2 UNITATS)': 'Boiler',
                    'AW-HT /CA-E /0122': 'HeatPump',
                    'Bomba de calor 4T': 'HeatPump',
                    'Termo Electric': 'Resistance',
                    'Rendimiento constante': 'HeatPump',
                    'Caldera ACS combustión estándar': 'Boiler',
                    'Therma V Hidromodul': 'HeatPump',
                    'Calentador Gas': 'Boiler',
                    'ARUM160LTE6': 'HeatPump',
                    'VIV P2 P5 1': 'HeatPump',
                    '1': 'HeatPump',
                    'Equip Aerotermia': 'HeatPump',
                    'Conexión Districlima ACS': 'UrbanEnergyNetwork',
                    'calentador': 'Boiler',
                    'Caldera de ACS i Calefaccio Central': 'Boiler',
                    'VIV P3 P4 1': 'HeatPump',
                    'PUHZ-FRP71VHA': 'HeatPump',
                    'Equipo con distribución de aire por conductos': 'HeatPump',
                    'Solartermia Baetulen Baesol B30 500l': 'HeatPump',
                    'ESCALFADOR': 'Resistance',
                    'B3-PB-3': 'HeatPump',
                    'ELECTRICO': 'Resistance',
                    'EQ_Bomba_calor': 'HeatPump',
                    'PXZ-4F75VG': 'HeatPump',
                    'Daitsu': 'HeatPump',
                    'Caldera eléctrica o de combustible': 'Boiler',
                    'Caldera el��ctrica o de combustible': 'Boiler',
                    'DAIKIN HXHD125A8': 'HeatPump',
                    'PUHZ-SW75VAA': 'HeatPump',
                    'Caledera': 'Boiler',
                    'SAMSUNG_AE200 (200litres)': 'HeatPump',
                    'B2-P1-4': 'HeatPump',
                    'ARISTON NUOS EVO A+ 150': 'HeatPump',
                    'PURY-P400YNW / P450YNW': 'HeatPump',
                    'Escalfador instantani elèctric (11u.)': 'Resistance',
                    'ER/HST20C-VM2D': 'HeatPump',
                    'Q-TON': 'HeatPump',
                    'AQUATHERM MULTI HYBRID': 'HeatPump',
                    'AOHD 45': 'HeatPump',
                    'BdC energia aerotèrmica': 'HeatPump',
                    'ACS P2-2': 'HeatPump',
                    'ACS De Dietrich': 'HeatPump',
                    'ERLA16DV37': 'HeatPump',
                    'Termo acs': 'Resistance',
                    'PUHZ-SW120VHA': 'HeatPump',
                    'BC_ACS': 'HeatPump',
                    'Caldera Estándar': 'Boiler',
                    'Caldera Est�ndar': 'Boiler',
                    'VIV P2 P4 1': 'HeatPump',
                    'Placas Solares': 'Resistance',
                    'Calentador cuina': 'CondensingBoiler',
                    'Yutaki S80 (2u)': 'HeatPump',
                    'Caldera mixta Junckers': 'Boiler',
                    'HU071MRU44': 'HeatPump',
                    'Bomba de calor Aerotèrmia': 'HeatPump',
                    'CALDERA BIVALENT AUXILIAR': 'Boiler',
                    'PUHZ-FRP71JA': 'HeatPump',
                    'VIV P3 P5 3': 'HeatPump',
                    'Aerotermia BLCDAE260A': 'HeatPump',
                    'Panasonic 9 kW R290': 'HeatPump',
                    'Escalfador de 150l': 'Resistance',
                    'Caldera butano': 'Boiler',
                    '.': 'Resistance',
                    'B1-P2-2': 'HeatPump',
                    'Caldera gas 24kW': 'Boiler',
                    "Bomba de calor per a la producció d'ACS": 'HeatPump',
                    'VIV P2 P6 2': 'HeatPump',
                    'Bomba calor': 'HeatPump',
                    'BOMBA DE CALOR PLATINUM BCiPLUS V200 16MR': 'HeatPump',
                    'Caldera Buderus GB312': 'CondensingBoiler',
                    'ZRUN030GSS0': 'HeatPump',
                    'KIT-WC016H6E5-CL1': 'HeatPump',
                    'Modelo SGB 260 E': 'CondensingBoiler',
                    'VIV P3 P2 3': 'HeatPump',
                    'Sistema centralitzat producció ACS': 'HeatPump',
                    'Caldera Electrica': 'Boiler',
                    'Split 1x1': 'HeatPump',
                    'Roca NTD-200': 'Boiler',
                    'Bomba de calor aigua-aire': 'HeatPump'
                },
                'default': None,
                'printFaultyMappings': True
            },
            'required': True
        },
        'it_gen_categoria': {
            'name': 'SystemUse',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'InstalacionesACS': 'DHW',
                    'GeneradoresDeRefrigeracion': 'Cooling',
                    'GeneradoresDeCalefaccion': 'Heating'
                },
                'default': None
            },
            'required': True
        },
        'it_gen_mode_obtecio': {
            'name': 'SystemObtainingMethod',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'PorDefecto': "ByDefault",
                    'Estimado': "Estimated",
                    'Usuario': "DefinedByUser"
                },
                'default': None
            }
        },
        'it_gen_potencia_nominal': {
            'name': 'SystemNominalPower',
            'dtype': pl.Float32,
            'validation': {
                'min':0,
                'max':5000,
                'default': None
            }
        },
        'it_gen_rendim_nominal': {
            'name': 'SystemNominalCOP',
            'dtype': pl.Float32,
            'validation': {
                'min':0.01,
                'max':10000,
                'default': None
            }
        },
        'it_gen_rendim_estacio': {
            'name': 'SystemSeasonalCOP',
            'dtype': pl.Float32,
            'validation': {
                'min':0.01,
                'max':10000,
                'default': None
            }
        },
        'it_gen_vector_energetico': {
            'name': 'SystemEnergySource',
            'dtype': pl.Utf8,
            'validation': {
                'mapping': {
                    'GasNatural': 'Gas',
                    'ElectricidadPeninsular': 'Electricity',
                    'GasoleoC': 'Gasoil',
                    'GLP': 'LPG',
                    'Biomasa': 'Biomass',
                    'BiomasaÍdensificada': 'Biomass',
                    'ElectricidadCanarias': 'Electricity',
                    'Biocarburante': 'Biofuel',
                    'BiomasaOtros': 'Biomass',
                    'Gasóleo': 'Gasoil',
                    'ElectricidadPeninsula': 'Electricity',
                    'Carbon': 'Coal',
                    'ElectricidadBaleares': 'Electricity',
                    'GasÍPropano': 'Propane',
                    'BiomasaPellet': 'Biomass',
                    'Fuel-oil': 'HeavyFuelOil'
                },
                'default': None,
                'printFaultyMappings': True
            },
            'required': True
        }
    }
    df = filter_and_map(df, mapping_hvacs_columns)

    validate_fields = [
        # Share information between SystemNominalCOP and SystemSeasonalCOP
        {
            "filter": pl.col('SystemNominalCOP').is_null(),
            "validate": [
                {"SystemNominalCOP": pl.col("SystemSeasonalCOP")}
            ]
        },
        {
            "filter": pl.col('SystemSeasonalCOP').is_null(),
            "validate": [
                {"SystemSeasonalCOP": pl.col("SystemNominalCOP")}
            ]
        },
        # Convert presumably percentual results to ratios.
        {
            "filter": pl.col('SystemNominalCOP') > 10,
            "validate": [
                {"SystemNominalCOP": pl.col("SystemSeasonalCOP") / 100}
            ]
        },
        {
            "filter": pl.col('SystemSeasonalCOP') > 10,
            "validate": [
                {"SystemSeasonalCOP": pl.col("SystemNominalCOP") / 100}
            ]
        },
        # If seasonal COP is greater than the nominal COP, coarce seasonal COP to nominal COP.
        {
            "filter": pl.col('SystemSeasonalCOP') > pl.col('SystemNominalCOP'),
            "validate": [
                {"SystemSeasonalCOP": pl.col('SystemNominalCOP')}
            ]
        },
        # Electricity sourced systems that are not related to heat pumps or resistances, should be converted
        # to one of them
            # Resistance
        {
            "filter": ((pl.col("SystemType") != "HeatPump") & (pl.col("SystemType") != "Resistance")) &
                      (pl.col("SystemEnergySource") == "Electricity") & (pl.col("SystemNominalCOP") <= 1),
            "validate": [
                {"SystemType": pl.lit("Resistance")}
            ]
        },
            # Heat Pump
        {
            "filter": ((pl.col("SystemType") != "HeatPump") & (pl.col("SystemType") != "Resistance")) &
                      (pl.col("SystemEnergySource") == "Electricity") & (pl.col("SystemNominalCOP") > 1),
            "validate": [
                {"SystemType": "HeatPump"}
            ]
        },
        # COPs related to electricity-sourced heat pump need to be within the range 1.5 to 10.
        {
            "filter": (pl.col("SystemType") == "HeatPump") & (pl.col("SystemEnergySource") == "Electricity"),
            "validate": [
                {"SystemSeasonalCOP": {"min": 1, "max": 10, 'coarce': True}},
                {"SystemNominalCOP": {"min": 1.5, "max": 10, 'coarce': True}}
            ]
        },
        # COPs related to electricity-sourced resistances need to be within the range 0.6 to 1.
        {
            "filter": (pl.col("SystemType") == "Resistence") & (pl.col("SystemEnergySource") == "Electricity"),
            "validate": [
                {"SystemSeasonalCOP": {"min": 0.6, "max": 1, 'coarce': True}},
                {"SystemNominalCOP": {"min": 0.6, "max": 1, 'coarce': True}}
            ]
        },
        # Any non-electricity-sourced system categorized as resistance should be converted to boiler.
        {
            "filter": (pl.col("SystemEnergySource") != "Electricity") &
                      (pl.col("SystemType") == "Resistance"),
            "validate": [
                {"SystemType": "Boiler"}
            ]
        },
        # Any non-electricity-sourced system categorized as heat pump should be converted to absorption heat pump.
        {
            "filter": (pl.col("SystemEnergySource") != "Electricity") &
                      (pl.col("SystemType") == "HeatPump"),
            "validate": [
                {"SystemType": "AbsorptionHeatPump"}
            ]
        },
        # COPs related to an absorption heat pump system should be between 1 to 10.
        {
            "filter": (pl.col("SystemType") == "AbsorptionHeatPump") & (pl.col("SystemEnergySource") != "Electricity"),
            "validate": [
                {"SystemSeasonalCOP": {"min": 1, "max": 10, 'coarce': True}},
                {"SystemNominalCOP": {"min": 1.5, "max": 10, 'coarce': True}}
            ]
        },
        # COPs related to a boiler should be between 0.5 to 1.
        {
            "filter": (pl.col("SystemType") == "Boiler") & (pl.col("SystemEnergySource") != "Electricity"),
            "validate": [
                {"SystemSeasonalCOP": {"min": 0.5, "max": 1, 'coarce': True}},
                {"SystemNominalCOP": {"min": 0.5, "max": 1, 'coarce': True}}
            ]
        },
        # COPs related to a condensing boiler should be between 0.8 to 1.2
        {
            "filter": (pl.col("SystemType") == "CondensingBoiler") & (pl.col("SystemEnergySource") != "Electricity"),
            "validate": [
                {"SystemSeasonalCOP": {"min": 0.8, "max": 1.2, 'coarce': True}},
                {"SystemNominalCOP": {"min": 0.8, "max": 1.2, 'coarce': True}}
            ]
        },
        # Assign a specific system to the unknown systems
        # Heat pump - electricity sourced
        {
            "filter": (pl.col("SystemType") == "UnknownSystem") & (pl.col("SystemEnergySource") == "Electricity") &
                      (pl.col("SystemNominalCOP") > 1),
            "validate": [
                {"SystemType": "HeatPump"},
                {"SystemSeasonalCOP": {"min": 1, "max": 10, 'coarce': True}},
                {"SystemNominalCOP": {"min": 1.5, "max": 10, 'coarce': True}}
            ]
        },
        # Resistance - electricity sourced
        {
            "filter": (pl.col("SystemType") == "UnknownSystem") & (pl.col("SystemEnergySource") == "Electricity") &
                      (pl.col("SystemNominalCOP") <= 1),
            "validate": [
                {"SystemType": "Resistance"},
                {"SystemSeasonalCOP": {"min": 0.5, "max": 1, 'coarce': True}},
                {"SystemNominalCOP": {"min": 0.5, "max": 1, 'coarce': True}}
            ]
        },
        # Boiler - fuel sourced
        {
            "filter": (pl.col("SystemType") == "UnknownSystem") & (pl.col("SystemEnergySource") != "Electricity") &
                      (pl.col("SystemNominalCOP") > 1),
            "validate": [
                {"SystemType": "AbsorptionHeatPump"},
                {"SystemSeasonalCOP": {"min": 1, "max": 10, 'coarce': True}},
                {"SystemNominalCOP": {"min": 1.5, "max": 10, 'coarce': True}}
            ]
        },
        # AbsorptionHeatPump - fuel sourced
        {
            "filter": (pl.col("SystemType") == "UnknownSystem") & (pl.col("SystemEnergySource") != "Electricity") &
                      (pl.col("SystemNominalCOP") <= 1),
            "validate": [
                {"SystemType": "Boiler"},
                {"SystemSeasonalCOP": {"min": 0.5, "max": 1, 'coarce': True}},
                {"SystemNominalCOP": {"min": 0.5, "max": 1, 'coarce': True}}
            ]
        }
    ]

    df = validate_fields_df(df, validate_fields)

    return df

#
# import hypercadaster_ES as hc
# hc.download(wd="data", province_codes=['08','25','17','43'])
# gdf = hc.merge(wd="data", province_codes=['08','25','17','43'])
# gdf.to_parquet(f"{hc.utils.results_dir("data")}/all_catalonia.parquet")
# f"{hc.utils.results_dir("data")}/all_catalonia.parquet"


def validate_fields_df(df, validate_fields):

    for validate_field in validate_fields:
        # df = df.filter()
        for val in validate_field['validate']:
            key = list(val.keys())[0]
            if isinstance(val[key], dict):
                if val[key]['coarce']:
                    df = df.with_columns(
                        pl.when(validate_field['filter'] & (pl.col(key) < val[key]['min']))
                        .then(pl.lit(val[key]['min']))
                        .when(validate_field['filter'] & (pl.col(key) > val[key]['max']))
                        .then(pl.lit(val[key]['max']))
                        .otherwise(pl.col(key))
                        .alias(key))
                else:
                    df = df.with_columns(
                        pl.when(validate_field['filter'] & (pl.col(key) < val[key]['min']))
                        .then(pl.lit(None))
                        .when(validate_field['filter'] & (pl.col(key) > val[key]['max']))
                        .then(pl.lit(None))
                        .otherwise(pl.col(key))
                        .alias(key))
            elif isinstance(val[key], pl.Expr):
                df = df.with_columns(
                    pl.when(validate_field['filter'])
                    .then(val[key])
                    .otherwise(pl.col(key))
                    .alias(key))
            else:
                df = df.with_columns(
                    pl.when(validate_field['filter'])
                    .then(pl.lit(val[key]))
                    .otherwise(pl.col(key))
                    .alias(key))

    return df

def filter_and_map(df, mapping_file):
    # Change the column names
    df = df.select(list(mapping_file.keys()))
    df = df.rename({key: value['name'] for key, value in mapping_file.items()})

    # Casting and validation
    for key, value in mapping_file.items():
        col_name = value['name']
        dtype = value['dtype']
        if 'required' in value:
            required = value['required']
        else:
            required = False

        # Cast the column to the specified type
        if dtype != pl.Boolean:
            df = df.with_columns(pl.col(col_name).cast(dtype))

        # Apply validation if specified
        if 'validation' in value:
            validation = value['validation']

            # Mapping validation for categorical data (str or boolean)
            if 'mapping' in validation:
                if 'printFaultyMappings' in validation.keys():
                    flt = [item for item in df[col_name].unique() if item not in validation['mapping'].keys() and
                           item is not None]
                    if len(flt) > 0:
                        string = (
                            f"Column: {col_name}\n"
                            f"\tParsed from original column {key}\n"
                            f"\tFaulty elements in mapping: {'  '.join(flt)}"
                        )
                        print(string)
                if 'default' in validation.keys():
                    df = df.with_columns(
                        pl.col(col_name).replace_strict(validation['mapping'], default=validation.get('default'))
                    )
                else:
                    df = df.with_columns(
                        pl.col(col_name).replace(validation['mapping'])
                    )

            # Min/Max validation for numerical data (int or float)
            if 'min' in validation or 'max' in validation:
                min_val = validation.get('min', float('-inf'))
                max_val = validation.get('max', float('inf'))
                default_val = validation.get('default', pl.lit(None).cast(dtype))

                df = df.with_columns(
                    pl.when((pl.col(col_name) < min_val) | (pl.col(col_name) > max_val))
                    .then(default_val)
                    .otherwise(pl.col(col_name))
                    .alias(col_name)
                )

        # Cast the column to the specified type
        if dtype == pl.Boolean:
            df = df.with_columns(pl.col(col_name).cast(dtype))
        if required:
            df = df.filter(pl.col(col_name).is_not_null())

    return df

def integrate_envelopes_to_epcs(envelopes,epcs):
    df = envelopes.join(epcs, on=['MainUse', 'IdFromOrganization', 'BuiltArea'])
    return df

def integrate_hvacs_to_epcs(hvacs,epcs):
    df = hvacs.join(epcs,on="IdFromOrganization",how="full",coalesce=True)
    return df