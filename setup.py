import pathlib
from setuptools import find_packages, setup

HERE = pathlib.Path(__file__).parent

VERSION = '1.1.0'
PACKAGE_NAME = 'epc_CAT'
AUTHOR = 'Jose Manuel Broto, Gerard Mor'
AUTHOR_EMAIL = 'jmbroto@cimne.upc.edu, gmor@cimne.upc.edu'
URL = 'https://github.com/BeeGroup-cimne/epc_CAT'

LICENSE = 'EUPL-1.2'
DESCRIPTION = 'Python library to obtain the Catalan certificates of energy efficiency of buildings, HVAC (Heating, Ventilation, and Air Conditioning) and data joined with external attributes.'
LONG_DESCRIPTION = (HERE / "README.md").read_text(
    encoding='utf-8')
LONG_DESC_TYPE = "text/markdown"

INSTALL_REQUIRES = [
    'numpy>=1.26',
    'polars>=1.0',
    'requests>=2.28',
]

setup(
    name=PACKAGE_NAME,
    version=VERSION,
    description=DESCRIPTION,
    long_description=LONG_DESCRIPTION,
    long_description_content_type=LONG_DESC_TYPE,
    author=AUTHOR,
    author_email=AUTHOR_EMAIL,
    url=URL,
    install_requires=INSTALL_REQUIRES,
    license=LICENSE,
    packages=find_packages(),
    include_package_data=True,
    python_requires='>=3.10',
    classifiers=[
        'Development Status :: 4 - Beta',
        'Intended Audience :: Science/Research',
        'Operating System :: OS Independent',
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.10',
        'Programming Language :: Python :: 3.11',
        'Programming Language :: Python :: 3.12',
        'Topic :: Scientific/Engineering',
    ],
    keywords='energy-performance-certificates epc hvac buildings catalonia open-data',
    project_urls={
        'Bug Reports': 'https://github.com/BeeGroup-cimne/epc_CAT/issues',
        'Source': 'https://github.com/BeeGroup-cimne/epc_CAT',
    }
)
