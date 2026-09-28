"""Stage 5: Sync landline to AGOL feature service
Reads gisdata2.mapc.land_line_systems_publish, splits reg_name on commas, route each part to export_major_trails or export_other_rails on AGOL, 
and replaces each target's content in one applyEdits call with rollbackOnFailure set to True. Rollback is not triggered if there are no features to replace.

"""

import argparse
import csv
import datetime as dt
import getpass
import json
import logging
import os
import sys
from pathlib import Path

import notify

SCRIPT_DIR = Path(__file__).resolve().parent

# False runs every check and writes nothing
# True will execute the script
CONFIRM_WRITE = False

# Set True only after MAJOR_GROUPS has been diffed against production. A write is refused while it is False.
MAJOR_GROUPS_VERIFIED = False

PUB_SDE = r'D:\Data\Publishing\transportation\AllTrails\pg.mapc.org.sde'
SOURCE_FC = 'gisdata2.mapc.land_line_systems_publish'
AUDIT_TABLE = 'gisdata2.mapc.publication_log'
AUDIT_LAYER_NAME = 'land_line_systems'
REQUIRE_RECENT_PUBLOCATION = True
PUBLICATION_MAX_AGE_HOURS = 6

SYNC_LOG_TABLE = 'landline_sync_log'
WRITE_SYNC_LOG = True

AGOL_URL = 'https://metroboston.maps.arcgis.com'
KEYRING_SERVICE = 'mapc_agol'

# used when MAPC_AGOL_USER is not set.
AGOL_USER_DEFAULT = "ashrestha_mapc" 

MAJOR_URL = ('https://services.arcgis.com/c5WwApDsDjRhIVkH/arcgis/rest/services/export_major_trails/FeatureServer/0')
OTHER_URL = ('https://services.arcgis.com/c5WwApDsDjRhIVkH/arcgis/rest/services/export_other_trails/FeatureServer/0')

#Maps a grouped_reg_name written to the major target to the exact reg_name parts that route to it.
MAJOR_GROUPS = {
    'Bay Circuit': [
        'Bay Circuit',
        'Bay Circuit Alternate'
    ],
    'Northern Strand': [
        'Northern Strand',
    ],
    'Minuteman': [
        'Minuteman',
        'Minuteman Bikeway',
    ],
    'Neponset River': [
        'Neponset River',
        'Neponset Riverwalk', 
        'Neponset River Trail',  
    ],
    'Charles River Greenway': [
        'Charles River Greenway',
        'Charles River',
        'Charles River Link', 
    ],
    'Bruce Freeman': [
        'Bruce Freeman',
    ],
    'Mass Central': [
        'Mass Central',
    ],
    'ECG': [
        'ECG',
    ],
}


 