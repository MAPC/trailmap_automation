"""Stage 5: Sync landline to AGOL feature service
Reads gisdata2.mapc.land_line_systems_publish, splits reg_name on commas, route each part to export_major_trails or export_other_trails on AGOL, 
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

SCRIPT_VERSION = '2026-09-28-r3'

# False runs every check and writes nothing
# True will execute the script
CONFIRM_WRITE = False

# Set True only after MAJOR_GROUPS has been diffed against production. A write is refused while it is False.
MAJOR_GROUPS_VERIFIED = False

PUB_SDE = r'D:\Data\Publishing\transportation\AllTrails\pg.mapc.org.sde'
SOURCE_FC = 'gisdata2.mapc.land_line_systems_publish'
AUDIT_TABLE = 'gisdata2.mapc.publication_log'
AUDIT_LAYER_NAME = 'land_line_systems'
REQUIRE_RECENT_PUBLICATION = True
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

# Written to the major target only. The real field casing is resolved at run time from service definition.
GROUPED_FIELD = 'grouped_reg_name'

#Refuse to run if any major group matched no segments
REQUIRE_ALL_MAJOR_GROUPS = True

# Refuse to write that shrinks a target below this share of its live count
MIN_KEEP_RATIO = 0.75

# Refuse a payload above this size rather than split it across calls.
MAX_PAYLOAD_MB = 10

NEAR_MAX_MIX_DISTANCE = 2
NEAR_MISS_MIN_LENGTH = 6

# Timezone applied to naive source datetimes before converting to epoch
# milliseconds. None leaves them naive, True reads them as UTC, False reads
# them as VM-local. None and False produce the same value; None means the
# question is open, False means it has been answered.
SOURCE_DATES_ARE_UTC = None

BACKUP_DIR = SCRIPT_DIR / 'landline_sync_backups'
KEEP_BACKUPS = 6

# Maximum features a hosted service returns in one query page
QUERY_PAGE = 1000

# Target fields excluded from the source to target copy
SKIP_TARGET_TYPES = frozenset([
    "esriFieldTypeOID",
    "esriFieldTypeGlobalID",
    "esriFieldTypeGeometry",
])

SKIP_TARGET_NAMES = frozenset([
    "shape__length",
    "shape__area",
    "creationdate",
    "creator",
    "editdate",
    "editor",
    "reg_name",
    GROUPED_FIELD.lower(),
])

SYNC_LOG_FIELDS = (
    ('layer_name','TEXT', 64),
    ('synced_at', 'DATE', None),
    ('source_count', 'LONG', None),
    ('major_count', 'LONG', None),
    ('other_count', 'LONG', None),
    ('near_miss_count', 'LONG', None),
    ('no_name_count', 'LONG', None),
    ('run_by', 'TEXT', 64),
    ('last_modified_by', 'TEXT', 64),
    ('script_version', 'TEXT', 32),
)

STAMP = dt.datetime.now().strftime("%Y-%m-%d_%H%M%S")
LOG_DIR = SCRIPT_DIR / 'logs'
LOG_DIR.mkdir(exist_ok=True)
LOG_FILE = LOG_DIR / f'sync_landline_trails_{STAMP}.log'

logging.basicConfig(
    level = logging.INFO,
    format = "%(asctime)s %(levelname)-7s %(message)s",
    handlers = [
        logging.FileHandler(LOG_FILE, encoding = 'utf-8'),
        logging.StreamHandler(),
    ],
)

log =logging.getLogger('stage5')


def load_env(path):
    """
    Sets environment variables from a KEY=value file.
    Existing environment variables win. Runs before logging is configured, so it prints rather than logs.

    Args:
    path = pathlib.Path to the .env file.
    """
    if not path.exists():
        print(f'Warning: {path} not found.')
        return
    for line in path.read_text(encoding = 'utf-8-sig').splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, value = line.split('=',1)
        os.environ.setdefault(key.strip(),value.strip().strip('"').strip("'"))


def as_count(result):
    """
    Return a feature count from a return_count_only query result.

    Args:
    result: A int of newer arcgis releases, {'count':n} on older ones.

    Returns:
    The count as an int
    """
    if isinstance(result, dict):
        return list(result.get('count',0))
    return int(result)

def as_oids(result):
    """
    Returns a list of OIDs from a return_ids_only query result.

    Args:
    result: A list on newer arcgis releases, {'objectids: [...]} on older ones, or None.

    Returns:
    A list of object IDs.
    """

    if isinstance(result, dict):
        return list(result.get('objectIds') or [])
    return list(result or [])

def query_all(layer, label):
    """
    Queries every feature in a layer, one page at a time.

    Args:
        layer: An arcgis.features.FeatureLayer
        label: Layer name used in messages.
    
    Returns:
        A list of arcgis.features.Feature.

    Raises:
        RuntimeError: If the number of features read does not match the count the service reports.
    """
    features = []
    offset = 0
    while True:
        page = layer.query(
            where = '1=1',
            out_fields = '*',
            return_geometry = True,
            result_offset = offset,
            result_record_count = QUERY_PAGE,
        )
        features.extend(page.features)
        if len(page.features) < QUERY_PAGE:
            break
        offset += len(page.features)

    expected = as_count(layer.query(where = '1=1',  return_count_only = True))
    if len(features) != expected:
        raise RuntimeError(
            f'{label}: read {len(features)} features but the service reports {expected}; refusing to treat this as complete'
        )
    return features


