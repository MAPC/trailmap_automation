"""
Rebuild the Trailmap vector tile cache and overwrite the AGOL item.

Runs on 52.86.211.230, where the source project lives.
Tiles are a snapshot, not a live connection: publish to gisdata2 FIRST,
then run this. Overwriting the AGOL item cannot be undone.

Usage:
    $env:MAPC_AGOL_USER = "..."
    $env:MAPC_AGOL_PASSWORD = "..."
    & "C:\\Program Files\\ArcGIS\\Pro\\bin\\Python\\envs\\arcgispro-py3\\python.exe" ^
      ".\\publish_vector_tiles.py"
"""

import os
import sys
import arcpy
import shutil
import logging
from datetime import datetime, timedelta

from notify import notify, EXIT_OK, EXIT_FAILED, EXIT_GUARD, EXIT_NOOP

def load_dotenv(path):
    """
    Minimal .env reader -- python-dotenv is not installed on 52.86.211.230 and
    the arcgispro-py3 environment is read-only. Reports a missing file rather
    than swallowing it; the stub this replaced went unread for months.
    """
    if not os.path.exists(path):
        print(f"WARNING: no .env at {path}")
        return False
    with open(path, encoding="utf-8-sig") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))
    return True


load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

APRX_PATH = r"D:\Data\Publishing\transportation\AllTrails\mapc_trails_vector_tiles.aprx"
MAP_NAME = "AllTrails"

OUTPUT_DIR = r"D:\Data\Publishing\transportation\AllTrails\vector_tiles\vptk_files"
PACKAGE_NAME = "mapc_trails_vector_tiles.vtpk"
STAGING_PREFIX = "trails_vector_tiles_staging"

# How many previous generations of archive + source package to keep in AGOL.
# 2 leaves four items: a rollback one deep, plus a spare.
KEEP_GENERATIONS = 2

# The production layer. Its item id and URL survive a replace, which is why the
# app can reference it.
AGOL_ITEM_ID = "bfcb5618827f4cf2a40e2bdad2554513"
AGOL_URL = "https://metroboston.maps.arcgis.com"
KEYRING_SERVICE = "mapc_agol"
AGOL_USER = os.environ.get("MAPC_AGOL_USER") or "ashrestha_mapc"
AGOL_PASSWORD = os.environ.get("MAPC_AGOL_PASSWORD")

# Fall back to Windows Credential Manager (keyring's WinVaultKeyring), so a
# scheduled run needs no password on disk and no session variables.

if not AGOL_PASSWORD:
    try:
        import keyring
        AGOL_PASSWORD = keyring.get_password(KEYRING_SERVICE, AGOL_USER)
    except ImportError:
        pass

TILING_SCHEME = "ONLINE"

# Left as None so the tool derives the scale range from the map, matching what
# the Create Vector Tile Package GP tool does at its defaults.

MIN_CACHED_SCALE = None
MAX_CACHED_SCALE = None

CONFIRM_OVERWRITE = True

REQUIRE_PUBLICATION_TODAY = True

# Read through arcpy rather than psycopg2 -- psycopg2 is not in this machine's
# read-only arcgispro-py3 environment, and cloning a production server's
# environment for one guard is not worth it. An .sde file needs no password
# in the script either.
PUB_SDE = r"D:\Data\Publishing\transportation\AllTrails\pg.mapc.org.sde"
AUDIT_TABLE = "gisdata2.mapc.publication_log"
EXPECTED_LAYERS = 4

# How recent a publication has to be. NOT "today"
PUBLICATION_MAX_AGE_HOURS = 6

# The live cache and a tool-default local build are both ~6.9 MB. A package
# well under that means a shallower cache, not less data.
EXPECTED_SIZE_MB = (5.0, 40.0)

LOG_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    f"vector_tiles_{datetime.now():%Y%m%d_%H%M%S}.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()],
)
log = logging.getLogger(__name__)


def publication_ran_today():
    """
    True if publication_log shows all layers published recently.

    Returns True and warns if the table cannot be READ -- blocking the run
    because the database is briefly unreachable would be worse than the problem
    it guards against. A readable table with no recent row is a definite no.
    """
    if not REQUIRE_PUBLICATION_TODAY:
        log.info("Publication check skipped (REQUIRE_PUBLICATION_TODAY = False)")
        return True

    table = os.path.join(PUB_SDE, AUDIT_TABLE)
    if not arcpy.Exists(table):
        log.warning(
            f"Cannot reach {AUDIT_TABLE} via {os.path.basename(PUB_SDE)}, so the "
            f"publication check cannot run. Proceeding — verify manually that a "
            f"publication ran today."
        )
        return True

    try:
        cutoff = datetime.now() - timedelta(hours=PUBLICATION_MAX_AGE_HOURS)
        rows, newest = [], None
        with arcpy.da.SearchCursor(table, ["layer_name", "published_at", "record_count"]) as cursor:
            for name, when, count in cursor:
                if when is None:
                    continue
                if newest is None or when > newest:
                    newest = when
                if when >= cutoff:
                    rows.append((name, when, count))
    except Exception as e:
        log.warning(
            f"Could not read {AUDIT_TABLE} ({e}). Proceeding — verify manually "
            f"that a publication ran recently."
        )
        return True

    if not rows:
        age = (
            f"{(datetime.now() - newest).total_seconds() / 3600:.0f}h ago "
            f"({newest:%Y-%m-%d %H:%M})"
            if newest else "never"
        )
        log.error(
            f"No publication in the last {PUBLICATION_MAX_AGE_HOURS}h — last was "
            f"{age}. The tiles would be built from data that has not been "
            f"refreshed, and the build would succeed anyway. Run "
            f"trails_publish_mechanism.py first, or set "
            f"REQUIRE_PUBLICATION_TODAY = False for a deliberate rebuild."
        )
        return False

    for name, when, count in sorted(rows, key=lambda r: r[1]):
        log.info(f"  published: {name} — {count} records at {when:%Y-%m-%d %H:%M}")

    if len(rows) < EXPECTED_LAYERS:
        log.error(
            f"Only {len(rows)} of {EXPECTED_LAYERS} layers published in the last "
            f"{PUBLICATION_MAX_AGE_HOURS}h. A partial publication means the tiles "
            f"would mix old and new data."
        )
        return False

    log.info(f"Publication confirmed — {len(rows)} layers in the last {PUBLICATION_MAX_AGE_HOURS}h")
    return True


def build_package():
    if not os.path.exists(APRX_PATH):
        log.error(f"Project not found: {APRX_PATH}")
        return None

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    out_path = os.path.join(OUTPUT_DIR, PACKAGE_NAME)
    if os.path.exists(out_path):
        os.remove(out_path)

    try:
        aprx = arcpy.mp.ArcGISProject(APRX_PATH)
    except Exception as e:
        log.error(f"Could not open the project: {e}")
        return None

    maps = [m.name for m in aprx.listMaps()]
    if MAP_NAME not in maps:
        log.error(f"Map '{MAP_NAME}' not found. Maps in project: {maps}")
        return None
    m = aprx.listMaps(MAP_NAME)[0]

    # A layer reading anything other than gisdata2 _publish would bake stale
    # data and still report success.
    suspect = []
    for lyr in m.listLayers():
        if not lyr.isFeatureLayer:
            continue
        try:
            src = str(lyr.dataSource)
        except Exception:
            src = ""
        if "gisdata2" not in src or "_publish" not in src:
            suspect.append(lyr.name)
    if suspect:
        log.error(f"{len(suspect)} layer(s) do not read gisdata2 _publish: {suspect}")
        return None
    log.info(f"All layers read gisdata2 _publish")

    log.info("Building package...")
    started = datetime.now()
    try:
        arcpy.management.CreateVectorTilePackage(
            in_map=m,
            output_file=out_path,
            service_type=TILING_SCHEME,
            tiling_scheme=None,
            tile_structure="INDEXED",
            min_cached_scale=MIN_CACHED_SCALE or "",
            max_cached_scale=MAX_CACHED_SCALE or "",
            index_polygons=None,
            summary="MAPC Trails vector tiles",
            tags="trails,walking,bicycle,MAPC",
        )
    except Exception as e:
        log.error(f"CreateVectorTilePackage failed: {e}")
        log.error(arcpy.GetMessages(2))
        return None

    elapsed = (datetime.now() - started).total_seconds()
    size_mb = os.path.getsize(out_path) / (1024 * 1024)
    log.info(f"Built in {elapsed:.0f}s — {size_mb:.1f} MB")

    lo, hi = EXPECTED_SIZE_MB
    if not (lo <= size_mb <= hi):
        log.error(f"Size {size_mb:.1f} MB outside expected {lo}–{hi} MB. Not publishing.")
        return None

    return out_path


def prune_old_generations(gis, target_title):
    """
    Delete archive layers and source packages beyond KEEP_GENERATIONS.

    THE ONLY PRUNER. A second implementation used to run immediately before
    this one and delete the same items, so every run logged a phantom "Item
    does not exist or is inaccessible". That one paired archive to source by
    timestamp, which breaks whenever a run leaves one without the other; this
    sorts each kind independently.

    Runs at the START of a replace, not the end: afterwards the live layer is
    freshly built from that run's items and what it references is not certain.
    Never raises -- an untidy folder beats a replace that failed on cleanup.
    """
    for kind in ("archive", "source"):
        prefix = f"{target_title}_{kind}_"
        try:
            found = [
                i for i in gis.content.search(f'title:"{prefix}"', max_items=100)
                if i.title.startswith(prefix)
            ]
        except Exception as e:
            log.warning(f"Could not list {kind} items to prune: {e}")
            continue

        # Titles end with the run stamp, so a title sort is chronological.
        found.sort(key=lambda i: i.title, reverse=True)
        for item in found[KEEP_GENERATIONS:]:
            try:
                item.delete()
                log.info(f"Pruned old {kind}: {item.title}")
            except Exception as e:
                log.warning(f"Could not delete {item.title} ({item.id}): {e}")

        if found:
            log.info(f"Keeping {min(len(found), KEEP_GENERATIONS)} {kind} item(s) of {len(found)}")


def replace_agol(package_path):
    try:
        from arcgis.gis import GIS
    except ImportError:
        log.error("arcgis package not available. conda install -c esri arcgis")
        return False

    if not AGOL_PASSWORD:
        log.error(
            f"No password for {AGOL_USER}. Set $env:MAPC_AGOL_PASSWORD, or store it "
            f"once with: keyring.set_password('{KEYRING_SERVICE}', '{AGOL_USER}', ...)"
        )
        return False

    try:
        gis = GIS(AGOL_URL, AGOL_USER, AGOL_PASSWORD)
        log.info(f"Signed in as {gis.users.me.username}")
    except Exception as e:
        log.error(f"Sign-in failed: {e}")
        return False

    target = gis.content.get(AGOL_ITEM_ID)
    if target is None:
        log.error(f"Item {AGOL_ITEM_ID} not found or not visible to this account.")
        return False
    log.info(f"Target: '{target.title}' owned by {target.owner}")

    if not CONFIRM_OVERWRITE:
        log.warning("CONFIRM_OVERWRITE is False — package built, AGOL untouched.")
        return True

    prune_old_generations(gis, target.title)

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    staging_title = f"{STAGING_PREFIX}_{stamp}"
    archive_name = f"{target.title}_archive_{stamp}"

    # AGOL rejects a duplicate FILENAME in the same folder regardless of title,
    # and the build always writes the same name. Upload a stamped copy.
    staged_file = os.path.join(OUTPUT_DIR, f"{staging_title}.vtpk")
    shutil.copyfile(package_path, staged_file)

    pkg = None
    staging_layer = None
    try:
        log.info(f"Uploading {staging_title}...")
        pkg = gis.content.add(
            item_properties={
                "type": "Vector Tile Package",
                "title": staging_title,
                "tags": "trails,MAPC,staging",
                "snippet": "Temporary staging item for tile replace. Safe to delete.",
            },
            data=staged_file,
        )
        staging_layer = pkg.publish()
        log.info(f"Published staging layer {staging_layer.id}")

        log.info(f"Replacing content, archiving current as {archive_name}...")
        started = datetime.now()

        # replace_service lives on ContentManager (gis.content), NOT on Item --
        # target.replace_service() raises AttributeError. It keeps the target's
        # item id and URL and archives the existing content. Accessible to the
        # content owner or an org admin.
        ok = gis.content.replace_service(
            replace_item=target,
            new_item=staging_layer,
            replaced_service_name=archive_name,
            replace_metadata=False,
        )
        if not ok:
            log.error("replace_service returned False.")
            return False
        log.info(f"Replaced in {(datetime.now() - started).total_seconds():.0f}s")

    except Exception as e:
        log.error(f"Replace failed: {e}")
        log.error("Check AGOL Content for leftover staging items.")
        return False
    finally:
        # The staging package is NOT deleted.
        if pkg is not None:
            try:
                pkg.update(item_properties={
                    "title": f"{target.title}_source_{stamp}",
                    "snippet": (
                        "Source package for the tile layer replaced on "
                        f"{stamp}. The live layer may depend on this — do not "
                        "delete without checking."
                    ),
                })
                log.info(f"Kept source package {pkg.id} (live layer may depend on it)")
            except Exception as e:
                log.warning(f"Could not rename the staging package {pkg.id}: {e}")
        try:
            os.remove(staged_file)
        except Exception:
            pass

    # The item's `modified` timestamp does NOT change on a replace, so it cannot
    # be used to verify. Confirm the archive exists instead.
    archives = [
        i for i in gis.content.search(f'title:"{archive_name}"', max_items=5)
        if i.title == archive_name
    ]
    if archives:
        log.info(f"Archive created: {archives[0].id} — keep it a few days, then delete")
    else:
        log.warning(f"No archive named {archive_name} found. Verify the replace in AGOL.")

    log.info("Verify in Map Viewer, then hard-refresh Trailmap (Ctrl+F5).")
    log.info(
        "Housekeeping: each run leaves an archive layer and a source package. "
        "Neither is deleted automatically."
    )
    return True


def main():
    log.info("=" * 60)
    log.info("MAPC Trails — vector tile cache rebuild")
    log.info(f"  project: {APRX_PATH}")
    log.info(f"  item:    {AGOL_ITEM_ID}  <-- LIVE LANDING PAGE")
    log.info("=" * 60)

    if not publication_ran_today():
        log.error("Aborting before build. Nothing was changed.")
        return EXIT_GUARD, "no recent publication_log row -- tiles not rebuilt"

    package = build_package()
    if not package:
        log.error("Build failed or rejected. Nothing published.")
        return EXIT_FAILED, "package build failed or rejected"

    ok = replace_agol(package)
    log.info("=" * 60)
    log.info("DONE" if ok else "FAILED")
    log.info("=" * 60)
    # Exit code, not just a log line. A scheduled task reads the exit code and
    # nothing else -- an abort that exits 0 reports as success in Task Scheduler
    # while the landing page quietly keeps serving stale tiles.
    return (EXIT_OK, "") if ok else (EXIT_FAILED, "AGOL replace failed")


if __name__ == "__main__":
    code, detail = EXIT_FAILED, "crashed before completing"
    try:
        code, detail = main()
    except Exception as e:
        # Without this the traceback goes to stderr -- nowhere, under Task
        # Scheduler -- and notify() never runs.
        log.exception("Unhandled exception -- pipeline aborted")
        detail = f"crashed: {type(e).__name__}: {e}"
    notify("publish_vector_tiles.py", code, detail, LOG_FILE, heartbeat=True)
    sys.exit(code)
