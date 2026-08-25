"""
Shared PostgreSQL connection helper for the MAPC trails pipeline scripts.

trails_split_and_join.py, trails_push_mechanism.py, and
trails_publish_mechanism.py each need their own arcpy .sde connection
file(s) with saved credentials. This module owns that: a random per-run
directory (never a fixed, predictable temp path — a stale connection file
there would keep authenticating with a rotated-out password) and one call
to build and verify each connection.
"""

import arcpy
import logging
import os
import tempfile

log = logging.getLogger(__name__)

# TemporaryDirectory over mkdtemp+rmtree: same random-per-run path, but also
# has a GC/exit finalizer as a backstop if a caller's cleanup() is skipped.
_CONN_DIR = tempfile.TemporaryDirectory(prefix="mapc_trails_conn_")


def sde_path(filename):
    """Build a path for a connection file inside this run's connection dir."""
    return os.path.join(_CONN_DIR.name, filename)


def cleanup():
    """Remove the connection dir so saved credentials don't outlive the run."""
    try:
        _CONN_DIR.cleanup()
    except OSError:
        pass


def make_connection(path, instance, database, user, password, label):
    """Create the .sde fresh, then prove it actually works."""
    folder, fname = os.path.split(path)
    log.info(f"Creating {label} connection: {path}")
    arcpy.management.CreateDatabaseConnection(
        out_folder_path=folder,
        out_name=fname,
        database_platform="POSTGRESQL",
        instance=instance,
        account_authentication="DATABASE_AUTH",
        username=user,
        password=password,
        save_user_pass="SAVE_USERNAME",
        database=database,
    )

    # A .sde file existing proves nothing — the one on the K: drive exists and
    # cannot authenticate outside ArcGIS Pro. Verify by listing.
    prev = arcpy.env.workspace
    try:
        arcpy.env.workspace = path
        datasets = arcpy.ListDatasets() or []
    finally:
        arcpy.env.workspace = prev

    if not datasets:
        raise RuntimeError(
            f"{label} connection created but no datasets are visible. "
            f"Check the credentials for {user}@{instance}/{database}."
        )
    log.info(f"{label} verified — {len(datasets)} dataset(s) visible")
    return path