"""
Pushes trail data from the TRANSACTIONAL database to the PUBLICATION database.

    file GDB  --(trails_split_and_join.py)-->  file GDB
       |
       +--(trails_push_mechanism.py)-->  gisdata @ 10.10.10.240   (_edit)
                                              |
                                              +--(THIS SCRIPT)--> gisdata2 @ pg.mapc.org  (_publish)

Same Tier 1 rules as the transactional push, plus a report of what the push
would REMOVE from the live map before it removes it. Tier 1 failure halts that
layer and nothing is published.
"""

import os
import sys
import arcpy
import logging
from datetime import datetime
from dotenv import load_dotenv

import db_connection
from notify import notify, EXIT_OK, EXIT_FAILED, EXIT_GUARD, EXIT_NOOP
from config import (
    TRANS_INSTANCE,
    TRANS_DATABASE,
    TRANS_USER,
    TRANS_FEATURE_DATASET,
    OUT_OF_STATE_MUNI_ID,
)

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

TRANS_PASSWORD = os.environ.get("MAPC_DB_PASSWORD")
if not TRANS_PASSWORD:
    raise ValueError("MAPC_DB_PASSWORD not found in .env — cannot read the source.")

# Separate variable even if the string is identical. Two databases, two
# entries: when one credential rotates, one line changes.
PUB_PASSWORD = os.environ.get("MAPC_PUB_DB_PASSWORD")
if not PUB_PASSWORD:
    raise ValueError(
        "MAPC_PUB_DB_PASSWORD not found in .env — cannot reach pg.mapc.org.\n"
        "Add it, even if it is the same string as MAPC_DB_PASSWORD."
    )

TRANS_SDE_PATH = db_connection.sde_path("mapc_transactional.sde")

PUB_SDE_PATH = db_connection.sde_path("mapc_publication.sde")
PUB_INSTANCE = "pg.mapc.org"
PUB_DATABASE = "gisdata2"
PUB_USER = "mapc"
PUB_FEATURE_DATASET = "gisdata2.mapc.mapc_trails_publish"

# The push is destructive. Set True only after someone has looked at the
# "will REMOVE n record(s)" figures and accepted them. Left False, the script
# validates everything, reports exactly what would change, and writes nothing.
CONFIRM_REMOVALS = True

AUDIT_TABLE = "publication_log"
SCRIPT_VERSION = "2026-08-24"   # bump when the pipeline's behaviour changes
WRITE_AUDIT = True

# Refuse to push if the target would lose more than this fraction of its
# records. A guard against pushing a half-built source over the live map.
MAX_SHRINK_FRACTION = 0.10

LAYERS = [
    {
        "name": "land_line_systems",
        "source": "gisdata.mapc.land_line_systems_edit",
        "target": "gisdata2.mapc.land_line_systems_publish",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_seg_type": [1, 2, 3, 4, 5, 6, 9, 11, 12, 19],
    },
    {
        "name": "bike_facilities",
        "source": "gisdata.mapc.bike_facilities_edit",
        "target": "gisdata2.mapc.bike_facilities_publish",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_fac_type": [1, 2, 3, 4, 5, 7, 9],
    },
    {
        "name": "shared_use_paths",
        "source": "gisdata.mapc.shared_use_paths_edit",
        "target": "gisdata2.mapc.shared_use_paths_publish",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_fac_type": [1, 2, 3],
    },
    {
        "name": "walking_trails",
        "source": "gisdata.mapc.walking_trails_edit",
        "target": "gisdata2.mapc.walking_trails_publish",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_fac_type": [1, 2, 3],
    },
]

CODED_CHECKS = (
    ("fac_stat", "valid_fac_stat"),
    ("fac_type", "valid_fac_type"),
    ("seg_type", "valid_seg_type"),
)

# muni_id = 999 means "more than 100 m from any polygon in the MassGIS
# municipal boundary layer".
EXCLUDE_OUT_OF_STATE_FROM_PUBLICATION = True
BLOCK_OUT_OF_STATE = False

LOG_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    f"trails_publish_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()],
)
log = logging.getLogger(__name__)


def run_tier1_qaqc(cfg, source):
    name = cfg["name"]
    errors = []
    oos = []   # hoisted: the return unpacks it even if the muni_id branch is
               # skipped because the field is missing

    log.info(f"[{name}] Running Tier 1 QA/QC on the transactional source...")

    try:
        total = int(arcpy.management.GetCount(source)[0])
        log.info(f"[{name}] Source records: {total}")

        if total == 0:
            errors.append("Source has 0 records — refusing to publish nothing")
            return False, errors, None

        fields = [f.name for f in arcpy.ListFields(source)]

        null_geom = sum(1 for r in arcpy.da.SearchCursor(source, ["SHAPE@"]) if r[0] is None)
        if null_geom:
            errors.append(f"NULL GEOMETRY: {null_geom} record(s)")

        for fld, key in CODED_CHECKS:
            valid = cfg.get(key)
            if not valid:
                continue
            if fld not in fields:
                errors.append(f"{fld} field missing — cannot validate M5")
                continue
            bad = [r[0] for r in arcpy.da.SearchCursor(source, ["OID@", fld])
                   if r[1] is None or r[1] not in valid]
            if bad:
                errors.append(f"INVALID {fld}: {len(bad)} record(s) outside {valid}. OIDs: {bad[:20]}")

        # M3
        if "muni_id" not in fields:
            errors.append("muni_id field missing — cannot validate M3")
        else:
            bad_muni = []
            with arcpy.da.SearchCursor(source, ["OID@", "muni_id"]) as cur:
                for oid, muni in cur:
                    if muni is None or muni == 0:
                        bad_muni.append(oid)
                    elif muni == OUT_OF_STATE_MUNI_ID:
                        oos.append(oid)

            if bad_muni:
                errors.append(
                    f"INVALID muni_id: {len(bad_muni)} record(s) null/zero. The transactional database should never contain these — "
                    f"re-run the split and the transactional push. OIDs: {bad_muni[:20]}"
                )
            if oos and BLOCK_OUT_OF_STATE:
                errors.append(f"OUT OF STATE: {len(oos)} record(s) with muni_id = {OUT_OF_STATE_MUNI_ID}")
            elif oos and EXCLUDE_OUT_OF_STATE_FROM_PUBLICATION:
                log.info(
                    f"[{name}] {len(oos)} record(s) with muni_id = {OUT_OF_STATE_MUNI_ID} will be EXCLUDED from publication "
                    f"They stay in the transactional database."
                )
            elif oos:
                log.warning(
                    f"[{name}] TIER 2: {len(oos)} record(s) with muni_id = {OUT_OF_STATE_MUNI_ID} will be PUBLISHED. The "
                    f"Dashboard aggregates these tables through a database view — 999 is not a real municipality."
                )

    except Exception as e:
        errors.append(f"QA/QC failed with exception: {e}")

    if not errors:
        log.info(f"[{name}] Tier 1 PASSED")
        return True, [], (total, len(oos))

    log.error(f"[{name}] Tier 1 FAILED — {len(errors)} error(s):")
    for err in errors:
        log.error(f"  {err}")
    return False, errors, None


# Fields deliberately not carried to publication. Keep in step with the
# matching set in trails_push_mechanism.py.
EXPECTED_DROPS = {"display_name", "out_of_state_note", "orig_seq", "_pipe_key"}


def report_field_gaps(name, source, target):
    """
    Append(NO_TEST) maps by field name and silently drops the rest — with a
    matching record count, so nothing looks wrong.
    """
    try:
        def usable(fc):
            return {
                f.name.lower() for f in arcpy.ListFields(fc)
                if f.type not in ("OID", "Geometry", "GlobalID")
                and not f.name.lower().startswith("shape")
                and not f.name.lower().startswith("st_length")
            }

        src, tgt = usable(source), usable(target)
        dropped, empty = sorted(src - tgt), sorted(tgt - src)

        expected = [f for f in dropped if f in EXPECTED_DROPS]
        unexpected = [f for f in dropped if f not in EXPECTED_DROPS]

        if expected:
            log.info(f"[{name}] Not carried, as intended: {expected}")
        if unexpected:
            log.warning(
                f"[{name}] {len(unexpected)} field(s) have no target column and WILL BE SILENTLY DROPPED: {unexpected}"
            )
        if empty:
            log.info(f"[{name}] Target columns with no source field: {empty}")
        if not dropped and not empty:
            log.info(f"[{name}] Schemas reconcile exactly")
    except Exception as e:
        log.warning(f"[{name}] Field reconciliation failed: {e}")


AUDIT_FIELDS = [
    ("layer_name", "TEXT", 100),
    ("published_at", "DATE", None),
    ("record_count", "LONG", None),
    ("source_count", "LONG", None),
    ("excluded_out_of_state", "LONG", None),
    ("previous_count", "LONG", None),
    ("run_by", "TEXT", 100),
    ("script_version", "TEXT", 50),
]


def ensure_audit_table(pub_sde):
    """Path to the audit table, creating it if absent. None if it cannot be
    created -- a failure here must never stop a publication."""
    path = os.path.join(pub_sde, f"{PUB_DATABASE}.mapc.{AUDIT_TABLE}")
    try:
        if arcpy.Exists(path):
            return path
        log.info(f"Creating audit table: {AUDIT_TABLE}")
        arcpy.management.CreateTable(pub_sde, AUDIT_TABLE)
        for fname, ftype, flen in AUDIT_FIELDS:
            if flen:
                arcpy.management.AddField(path, fname, ftype, field_length=flen)
            else:
                arcpy.management.AddField(path, fname, ftype)
        log.info(f"Audit table created with {len(AUDIT_FIELDS)} field(s)")
        return path
    except Exception as e:
        log.warning(
            f"Could not create the audit table ({e}). Publication is unaffected; there will simply be no record of when it ran."
        )
        return None


def write_audit_row(audit_path, name, published, source_count, excluded, previous):
    # Never raises -- an audit failure must not roll back or obscure a
    # successful push.
    if not audit_path:
        return
    try:
        with arcpy.da.InsertCursor(audit_path, [f[0] for f in AUDIT_FIELDS]) as cur:
            cur.insertRow([
                name,
                datetime.now(),
                published,
                source_count,
                excluded,
                previous,
                os.environ.get("USERNAME") or os.environ.get("USER") or "unknown",
                SCRIPT_VERSION,
            ])
    except Exception as e:
        log.warning(f"[{name}] Could not write the audit row: {e}")


def report_last_publication(audit_path):
    """Most recent run per layer, so a dry run answers 'is it current?'"""
    if not audit_path or not arcpy.Exists(audit_path):
        log.info("No publication history yet — this looks like the first run.")
        return
    try:
        latest = {}
        with arcpy.da.SearchCursor(audit_path, ["layer_name", "published_at", "record_count", "run_by"]) as cur:
            for lname, when, count, who in cur:
                if when is None:
                    continue
                if lname not in latest or when > latest[lname][0]:
                    latest[lname] = (when, count, who)
        if not latest:
            log.info("Audit table is empty — nothing published through it yet.")
            return
        log.info("Last published:")
        for lname in sorted(latest):
            when, count, who = latest[lname]
            age = (datetime.now() - when).days
            log.info(
                f"    {lname:20s} {when:%Y-%m-%d %H:%M}  {count:>7} record(s)  "
                f"by {who}  ({age} day(s) ago)"
            )
    except Exception as e:
        log.warning(f"Could not read the publication history: {e}")


def push_layer(name, source, target, pub_sde, source_count, oos_count=0, audit_path=None):
    try:
        target_before = int(arcpy.management.GetCount(target)[0])

        excluding = oos_count if EXCLUDE_OUT_OF_STATE_FROM_PUBLICATION else 0
        expected_count = source_count - excluding
        delta = expected_count - target_before

        held_back = f"holding back {excluding} out-of-state | publishing {expected_count} | " if excluding else ""
        log.info(f"[{name}] source {source_count} | {held_back}target {target_before} | net {delta:+d}")

        report_field_gaps(name, source, target)

        # Publication holds features the transactional database does not.
        # Report the size of the removal rather than performing it quietly.
        if target_before > expected_count:
            removing = target_before - expected_count
            fraction = removing / target_before
            if excluding and removing <= excluding:
                log.warning(
                    f"[{name}] This push will REMOVE {removing} record(s) from the live map ({fraction:.1%} of the layer) — accounted for "
                    f"by the {excluding} out-of-state record(s) being held back."
                )
            else:
                unexplained = removing - excluding
                log.warning(
                    f"[{name}] This push will REMOVE {removing} record(s) from the live map ({fraction:.1%} of the layer). {excluding} are "
                    f"out-of-state records held back on purpose; the other {unexplained} exist in publication but not in the "
                    f"transactional database. Confirm those were intended deletions before proceeding."
                )
            if fraction > MAX_SHRINK_FRACTION:
                log.error(
                    f"[{name}] REFUSING: the target would shrink by {fraction:.1%}, over the {MAX_SHRINK_FRACTION:.0%} limit. "
                    f"If this is genuinely intended, raise MAX_SHRINK_FRACTION deliberately for this run."
                )
                return False

        if not CONFIRM_REMOVALS:
            log.warning(
                f"[{name}] DRY RUN — CONFIRM_REMOVALS is False, so nothing was written. Validation passed and the changes above are what "
                f"would be applied to the live map."
            )
            return True

        # DeleteRows + Append keeps the table, so the Dashboard's database
        # view survives. NEVER replace this with Delete + CopyFeatures.
        editor = None
        try:
            editor = arcpy.da.Editor(pub_sde)
            editor.startEditing(with_undo=True, multiuser_mode=True)
            editor.startOperation()

            log.info(f"[{name}] Deleting existing records (inside edit session)...")
            arcpy.management.DeleteRows(target)

            if excluding:
                # A layer view with a where_clause, so the 999 rows are never
                # read. Filtering here rather than deleting afterwards means
                # they are never briefly visible on the live map.
                where = f"muni_id <> {OUT_OF_STATE_MUNI_ID}"
                view = f"_pub_src_{name}"
                log.info(f"[{name}] Appending with filter: {where}")
                if arcpy.Exists(view):
                    arcpy.management.Delete(view)
                arcpy.management.MakeFeatureLayer(source, view, where)
                try:
                    arcpy.management.Append(inputs=view, target=target, schema_type="NO_TEST")
                finally:
                    if arcpy.Exists(view):
                        arcpy.management.Delete(view)
            else:
                log.info(f"[{name}] Appending from the transactional database...")
                arcpy.management.Append(inputs=source, target=target, schema_type="NO_TEST")

            target_after = int(arcpy.management.GetCount(target)[0])
            if target_after != expected_count:
                log.error(
                    f"[{name}] COUNT MISMATCH — expected {expected_count} (source {source_count} less {excluding} out-of-state), "
                    f"target has {target_after}. ROLLING BACK."
                )
                editor.abortOperation()
                editor.stopEditing(save_changes=False)
                editor = None
                log.error(
                    f"[{name}] Rolled back. The target should still hold its original {target_before} record(s) — verify before retrying."
                )
                return False

            editor.stopOperation()
            editor.stopEditing(save_changes=True)
            editor = None

            held = f", {excluding} held back as out-of-state" if excluding else ""
            log.info(
                f"[{name}] Published — {target_after} record(s) committed (was {target_before}{held}). This is now live on Trailmap for "
                f"Community Profile and the Dashboard."
            )

            # After the commit, deliberately. An audit row for a push that was
            # then rolled back would be worse than no row at all.
            write_audit_row(audit_path, name, target_after, source_count, excluding, target_before)
            return True

        except Exception as push_err:
            log.error(f"[{name}] Push failed inside the edit session: {push_err}")
            if editor is not None:
                try:
                    editor.abortOperation()
                    editor.stopEditing(save_changes=False)
                    log.error(
                        f"[{name}] Rolled back — the target should still hold its original {target_before} record(s). VERIFY THIS: it is "
                        f"the live public map."
                    )
                except Exception as rollback_err:
                    log.error(
                        f"[{name}] ROLLBACK ALSO FAILED: {rollback_err}. The live layer may be EMPTY or partial. Do not retry — check the "
                        f"table and restore from the transactional database."
                    )
            return False

    except Exception as e:
        log.error(f"[{name}] Push failed: {e}")
        return False


def run_pipeline():
    log.info("=" * 60)
    log.info("MAPC Trails PUBLICATION Push — started")
    log.info(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info(f"  source: {TRANS_USER}@{TRANS_INSTANCE}/{TRANS_DATABASE}")
    log.info(f"  target: {PUB_USER}@{PUB_INSTANCE}/{PUB_DATABASE}  <-- LIVE MAP")
    log.info("=" * 60)

    if not CONFIRM_REMOVALS:
        log.warning(
            "CONFIRM_REMOVALS is False — this is a DRY RUN. Everything is "
            "validated and reported; nothing is written."
        )

    try:
        trans_sde = db_connection.make_connection(
            TRANS_SDE_PATH, TRANS_INSTANCE, TRANS_DATABASE,
            TRANS_USER, TRANS_PASSWORD, "transactional",
        )
        pub_sde = db_connection.make_connection(
            PUB_SDE_PATH, PUB_INSTANCE, PUB_DATABASE,
            PUB_USER, PUB_PASSWORD, "publication",
        )
    except Exception as e:
        log.error(f"Connection failed: {e}")
        return EXIT_FAILED, "database connection failed"

    # History first, so even a dry run answers "when was this last published?"
    audit_path = ensure_audit_table(pub_sde) if WRITE_AUDIT else None
    report_last_publication(audit_path)

    results = {}
    for layer in LAYERS:
        name = layer["name"]
        log.info(f"\n--- {name} ---")

        source = os.path.join(trans_sde, TRANS_FEATURE_DATASET, layer["source"])
        target = os.path.join(pub_sde, PUB_FEATURE_DATASET, layer["target"])

        if not arcpy.Exists(source):
            log.error(f"[{name}] Source not found: {layer['source']}")
            results[name] = "FAILED — SOURCE MISSING"
            continue
        if not arcpy.Exists(target):
            log.error(f"[{name}] Target not found: {layer['target']}")
            results[name] = "FAILED — TARGET MISSING"
            continue

        passed, errors, counts = run_tier1_qaqc(layer, source)
        source_count, oos_count = counts if counts else (None, 0)
        if not passed:
            log.error(
                f"[{name}] HALTED — Tier 1 failed with {len(errors)} error(s). "
                f"Nothing was published."
            )
            results[name] = "FAILED — QA/QC"
            continue

        ok = push_layer(
            name, source, target, pub_sde, source_count, oos_count,
            audit_path if CONFIRM_REMOVALS else None,
        )
        if not ok:
            results[name] = "FAILED — PUSH"
        else:
            results[name] = "PUBLISHED" if CONFIRM_REMOVALS else "DRY RUN — validated, nothing written"

    log.info("\n" + "=" * 60)
    log.info("PUBLICATION SUMMARY")
    log.info("=" * 60)
    for k, v in results.items():
        log.info("  %s: %s", k, v)

    failed = [k for k, v in results.items() if "FAILED" in v]
    if failed:
        log.error(f"\n{len(failed)} failure(s): {failed}")
        log.info("=" * 60)
        return EXIT_FAILED, "failed: " + ", ".join(failed)
    elif not CONFIRM_REMOVALS:
        # A dry run writes nothing. Under a schedule thatn is a silent o-op --
        # it looks identical to a successful publication, and the tile job then
        # blocks on a stale publication_log. Report it as a distinct state.
        log.warning(
            "\nDRY RUN — nothing was written. Review the REMOVE figures above — anything not accounted for by the out-of-state hold-back needs "
            "checking — then set CONFIRM_REMOVALS = True. If this was a SCHEDULED run, publication did NOT happen."
        )
        log.info("=" * 60)
        return EXIT_NOOP, "CONFIRM_REMOVALS is False — validated, nothing written"
    else:
        log.info("\nAll layers published.")
        if EXCLUDE_OUT_OF_STATE_FROM_PUBLICATION:
            log.info("muni_id = 999 records were held back and remain in the transactional database only.")
        log.info(
            "Community Profile and the Dashboard are now live on this data.The Trails Overview landing page renders from the AGOL vector tile "
            "cache and is NOT updated by this push."
        )
    log.info("=" * 60)
    return EXIT_OK, ""


if __name__ == "__main__":
    # Default to FAILED so an uncaught exception cannot be reported as success.
    code, detail = EXIT_FAILED, "crashed before completing"
    try:
        code, detail = run_pipeline()
    except Exception as e:
        # Without this the traceback goes to stderr -- nowhere, under Task
        # Scheduler -- and notify() never runs. Exit 1 and total silence.
        log.exception("Unhandled exception -- pipeline aborted")
        detail = f"crashed: {type(e).__name__}: {e}"
    finally:
        db_connection.cleanup()  # don't leave saved creds on disk
    notify("trails_publish_mechanism.py", code, detail, LOG_FILE)
    sys.exit(code)
