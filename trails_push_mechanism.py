"""
Pushes edited trail data from the local file GDB to transactional PostgreSQL.

Per layer: Tier 1 QA/QC on the GDB data, a field reconciliation report, then
delete + append inside an edit session so a failure rolls back instead of
leaving the target empty. Tier 1 failure halts that layer, nothing is pushed.

Run trails_split_and_join.py FIRST. This reads the *_split feature classes it
produces, NOT the *_edit source layers -- those are unsplit and carry
unassigned muni_id.
"""

import os
import sys
import arcpy
import logging
from datetime import datetime, timedelta
from dotenv import load_dotenv

import db_connection
from notify import notify, EXIT_OK, EXIT_FAILED, EXIT_GUARD, EXIT_NOOP
from config import (
    WORK_GDB,
    TRANS_INSTANCE,
    TRANS_DATABASE,
    TRANS_USER,
    TRANS_FEATURE_DATASET as FEATURE_DATASET_NAME,
    OUT_OF_STATE_MUNI_ID,
)

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

DB_PASSWORD = os.environ.get("MAPC_DB_PASSWORD")
if not DB_PASSWORD:
    raise ValueError("MAPC_DB_PASSWORD not found in .env file. Cannot connect to database.")

TEMP_SDE_PATH = db_connection.sde_path("mapc_transactional.sde")

# muni_id 999 means "outside Massachusetts", assigned by trails_split_and_join.py
BLOCK_OUT_OF_STATE = False

REQUIRE_RECENT_SPLIT = True
SPLIT_LOG_TABLE = "split_log"
SPLIT_MAX_AGE_HOURS = 6  # roughly one editing session

# Explicitly named layers only -- never wildcard the schema.
LAYERS = [
    {
        "name": "walking_trails_edit",
        "source": os.path.join(WORK_GDB, "walking_trails_split"),
        "fc_name": "gisdata.mapc.walking_trails_edit",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_fac_type": [1, 2, 3],
    },
    {
        "name": "bike_facilities_edit",
        "source": os.path.join(WORK_GDB, "bike_facilities_split"),
        "fc_name": "gisdata.mapc.bike_facilities_edit",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_fac_type": [1, 2, 3, 4, 5, 7, 9],
    },
    {
        "name": "shared_use_paths_edit",
        "source": os.path.join(WORK_GDB, "shared_use_paths_split"),
        "fc_name": "gisdata.mapc.shared_use_paths_edit",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_fac_type": [1, 2, 3],
    },
    {
        "name": "land_line_systems_edit",
        "source": os.path.join(WORK_GDB, "land_line_systems_split"),
        "fc_name": "gisdata.mapc.land_line_systems_edit",
        "valid_fac_stat": [1, 2, 3, 4],
        "valid_seg_type": [1, 2, 3, 4, 5, 6, 9, 11, 12, 19],
    },
    # {"name": "trail_heads_edit", ...},  # points, not lines -- needs its own QA
]

# Tier 1 coded-value checks. seg_type only exists on landline and fac_type only
# on the others, so each layer runs whichever of these it actually configured.
CODED_FIELDS = ["fac_stat", "fac_type", "seg_type"]

LOG_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    f"trails_push_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()]
)
log = logging.getLogger(__name__)


def split_ran_recently(sde_path, layer_names):
    """
    True if split_log shows every layer split within SPLIT_MAX_AGE_HOURS.

    Returns True and warns if the table cannot be READ -- a check that blocks
    the push because the table is missing would be worse than the problem it
    guards against. A readable table with no recent row is a definite no.
    """
    if not REQUIRE_RECENT_SPLIT:
        log.info("Split check skipped (REQUIRE_RECENT_SPLIT = False)")
        return True, set()

    table = os.path.join(sde_path, f"{TRANS_DATABASE}.mapc.{SPLIT_LOG_TABLE}")
    if not arcpy.Exists(table):
        log.warning(
            f"{SPLIT_LOG_TABLE} not found, so the split check cannot run. "
            f"Proceeding -- verify manually that the split ran."
        )
        return True, set()

    try:
        cutoff = datetime.now() - timedelta(hours=SPLIT_MAX_AGE_HOURS)
        recent, newest = {}, {}
        with arcpy.da.SearchCursor(table, ["layer_name", "split_at", "output_count"]) as cur:
            for lname, when, count in cur:
                if when is None:
                    continue
                if lname not in newest or when > newest[lname][0]:
                    newest[lname] = (when, count)
                if when >= cutoff:
                    recent[lname] = (when, count)
    except Exception as e:
        log.warning(f"Could not read {SPLIT_LOG_TABLE} ({e}). Proceeding -- verify manually that the split ran.")
        return True, set()

    stale = set()
    for lname in layer_names:
        if lname in recent:
            when, count = recent[lname]
            log.info(f"  split: {lname} -- {count} records at {when:%Y-%m-%d %H:%M}")
            continue

        stale.add(lname)
        if lname not in newest:
            log.error(f"  NO SPLIT EVER RECORDED: {lname}")
        else:
            when, _ = newest[lname]
            age = (datetime.now() - when).total_seconds() / 3600
            log.error(
                f"  NO RECENT SPLIT: {lname} -- last split {age:.0f}h ago "
                f"({when:%Y-%m-%d %H:%M}). Its *_split layer is from that run."
            )

    if stale:
        log.error(
            f"{len(stale)} layer(s) have no split in the last {SPLIT_MAX_AGE_HOURS}h: {sorted(stale)}. Pushing them would send "
            f"the previous run's output. Re-run trails_split_and_join.py, or set REQUIRE_RECENT_SPLIT = False for a deliberate re-push."
        )
        return False, stale

    log.info(f"Split confirmed -- {len(layer_names)} layer(s) within {SPLIT_MAX_AGE_HOURS}h")
    return True, set()


def run_tier1_qaqc(cfg):
    name, source = cfg["name"], cfg["source"]
    errors = []
    total = None

    log.info(f"[{name}] Running Tier 1 QA/QC...")

    try:
        total = int(arcpy.management.GetCount(source)[0])
        log.info(f"[{name}] Total records: {total}")

        flds = [f.name for f in arcpy.ListFields(source)]

        nulls = sum(1 for row in arcpy.da.SearchCursor(source, ["OID@", "SHAPE@"]) if row[1] is None)
        if nulls:
            errors.append(f"NULL GEOMETRY: {nulls} records have null geometry")

        for fld in CODED_FIELDS:
            valid = cfg.get(f"valid_{fld}")
            if not valid:
                continue
            if fld not in flds:
                errors.append(f"{fld} field missing — cannot validate M5")
                continue

            bad = [row[0] for row in arcpy.da.SearchCursor(source, ["OID@", fld])
                   if row[1] is None or row[1] not in valid]
            if bad:
                errors.append(
                    f"INVALID {fld}: {len(bad)} records with invalid/null {fld} "
                    f"(valid: {valid}). OIDs: {bad[:20]}"
                )

        # M3 -- muni_id has to be a real town before anything aggregates by town
        if "muni_id" not in flds:
            errors.append("muni_id field missing — cannot validate M3")
        else:
            no_muni, out_of_state = [], []
            with arcpy.da.SearchCursor(source, ["OID@", "muni_id"]) as cur:
                for oid, muni in cur:
                    if muni is None or muni == 0:
                        no_muni.append(oid)
                    elif muni == OUT_OF_STATE_MUNI_ID:
                        out_of_state.append(oid)

            if no_muni:
                errors.append(
                    f"INVALID muni_id: {len(no_muni)} records with null/zero muni_id. Run trails_split_and_join.py on this layer first. "
                    f"OIDs: {no_muni[:20]}"
                )

            if out_of_state and BLOCK_OUT_OF_STATE:
                errors.append(
                    f"OUT OF STATE muni_id: {len(out_of_state)} records with muni_id = {OUT_OF_STATE_MUNI_ID}. BLOCK_OUT_OF_STATE is True. "
                    f"OIDs: {out_of_state[:20]}"
                )
            elif out_of_state:
                log.warning(
                    f"[{name}] TIER 2: {len(out_of_state)} record(s) have muni_id = {OUT_OF_STATE_MUNI_ID} (outside MA). Not blocked. "
                    f"These will not aggregate to a real municipality — check out_of_state_note before anything sums trail miles by town."
                )

    except Exception as e:
        errors.append(f"QA/QC check failed with exception: {str(e)}")

    if not errors:
        log.info(f"[{name}] Tier 1 QA/QC PASSED")
        return True, [], total

    log.error(f"[{name}] Tier 1 QA/QC FAILED — {len(errors)} error(s):")
    for err in errors:
        log.error(f"  {err}")
    return False, errors, None


def run_tier2_warnings(cfg):
    name, source = cfg["name"], cfg["source"]
    log.info(f"[{name}] Running Tier 2 warnings...")

    try:
        flds = [f.name for f in arcpy.ListFields(source)]
        for fld in ["local_name", "reg_name", "prop_name", "length_ft"]:
            if fld not in flds:
                continue
            missing = sum(
                1 for row in arcpy.da.SearchCursor(source, [fld])
                if row[0] is None or str(row[0]).strip() == ""
            )
            if missing:
                log.warning("[%s] TIER 2: %d records missing %s", name, missing, fld)
    except Exception as e:
        log.warning(f"[{name}] Tier 2 check failed: {str(e)}")


# Fields we have deliberately decided not to carry across.
# todo: move to config.py once the transactional schema stops moving
EXPECTED_DROPS = {"display_name", "orig_seq", "_pipe_key"}


def report_field_gaps(cfg, target):
    """
    Append with schema_type="NO_TEST" maps fields by name and SILENTLY DROPS
    anything the target does not have -- with a matching record count, so
    nothing looks wrong. out_of_state_note is the case that matters: it is the
    audit trail for every muni_id = 999 assignment.

    Reports the gap, does not block. Adding columns to the transactional schema
    is a deliberate act, not something a push script should do.
    """
    name = cfg["name"]

    def real_fields(fc):
        return {f.name.lower() for f in arcpy.ListFields(fc)
                if f.type not in ("OID", "Geometry", "GlobalID")
                and not f.name.lower().startswith("shape")}

    try:
        src, tgt = real_fields(cfg["source"]), real_fields(target)
        dropped, empty = sorted(src - tgt), sorted(tgt - src)

        if dropped:
            expected = [f for f in dropped if f in EXPECTED_DROPS]
            unexpected = [f for f in dropped if f not in EXPECTED_DROPS]
            if expected:
                log.info(f"[{name}] Not carried to the target, as intended: {expected}")
            if unexpected:
                log.warning(
                    f"[{name}] {len(unexpected)} source field(s) have no target column and WILL BE SILENTLY DROPPED by Append: {unexpected}"
                )
            if "out_of_state_note" in unexpected:
                log.error(
                    f"[{name}] 'out_of_state_note' is being dropped. It is the audit trail for every muni_id = 999 assignment. Run "
                    f"add_out_of_state_note.py."
                )
        if empty:
            log.info(f"[{name}] {len(empty)} target column(s) have no source field and will be left null: {empty}")
        if not dropped and not empty:
            log.info(f"[{name}] Schemas reconcile — no fields dropped or left null")

    except Exception as e:
        log.warning(f"[{name}] Field reconciliation failed: {str(e)}")


def push_layer(cfg, sde_path, source_count):
    """
    Replaces the target's records with the source's, inside an edit session.

    Without the transaction, an Append that fails for any reason -- schema
    mismatch, dropped connection, lock -- leaves the transactional table EMPTY,
    and the count check afterwards only reports the loss instead of preventing
    it. Everything below exists to keep that failure recoverable.
    """
    name, source = cfg["name"], cfg["source"]
    target = os.path.join(sde_path, FEATURE_DATASET_NAME, cfg["fc_name"])

    try:
        if not arcpy.Exists(target):
            log.error(f"[{name}] Target does not exist: {target}")
            return False

        target_before = int(arcpy.management.GetCount(target)[0])
        log.info(f"[{name}] Source: {source_count} records | target before push: {target_before} records")

        if source_count == 0:
            log.error(f"[{name}] Source has 0 records. Refusing to replace {target_before} target record(s) with nothing.")
            return False

        report_field_gaps(cfg, target)

        editor = None
        try:
            # multiuser_mode=True is correct for a non-versioned enterprise
            # geodatabase; with_undo=True is what makes the rollback possible.
            editor = arcpy.da.Editor(sde_path)
            editor.startEditing(with_undo=True, multiuser_mode=True)
            editor.startOperation()

            log.info(f"[{name}] Deleting existing records (inside edit session)...")
            arcpy.management.DeleteRows(target)

            log.info(f"[{name}] Appending records from file GDB...")
            arcpy.management.Append(inputs=source, target=target, schema_type="NO_TEST")

            target_after = int(arcpy.management.GetCount(target)[0])
            if target_after != source_count:
                log.error(
                    f"[{name}] RECORD COUNT MISMATCH — source: {source_count}, "
                    f"target: {target_after}. ROLLING BACK."
                )
                editor.abortOperation()
                editor.stopEditing(save_changes=False)
                editor = None
                log.error(
                    f"[{name}] Rolled back. Target should still hold its original {target_before} record(s) — verify before retrying."
                )
                return False

            editor.stopOperation()
            editor.stopEditing(save_changes=True)
            editor = None

            log.info(f"[{name}] Push complete — {target_after} records committed (was {target_before})")
            return True

        except Exception as push_err:
            log.error(f"[{name}] Push failed inside edit session: {str(push_err)}")
            if editor is not None:
                try:
                    editor.abortOperation()
                    editor.stopEditing(save_changes=False)
                    log.error(
                        f"[{name}] Rolled back — target should still hold its original {target_before} record(s). VERIFY THIS before retrying."
                    )
                except Exception as rollback_err:
                    log.error(
                        f"[{name}] ROLLBACK ALSO FAILED: {rollback_err}. The target may be EMPTY or partially written. Do not retry — check the table "
                        f"and restore from the file GDB manually."
                    )
            return False

    except Exception as e:
        log.error(f"[{name}] Push failed with exception: {str(e)}")
        return False


def run_pipeline():
    log.info("=" * 60)
    log.info("MAPC Trails Push Pipeline — started")
    log.info(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 60)

    if len(LAYERS) > 1:
        log.warning(
            f"{len(LAYERS)} layers configured. A failure partway through leaves some "
            f"layers pushed and others not. Consider running one at a time."
        )

    try:
        sde_path = db_connection.make_connection(
            TEMP_SDE_PATH, TRANS_INSTANCE, TRANS_DATABASE, TRANS_USER, DB_PASSWORD, "transactional",
        )
    except Exception as e:
        log.error(f"Failed to create database connection: {str(e)}")
        return EXIT_FAILED, "database connection failed"

    # These are the SPLIT script's layer names -- e.g. "land_line_systems_edit"
    # -- which is what it writes to split_log.
    ok, stale = split_ran_recently(sde_path, [l["name"] for l in LAYERS])
    if not ok:
        log.error("Aborting. Nothing was pushed.")
        return EXIT_GUARD, "split_log stale or missing: " + ", ".join(stale)

    results = {}
    for layer in LAYERS:
        name = layer["name"]
        log.info(f"\n Processing {name}")

        if not arcpy.Exists(layer["source"]):
            log.error(f"[{name}] Source does not exist: {layer['source']}")
            results[name] = "FAILED — SOURCE MISSING"
            continue

        passed, errors, source_count = run_tier1_qaqc(layer)
        if not passed:
            log.error(
                f"[{name}] HALTED — Tier 1 QA/QC failed. "
                f"Fix {len(errors)} error(s) and rerun. Nothing was pushed."
            )
            results[name] = "FAILED — QA/QC"
            continue

        run_tier2_warnings(layer)
        results[name] = "SUCCESS" if push_layer(layer, sde_path, source_count) else "FAILED — PUSH ERROR"

    log.info("\n" + "=" * 60)
    log.info("PIPELINE SUMMARY")
    log.info("=" * 60)
    for layer_name, status in results.items():
        log.info(f"  {layer_name}: {status}")

    failed = [k for k, v in results.items() if "FAILED" in v]
    if failed:
        log.error(f"\nPipeline completed with {len(failed)} failure(s): {failed}")
    else:
        log.info("\nAll layers pushed successfully.")
    log.info("=" * 60)

    # Exit code, not just a log line. A scheduled task reads the exit code and
    # nothing else -- a failure that exits 0 reports as success in Task
    # Scheduler and nobody finds out. See notify.py for the code meanings.
    if failed:
        return EXIT_FAILED, "failed: " + ", ".join(f"{k} ({results[k]})" for k in failed)
    return EXIT_OK, ""


if __name__ == "__main__":
    code, detail = EXIT_FAILED, "crashed before completing"
    try:
        code, detail = run_pipeline()
    except Exception as e:
        log.exception("Unhandled exception -- pipeline aborted")
        detail = f"crashed: {type(e).__name__}: {e}"
    finally:
        db_connection.cleanup()
    notify("trails_push_mechanism.py", code, detail, LOG_FILE)
    sys.exit(code)
