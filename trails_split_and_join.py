"""
Splits trail layers at municipal boundaries and assigns muni_id.

Run before trails_push_mechanism.py -- the push reads the *_split feature
classes this writes.
"""

import os
import sys
import logging
from datetime import datetime

import arcpy
from dotenv import load_dotenv

import db_connection
import trail_name_cleanup
from notify import notify, EXIT_OK, EXIT_FAILED, EXIT_GUARD, EXIT_NOOP
from config import (
    FILE_GDB,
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
    raise ValueError("MAPC_DB_PASSWORD not found in .env file.")

# Transactional PostgreSQL: created fresh each run
TEMP_SDE_PATH = db_connection.sde_path("mapc_transactional.sde")

# Municipal boundary layer: confirmed in transactional PostgreSQL
MUNI_BOUNDARY_FC = "gisdata.mapc.massgis_muni_boundaries"

# massgis_muni_boundaries still assigns muni_id. This layer ONLY answers 'is
# this in Massachusetts?'
MA_BOUNDARY_FC = "gisdata.mapc.ma_boundary_census"

IN_STATE_RELATIONSHIP = "WITHIN"

# Nearest-municipality search radius for an in-state segment. Only segments
# out over water ever get this far.
# NEAREST_MUNI_SEARCH_RADIUS = "2000 Meters"   # too short, missed the harbor
NEAREST_MUNI_SEARCH_RADIUS = "20000 Meters"

OFFSHORE_THRESHOLD = 0

SPLIT_SEARCH_RADIUS = "0.5 Meters"

# Segments shorter than this after the boundary overlay are reported as
# Tier 2 warnings.
MIN_SEGMENT_LENGTH_FT = 20

# Everything this pipeline WRITES goes to WORK_GDB on local disk. FILE_GDB is
# read-only to the pipeline
SPLIT_OUTPUT_GDB = WORK_GDB

# Audit table recording which layers this script actually completed.
# Lives in the transactional database beside the trails tables, so the push can
# read it over the connection it already has.
SPLIT_LOG_TABLE = "split_log"
WRITE_SPLIT_LOG = True

# Clean reg_name on the working copy: spacing, and the renames listed in
# trail_name_rules.csv.
CLEAN_TRAIL_NAMES = True

LAYERS = [
    # landline is a corridor reference layer, not a trail: crossings are
    # meaningless on it and its names always come from the editor
    {
        "name": "land_line_systems_edit",
        "source": os.path.join(FILE_GDB, "land_line_systems_edit"),
        "split_at_intersections": False,
        "allow_autoname": False,
    },
    {"name": "bike_facilities_edit",
     "source": os.path.join(FILE_GDB, "bike_facilities_edit"),
     "split_at_intersections": True, "allow_autoname": False},
    {"name": "shared_use_paths_edit",
     "source": os.path.join(FILE_GDB, "shared_use_paths_edit"),
     "split_at_intersections": True, "allow_autoname": False},
    {"name": "walking_trails_edit",
     "source": os.path.join(FILE_GDB, "walking_trails_edit"),
     "split_at_intersections": True, "allow_autoname": False},
]

LOG_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    f"trails_split_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)


def cleanup(*fcs):
    for fc in fcs:
        if fc and arcpy.Exists(fc):
            try:
                arcpy.management.Delete(fc)
            except Exception as e:
                log.warning(f"Could not delete {fc}: {e}")

def field_names(fc):
    return [f.name for f in arcpy.ListFields(fc)]


# Attributes carried onto trail segments by a join/overlay against the
# municipal boundary layer.
BOUNDARY_JOIN_FIELDS = {
    "town", "town_id", "type", "county", "fips_stco", "fourcolor",
    "pop1960", "pop1970", "pop1980", "pop1990", "pop2000",
    "pop2010", "pop2020", "popch10_20", "area_acres", "area_sqmi",
    "join_count", "target_fid", "near_fid", "near_dist", "in_fid",
}


def _is_boundary_join_field(fname):
    """True for a field carried in by a join/overlay against the municipal
    boundary layer, including FID_ prefixes and _1/_2 collision suffixes
    (Merge/SpatialJoin append these to names that collide)."""
    low = fname.lower()
    if low.startswith("fid_"):
        return True
    base = low.rstrip("0123456789").rstrip("_")
    return low in BOUNDARY_JOIN_FIELDS or base in BOUNDARY_JOIN_FIELDS


def _stamp_pipe_key(fc):
    """Add (if missing) and populate _pipe_key with each row's OID, so a
    lineage key travels with the geometry through copies/joins instead of
    relying on row order or OID stability surviving them."""
    if "_pipe_key" not in field_names(fc):
        arcpy.management.AddField(fc, "_pipe_key", "LONG")
    with arcpy.da.UpdateCursor(fc, ["OID@", "_pipe_key"]) as cursor:
        for row in cursor:
            row[1] = row[0]
            cursor.updateRow(row)


def split_at_trail_intersections(layer_config):
    """Split trails where they cross another trail of a different fac_stat or
    fac_type. Same on both fields, leave it alone -- otherwise loops and long
    continuous runs get chopped into dozens of pieces.

    Returns the split output, or a copy of the source if nothing qualifies.
    """
    name = layer_config["name"]
    source = layer_config["source"]

    intersect_points = os.path.join(WORK_GDB, f"_temp_{name}_trail_intersect_pts")
    split_output = os.path.join(WORK_GDB, f"_temp_{name}_trail_split")

    cleanup(intersect_points, split_output)

    try:
        log.info(f"[{name}] Finding qualifying trail-trail intersections...")

        all_intersect = os.path.join(WORK_GDB, f"_temp_{name}_all_intersect")
        cleanup(all_intersect)

        arcpy.analysis.Intersect(
            in_features=[source, source],
            out_feature_class=all_intersect,
            output_type="POINT"
        )

        all_count = int(arcpy.management.GetCount(all_intersect)[0])
        log.info(f"[{name}] Total trail-trail intersection points: {all_count}")

        if all_count == 0:
            log.info(f"[{name}] No trail-trail intersections found")
            cleanup(all_intersect)
            arcpy.management.CopyFeatures(source, split_output)
            return split_output

        qualifying_points = os.path.join(WORK_GDB, f"_temp_{name}_qualifying_pts")
        cleanup(qualifying_points)

        fields = field_names(all_intersect)

        # seg_type stands in for fac_type on land_line_systems_edit
        stat_field_1 = "fac_stat_1" if "fac_stat_1" in fields else None
        type_field_1 = "fac_type_1" if "fac_type_1" in fields else None
        segtype_field_1 = "seg_type_1" if "seg_type_1" in fields else None

        if not stat_field_1 and not type_field_1 and not segtype_field_1:
            # Can't determine difference: fall back to splitting all intersections
            log.warning(f"[{name}] Could not find fac_stat_1/fac_type_1/seg_type_1 fields: splitting all intersections")
            arcpy.management.CopyFeatures(all_intersect, qualifying_points)
        else:
            where_parts = []
            if stat_field_1:
                where_parts.append(f"fac_stat <> {stat_field_1}")
            if type_field_1:
                where_parts.append(f"fac_type <> {type_field_1}")
            if segtype_field_1:
                where_parts.append(f"seg_type <> {segtype_field_1}")
            where_clause = " OR ".join(where_parts)

            arcpy.management.MakeFeatureLayer(all_intersect, f"{name}_intersect_lyr")
            arcpy.management.SelectLayerByAttribute(
                f"{name}_intersect_lyr", "NEW_SELECTION", where_clause
            )
            qualifying_count = int(arcpy.management.GetCount(f"{name}_intersect_lyr")[0])
            log.info(f"[{name}] Qualifying intersections (trails differ): {qualifying_count} of {all_count}")

            if qualifying_count == 0:
                log.info(f"[{name}] No qualifying intersections: all intersecting trails have same fac_stat and fac_type")
                cleanup(all_intersect, qualifying_points)
                arcpy.management.Delete(f"{name}_intersect_lyr")
                arcpy.management.CopyFeatures(source, split_output)
                return split_output

            arcpy.management.CopyFeatures(f"{name}_intersect_lyr", qualifying_points)
            arcpy.management.Delete(f"{name}_intersect_lyr")

        interior_points = os.path.join(WORK_GDB, f"_temp_{name}_interior_pts")
        cleanup(interior_points)

        try:
            qual_fields = field_names(qualifying_points)
            fid_a = next(
                (f for f in qual_fields
                 if f.upper().startswith("FID_") and not f.endswith("_1")),
                None
            )
            fid_b = next(
                (f for f in qual_fields
                 if f.upper().startswith("FID_") and f.endswith("_1")),
                None
            )

            if not fid_a or not fid_b:
                log.warning(f"[{name}] Could not find both lineage fields on the intersection points (found {fid_a} / {fid_b}): keeping all qualifying points unfiltered rather than applying a filter that cannot be trusted.")
                raise RuntimeError("lineage fields unavailable")

            # Endpoint coordinates for every source feature, rounded to the
            # tolerance below so floating-point noise does not defeat equality.
            TOL = 3   # decimal places ~ 1 mm in EPSG 26986 (metres)

            def _key(pt):
                return (round(pt.X, TOL), round(pt.Y, TOL))

            endpoints = {}
            with arcpy.da.SearchCursor(source, ["OID@", "SHAPE@"]) as cur:
                for oid, shp in cur:
                    if shp is None:
                        continue
                    try:
                        endpoints[oid] = {_key(shp.firstPoint), _key(shp.lastPoint)}
                    except Exception:
                        continue

            # Deduplicate: Intersect([source, source]) emits every pair twice,
            # once as A x B and once as B x A.
            seen_pairs = set()
            drop_oids = []
            dup_count = 0
            shared_node_count = 0
            self_pair_count = 0

            with arcpy.da.SearchCursor(
                qualifying_points, ["OID@", "SHAPE@", fid_a, fid_b]
            ) as cur:
                for oid, shp, a, b in cur:
                    if a == b:
                        # A feature intersecting itself is not a trail-trail
                        # crossing: it is a self-overlap artifact.
                        self_pair_count += 1
                        drop_oids.append(oid)
                        continue

                    if shp is None:
                        drop_oids.append(oid)
                        continue

                    pt = _key(shp.firstPoint)
                    pair = (min(a, b), max(a, b), pt)
                    if pair in seen_pairs:
                        dup_count += 1
                        drop_oids.append(oid)
                        continue
                    seen_pairs.add(pair)

                    # OPTION B test: endpoint of BOTH -> shared node, drop.
                    if pt in endpoints.get(a, ()) and pt in endpoints.get(b, ()):
                        shared_node_count += 1
                        drop_oids.append(oid)

            arcpy.management.CopyFeatures(qualifying_points, interior_points)
            if drop_oids:
                with arcpy.da.UpdateCursor(interior_points, ["OID@"]) as cur:
                    drop_set = set(drop_oids)
                    for row in cur:
                        if row[0] in drop_set:
                            cur.deleteRow()

            interior_count = int(arcpy.management.GetCount(interior_points)[0])
            log.info(
                f"[{name}] Point filter: removed {dup_count} duplicate pair(s), {self_pair_count} self-pair(s), {shared_node_count}"
                f"shared-node touch(es): {interior_count} split point(s) remain"
            )

            if interior_count == 0:
                log.info(f"[{name}] No qualifying crossings survived the filter: nothing to split")
                cleanup(qualifying_points, interior_points)
                arcpy.management.CopyFeatures(source, split_output)
                return split_output

            cleanup(qualifying_points)
            qualifying_points = interior_points

        except Exception as e:
            log.warning(f"[{name}] Point filter failed, using unfiltered points: {e}")
            cleanup(interior_points)

        cleanup(all_intersect)

        log.info(f"[{name}] Splitting at qualifying trail-trail intersections...")
        arcpy.management.SplitLineAtPoint(
            in_features=source,
            point_features=qualifying_points,
            out_feature_class=split_output,
            search_radius=SPLIT_SEARCH_RADIUS
        )

        split_count = int(arcpy.management.GetCount(split_output)[0])
        source_count = int(arcpy.management.GetCount(source)[0])
        log.info(f"[{name}] Trail-trail split complete: {split_count} records ({split_count - source_count} new segments)")

        cleanup(qualifying_points)
        return split_output

    except Exception as e:
        log.error(f"[{name}] Trail-trail intersection split failed: {e}")
        cleanup(intersect_points, split_output)
        return None


def split_at_boundaries(layer_config):
    """Split at municipal boundaries with an Identity overlay -- polygon
    overlay, not crossing-point detection."""
    name = layer_config["name"]
    source = layer_config["source"]
    muni_boundary = layer_config["muni_boundary_path"]

    identity_out = os.path.join(WORK_GDB, f"_temp_{name}_identity")
    cleanup(identity_out)

    try:
        source_count = int(arcpy.management.GetCount(source)[0])
        log.info(f"[{name}] Source record count before boundary split: {source_count}")

        log.info(f"[{name}] Overlaying against municipal boundary polygons (Identity)...")
        arcpy.analysis.Identity(
            in_features=source,
            identity_features=muni_boundary,
            out_feature_class=identity_out,
            join_attributes="ALL",
            relationship="NO_RELATIONSHIPS"
        )

        split_count = int(arcpy.management.GetCount(identity_out)[0])
        log.info(f"[{name}] Overlay complete: {split_count} records ({split_count - source_count} new segments)")

        fields = field_names(identity_out)

        # Identity names the lineage field FID_<source feature class>.
        # Rename to ORIG_FID so the merge step finds it unchanged.
        fid_field = next(
            (f for f in fields
             if f.upper().startswith("FID_") and "MASSGIS" not in f.upper()),
            None
        )
        if fid_field and "ORIG_FID" not in fields:
            try:
                arcpy.management.AlterField(
                    identity_out, fid_field, "ORIG_FID", "ORIG_FID"
                )
                log.info(f"[{name}] Lineage field {fid_field} -> ORIG_FID")
                arcpy.management.ClearWorkspaceCache(WORK_GDB)
            except Exception as alter_err:
                raise RuntimeError(
                    f"Could not rename the lineage field on {identity_out}. The dataset exists (it was just counted). Most likely an EXCLUSIVE SCHEMA LOCK:"
                    f"close ArcGIS Pro and any other session holding the geodatabase, then re-run. Note a failure AFTER this point with the same 'does not exist' "
                    f"wording is a stale arcpy handle, not a lock -- see the ClearWorkspaceCache call above. Underlying: {alter_err}"
                ) from alter_err
        elif not fid_field:
            log.warning(f"[{name}] No FID_ lineage field found in overlay output: the merge step will not be able to constrain by lineage.")
        out_fields_now = field_names(identity_out)
        if "ORIG_FID" in out_fields_now:
            survived = {
                r[0] for r in arcpy.da.SearchCursor(identity_out, ["ORIG_FID"])
                if r[0] is not None
            }
            all_source_oids = {r[0] for r in arcpy.da.SearchCursor(source, ["OID@"])}
            dropped_oids = sorted(all_source_oids - survived)

            if dropped_oids:
                log.error(f"[{name}] OVERLAY DROPPED {len(dropped_oids)} source feature(s): {source_count} in, {len(survived)} distinct lineage keys out. OBJECTIDs: {dropped_oids[:50]}{(' ...' if len(dropped_oids) > 50 else '')}")
                try:
                    src_flds = {f.name.lower(): f for f in arcpy.ListFields(source)}
                    copyable = [
                        f.name for f in arcpy.ListFields(identity_out)
                        if f.name.lower() in src_flds
                        and f.type not in ("OID", "Geometry", "GlobalID")
                        and f.editable
                        and not f.name.lower().startswith("fid_")
                        and f.name.upper() != "ORIG_FID"
                    ]

                    where = f"{arcpy.Describe(source).OIDFieldName} IN (" \
                            f"{','.join(str(o) for o in dropped_oids)})"

                    salvaged = 0
                    with arcpy.da.SearchCursor(
                        source, ["OID@", "SHAPE@"] + copyable, where_clause=where
                    ) as reader:
                        with arcpy.da.InsertCursor(
                            identity_out, ["ORIG_FID", "SHAPE@"] + copyable
                        ) as writer:
                            for row in reader:
                                if row[1] is None:
                                    log.warning(f"[{name}] Dropped feature OID {row[0]} has null geometry: not salvaged.")
                                    continue
                                writer.insertRow(list(row))
                                salvaged += 1

                    log.info(f"[{name}] Salvaged {salvaged} dropped feature(s) back into the overlay output, unsplit. muni_id will be assigned by the CLOSEST fallback.")
                    if salvaged != len(dropped_oids):
                        log.error(
                            f"[{name}] Only {salvaged} of {len(dropped_oids)} dropped feature(s) could be salvaged. The rest are LOST unless restored from backup:"
                            f"do not push this layer."
                        )
                except Exception as e:
                    log.error(f"[{name}] Salvage of dropped features FAILED: {e}. {len(dropped_oids)} feature(s) will be missing from the output. Do not push this layer.")
            else:
                log.info(f"[{name}] Lineage reconciled: all {source_count} source feature(s) represented in the overlay output")

        DO_NOT_RESTORE = {
            # geodatabase-managed
            "objectid", "oid", "fid", "shape", "shape_length", "shape_area",
            "globalid", "st_length(shape)",
            # editor tracking: managed by the GDB, must not be hand-written
            "created_user", "created_date", "last_edited_user", "last_edited_date",
            # lineage produced by the overlay itself
            "orig_fid", "orig_seq",
            # written later in this pipeline: restoring them would undo that work
            "muni_id", "length_ft", "out_of_state_note",
            "local_name", "reg_name", "prop_name",
            # attributes joined in from the boundary layer, dropped later anyway
        } | BOUNDARY_JOIN_FIELDS

        out_fields = field_names(identity_out)
        src_field_objs = [f for f in arcpy.ListFields(source)]
        out_lower = {f.lower() for f in out_fields}

        restore_fields = [
            f.name for f in src_field_objs
            if f.name.lower() not in DO_NOT_RESTORE
            and f.name.lower() in out_lower
            and f.type not in ("OID", "Geometry", "GlobalID")
            and f.editable
            and not f.name.lower().startswith("fid_")
        ]

        if "ORIG_FID" in out_fields and restore_fields:
            log.info(f"[{name}] Restoring {len(restore_fields)} parent attribute(s) onto child segments: {restore_fields}")

            parent_vals = {}
            with arcpy.da.SearchCursor(source, ["OID@"] + restore_fields) as cursor:
                for row in cursor:
                    parent_vals[row[0]] = row[1:]

            restored = 0
            mismatched = 0
            with arcpy.da.UpdateCursor(identity_out, ["ORIG_FID"] + restore_fields) as cursor:
                for row in cursor:
                    vals = parent_vals.get(row[0])
                    if vals is None:
                        mismatched += 1
                        continue
                    if tuple(row[1:]) != tuple(vals):
                        cursor.updateRow([row[0]] + list(vals))
                        restored += 1

            log.info(f"[{name}] Restored parent attributes on {restored} segment(s) that had been altered by the split")
            if mismatched:
                log.warning(f"[{name}] {mismatched} segment(s) had an ORIG_FID with no matching parent record: attributes left as-is")
        elif "ORIG_FID" not in out_fields:
            log.warning(f"[{name}] No ORIG_FID: cannot restore parent attributes. Split-policy resets (fac_stat/fac_type -> 0) will NOT be corrected.")

        fields = field_names(identity_out)
        town_field = next(
            (f for f in ["TOWN_ID", "town_id", "TOWN_ID_1", "town_id_1"] if f in fields),
            None
        )

        if not town_field:
            log.warning(f"[{name}] TOWN_ID not present in overlay output: leaving muni_id for the spatial join fallback to populate.")
        else:
            muni_fld = next(
                (f for f in arcpy.ListFields(identity_out) if f.name == "muni_id"), None
            )
            unassigned_value = None if (muni_fld and muni_fld.isNullable) else 0
            if unassigned_value == 0:
                log.info(f"[{name}] muni_id is not nullable: using 0 as the unassigned sentinel")

            assigned = 0
            unmatched = 0
            with arcpy.da.UpdateCursor(identity_out, ["muni_id", town_field]) as cursor:
                for row in cursor:
                    if row[1] is not None and int(row[1]) > 0:
                        row[0] = int(row[1])
                        assigned += 1
                    else:
                        row[0] = unassigned_value   # outside all polygons -> CLOSEST fallback
                        unmatched += 1
                    cursor.updateRow(row)
            log.info(f"[{name}] muni_id assigned directly from overlay: {assigned} matched, {unmatched} outside all municipalities (CLOSEST fallback will handle)")

        # Slivers are reported, never auto-absorbed: absorbing one silently
        # moves trail mileage from one town to another.
        slivers = sum(
            1 for r in arcpy.da.SearchCursor(identity_out, ["SHAPE@LENGTH"])
            if r[0] is not None and (r[0] * 3.28084) < MIN_SEGMENT_LENGTH_FT
        )
        if slivers:
            log.warning(f"[{name}] TIER 2: {slivers} segment(s) shorter than {MIN_SEGMENT_LENGTH_FT} ft after the boundary overlay. These are usually precision artifacts where a trail grazes a boundary. Not auto-removed: review if the count looks high.")

        return identity_out

    except Exception as e:
        log.error(f"[{name}] Boundary overlay step failed: {str(e)}")
        cleanup(identity_out)
        return None


def _strip_boundary_fields(name, fc):
    """Drop boundary attributes the Identity overlay left behind. Without this
    a later SpatialJoin comes back suffixed (TOWN_ID_1), the field lookup finds
    the stale null TOWN_ID first, and every record takes the "no match" path
    and keeps its sentinel muni_id."""
    try:
        present = [f for f in field_names(fc) if _is_boundary_join_field(f)]
        if present:
            arcpy.management.DeleteField(fc, present)
            log.info(f"[{name}] Stripped {len(present)} stale boundary field(s) before join")
    except Exception as e:
        log.warning(f"[{name}] Could not strip stale boundary fields: {e}")


def assign_muni_id(layer_config, split_fc):
    """The overlay handles ~99%; the CLOSEST fallback picks up water gaps and
    causeways; anything genuinely outside MA gets OUT_OF_STATE_MUNI_ID.
    Returns the final feature class, or None."""
    name = layer_config["name"]
    muni_boundary = layer_config["muni_boundary_path"]

    join_output = os.path.join(WORK_GDB, f"_temp_{name}_join")
    null_records = os.path.join(WORK_GDB, f"_temp_{name}_nulls")
    closest_output = os.path.join(WORK_GDB, f"_temp_{name}_closest")
    near_table = os.path.join(WORK_GDB, f"_temp_{name}_near")
    final_output = os.path.join(WORK_GDB, f"_temp_{name}_final")

    cleanup(join_output, null_records, closest_output, near_table, final_output)

    try:
        split_count = int(arcpy.management.GetCount(split_fc)[0])

        arcpy.management.CopyFeatures(split_fc, join_output)

        null_count = sum(
            1 for row in arcpy.da.SearchCursor(join_output, ["muni_id"])
            if row[0] is None or row[0] == 0
        )
        log.info(f"[{name}] From overlay: {split_count - null_count} / {split_count} segments already have muni_id")

        if null_count == 0:
            log.info(f"[{name}] All segments have muni_id: no CLOSEST fallback needed")
            arcpy.management.CopyFeatures(join_output, final_output)
            cleanup(join_output)
            return final_output

        log.info(f"[{name}] Selecting {null_count} null records for CLOSEST fallback...")

        arcpy.management.MakeFeatureLayer(join_output, f"{name}_lyr")
        arcpy.management.SelectLayerByAttribute(
            f"{name}_lyr", "NEW_SELECTION", "muni_id IS NULL OR muni_id = 0"
        )
        arcpy.management.CopyFeatures(f"{name}_lyr", null_records)
        arcpy.management.Delete(f"{name}_lyr")

        _strip_boundary_fields(name, null_records)

        _stamp_pipe_key(null_records)

        log.info(f"[{name}] Building deterministic nearest-municipality table...")

        # NEAR_FID refers to muni_boundary OIDs; translate to TOWN_ID.
        boundary_oid_to_town = {}
        boundary_fields = field_names(muni_boundary)
        boundary_town_field = next(
            (f for f in ["TOWN_ID", "town_id"] if f in boundary_fields), None
        )
        if not boundary_town_field:
            log.error(f"[{name}] No TOWN_ID field on the municipal boundary layer (fields: {boundary_fields[:20]})")
            cleanup(join_output, null_records, closest_output, near_table)
            return None

        with arcpy.da.SearchCursor(muni_boundary, ["OID@", boundary_town_field]) as cursor:
            for oid, town in cursor:
                if town is not None:
                    boundary_oid_to_town[oid] = int(town)


        ma_boundary = os.path.join(os.path.dirname(muni_boundary), MA_BOUNDARY_FC)
        in_state_keys = set()
        have_ma_boundary = arcpy.Exists(ma_boundary)

        if not have_ma_boundary:
            log.error(
                f"[{name}] Massachusetts boundary layer not found: {ma_boundary}. Falling back to the STRICT rule: every segment outside all"
                f"municipal polygons gets muni_id = {OUT_OF_STATE_MUNI_ID}. That will flag legitimate water crossings (bridges, boardwalks, causeways) "
                f"as out of state. Restore the layer before trusting this run."
            )
        else:

            state_lyr = f"{name}_instate_lyr"
            ma_dissolved = os.path.join(WORK_GDB, f"_temp_{name}_ma_dissolved")
            cleanup(ma_dissolved)
            try:
                arcpy.management.Dissolve(
                    in_features=ma_boundary,
                    out_feature_class=ma_dissolved,
                    multi_part="MULTI_PART",
                )
                parts = int(arcpy.management.GetCount(ma_dissolved)[0])
                log.info(f"[{name}] Dissolved {MA_BOUNDARY_FC.split('.')[-1]} to {parts} feature(s) for the in-state test")
                if parts != 1:
                    log.warning(
                        f"[{name}] Expected 1 dissolved feature, got {parts}. WITHIN is evaluated per feature, so a segment spanning two of them "
                        f"would be wrongly flagged out of state."
                    )

                if arcpy.Exists(state_lyr):
                    arcpy.management.Delete(state_lyr)
                arcpy.management.MakeFeatureLayer(null_records, state_lyr)
                arcpy.management.SelectLayerByLocation(
                    state_lyr, IN_STATE_RELATIONSHIP, ma_dissolved,
                    selection_type="NEW_SELECTION",
                )
                with arcpy.da.SearchCursor(state_lyr, ["_pipe_key"]) as cursor:
                    in_state_keys = {r[0] for r in cursor if r[0] is not None}
            finally:
                if arcpy.Exists(state_lyr):
                    arcpy.management.Delete(state_lyr)
                cleanup(ma_dissolved)

            total_out = int(arcpy.management.GetCount(null_records)[0])
            log.info(
                f"[{name}] In-state test ({IN_STATE_RELATIONSHIP} {MA_BOUNDARY_FC.split('.')[-1]}): {len(in_state_keys)} of {total_out} outside-municipality"
                f"segment(s) are still inside Massachusetts: water crossings, which take the nearest town. The other {total_out - len(in_state_keys)} are out of state."
            )

        # Nearest municipality, but ONLY for the in-state ones.
        candidates = {}
        if in_state_keys:
            arcpy.analysis.GenerateNearTable(
                in_features=null_records,
                near_features=muni_boundary,
                out_table=near_table,
                search_radius=NEAREST_MUNI_SEARCH_RADIUS,
                closest="ALL",
                method="PLANAR",
            )

            oid_to_key_near = {
                r[0]: r[1]
                for r in arcpy.da.SearchCursor(null_records, ["OID@", "_pipe_key"])
            }

            with arcpy.da.SearchCursor(
                near_table, ["IN_FID", "NEAR_FID", "NEAR_DIST"]
            ) as cursor:
                for in_fid, near_fid, dist in cursor:
                    key = oid_to_key_near.get(in_fid)
                    if key is None or key not in in_state_keys:
                        continue   # out of state: no nearest-town assignment
                    town = boundary_oid_to_town.get(near_fid)
                    if town is None:
                        continue
                    candidates.setdefault(key, []).append((round(dist, 3), town))

        # candidates is keyed by _pipe_key (not IN_FID), so `chosen` lines up
        # with the UpdateCursor below without another translation step.
        ties_broken = 0
        chosen = {}
        for key, opts in candidates.items():
            opts.sort()                      # (distance, town_id): total order
            best_dist = opts[0][0]
            if sum(1 for d, _ in opts if d == best_dist) > 1:
                ties_broken += 1
            chosen[key] = opts[0][1]

        if ties_broken:
            log.info(f"[{name}] {ties_broken} segment(s) were equidistant from two or more municipalities; resolved by lowest TOWN_ID (deterministic)")

        # Pass 2: unlimited radius, for segments with no polygon inside the
        # threshold: needed to report how far out they actually are.
        far_table = os.path.join(WORK_GDB, f"_temp_{name}_far")
        cleanup(far_table)
        arcpy.analysis.GenerateNearTable(
            in_features=null_records,
            near_features=muni_boundary,
            out_table=far_table,
            closest="CLOSEST",
            method="PLANAR",
        )
        oid_to_dist = {}
        with arcpy.da.SearchCursor(far_table, ["IN_FID", "NEAR_DIST"]) as cursor:
            for in_fid, dist in cursor:
                oid_to_dist[in_fid] = dist
        cleanup(far_table)

        arcpy.management.CopyFeatures(null_records, closest_output)

        closest_fields = field_names(closest_output)
        if "out_of_state_note" not in closest_fields:
            arcpy.management.AddField(
                closest_output, "out_of_state_note", "TEXT", field_length=255
            )

        offshore_count = 0
        unassigned = 0
        with arcpy.da.UpdateCursor(
            closest_output, ["_pipe_key", "muni_id", "out_of_state_note"]
        ) as cursor:
            for row in cursor:
                key = row[0]
                town = chosen.get(key)
                if town is not None:
                    row[1] = town
                else:
                    dist = oid_to_dist.get(key)
                    if dist is None:
                        log.warning(f"[{name}] No near-table distance for key {key}")
                        unassigned += 1
                        cursor.updateRow(row)
                        continue
                    row[1] = OUT_OF_STATE_MUNI_ID
                    row[2] = (
                        f"Outside Massachusetts: {round(dist, 1)}m from the nearest "
                        f"municipal polygon. Not {IN_STATE_RELATIONSHIP} the state "
                        f"boundary ({MA_BOUNDARY_FC.split('.')[-1]}), which includes "
                        f"inland and coastal water."
                    )
                    offshore_count += 1
                cursor.updateRow(row)

        if unassigned:
            log.error(f"[{name}] {unassigned} record(s) got no municipality and no distance: muni_id left unassigned.")

        # Fingerprint the assignment so two runs can be compared directly from
        # the logs, without re-deriving anything from the data.
        try:
            assigned = sorted(chosen.items())
            fingerprint = hash(tuple(assigned)) & 0xFFFFFFFF
            _LAST_FINGERPRINT[name] = f"{fingerprint:08x}"
            log.info(f"[{name}] Fallback assignment fingerprint: {fingerprint:08x} ({len(assigned)} segment(s) assigned by proximity). This must be identical between runs on identical input.")
        except Exception:
            pass

        if offshore_count > 0:
            log.warning(f"[{name}] TIER 2: {offshore_count} segment(s) outside all municipal boundaries: assigned muni_id={OUT_OF_STATE_MUNI_ID}. (>{OFFSHORE_THRESHOLD}m from nearest polygon). Review out_of_state_note field.")

        log.info(f"[{name}] Merging results...")
        arcpy.management.MakeFeatureLayer(join_output, f"{name}_lyr2")
        arcpy.management.SelectLayerByAttribute(
            f"{name}_lyr2", "NEW_SELECTION", "muni_id IS NOT NULL AND muni_id <> 0"
        )
        arcpy.management.Merge(
            inputs=[f"{name}_lyr2", closest_output],
            output=final_output
        )
        arcpy.management.Delete(f"{name}_lyr2")

        final_count = int(arcpy.management.GetCount(final_output)[0])
        log.info(f"[{name}] Final record count: {final_count} (expected {split_count})")

        cleanup(join_output, null_records, closest_output, near_table)

        remaining_nulls = [
            row[0] for row in arcpy.da.SearchCursor(final_output, ["OID@", "muni_id"])
            if row[1] is None or row[1] == 0
        ]

        if remaining_nulls:
            log.warning(f"[{name}] {len(remaining_nulls)} records still have null/zero muni_id: running final CLOSEST pass...")

            remaining_fc = os.path.join(WORK_GDB, f"_temp_{name}_remaining")
            remaining_join = os.path.join(WORK_GDB, f"_temp_{name}_remaining_join")
            remaining_near = os.path.join(WORK_GDB, f"_temp_{name}_remaining_near")
            cleanup(remaining_fc, remaining_join, remaining_near)
            _stamp_pipe_key(final_output)

            arcpy.management.MakeFeatureLayer(final_output, f"{name}_remaining_lyr")
            oid_list = ",".join(str(o) for o in remaining_nulls)
            arcpy.management.SelectLayerByAttribute(
                f"{name}_remaining_lyr", "NEW_SELECTION", f"OBJECTID IN ({oid_list})"
            )
            arcpy.management.CopyFeatures(f"{name}_remaining_lyr", remaining_fc)
            arcpy.management.Delete(f"{name}_remaining_lyr")

            # Same stale-field problem as the first pass.
            _strip_boundary_fields(name, remaining_fc)

            arcpy.analysis.SpatialJoin(
                target_features=remaining_fc,
                join_features=muni_boundary,
                out_feature_class=remaining_join,
                join_operation="JOIN_ONE_TO_ONE",
                join_type="KEEP_ALL",
                match_option="CLOSEST"
            )

            # Get distances. IN_FID keys remaining_fc's OIDs; translate them
            # to the pipeline key so everything downstream speaks one language.
            arcpy.analysis.GenerateNearTable(
                in_features=remaining_fc,
                near_features=muni_boundary,
                out_table=remaining_near,
                method="PLANAR"
            )
            oid_to_key = {
                row[0]: row[1]
                for row in arcpy.da.SearchCursor(remaining_fc, ["OID@", "_pipe_key"])
            }
            remaining_dist = {
                oid_to_key.get(row[0]): row[1]
                for row in arcpy.da.SearchCursor(remaining_near, ["IN_FID", "NEAR_DIST"])
                if oid_to_key.get(row[0]) is not None
            }

            remaining_fields = field_names(remaining_join)
            remaining_town = next(
                (f for f in ["TOWN_ID", "town_id", "TOWN_ID_1", "town_id_1"] if f in remaining_fields),
                None
            )

            corrected = {}
            if not remaining_town:
                log.error(f"[{name}] No TOWN_ID field in the cleanup join output: cannot resolve {len(remaining_nulls)} record(s). They will keep their sentinel muni_id.")
            else:
                with arcpy.da.SearchCursor(remaining_join, ["_pipe_key", remaining_town]) as cursor:
                    for row in cursor:
                        key = row[0]
                        dist = remaining_dist.get(key, 0)
                        if dist > OFFSHORE_THRESHOLD or row[1] is None:
                            corrected[key] = OUT_OF_STATE_MUNI_ID
                        else:
                            corrected[key] = int(row[1])

            fixed = 0
            if "out_of_state_note" not in field_names(final_output):
                arcpy.management.AddField(final_output, "out_of_state_note", "TEXT", field_length=255)

            with arcpy.da.UpdateCursor(
                final_output, ["_pipe_key", "muni_id", "out_of_state_note"]
            ) as cursor:
                for row in cursor:
                    if row[0] in corrected:
                        new_muni = corrected[row[0]]
                        row[1] = new_muni
                        if new_muni == OUT_OF_STATE_MUNI_ID:
                            dist = remaining_dist.get(row[0], 0)
                            row[2] = f"Outside MA or offshore: {round(dist, 1)}m. Review needed."
                        cursor.updateRow(row)
                        fixed += 1

            log.info(f"[{name}] Post-join cleanup: fixed {fixed} remaining null/zero muni_ids")

            # Verify rather than trust the counter. A "fixed" count that does
            # not clear the sentinel means the writes landed on the wrong rows.
            still_zero = sum(
                1 for r in arcpy.da.SearchCursor(final_output, ["muni_id"])
                if r[0] is None or r[0] == 0
            )
            if still_zero:
                log.error(f"[{name}] {still_zero} record(s) STILL have null/zero muni_id after the cleanup pass. M3 is not satisfied: do not push this layer.")
            else:
                log.info(f"[{name}] All muni_ids resolved: no null or zero values remain")
            cleanup(remaining_fc, remaining_join, remaining_near)
        else:
            log.info(f"[{name}] All muni_ids assigned correctly: no post-join cleanup needed")

        return final_output

    except Exception as e:
        log.error(f"[{name}] Spatial join step failed: {e}")
        cleanup(join_output, null_records, closest_output, near_table, final_output)
        return None


def apply_landline_names(name, fc, landline_source):
    """OQ1: segments with no local_name and no reg_name borrow reg_name from
    the nearest landline corridor. Nothing in range, leave it alone -- prop_name
    or the auto-namer picks it up."""
    # todo: 50m was eyeballed off the corridors, never actually tuned
    LANDLINE_TOLERANCE = "50 Meters"

    if not arcpy.Exists(landline_source):
        log.warning(f"[{name}] Landline layer not found: {landline_source}. Skipping OQ1 step.")
        return

    log.info(f"[{name}] Applying landline reg_name lookup (OQ1, tolerance={LANDLINE_TOLERANCE})...")

    try:
        fields = field_names(fc)
        if "local_name" not in fields or "reg_name" not in fields:
            log.warning(f"[{name}] local_name or reg_name field missing: skipping landline lookup")
            return

        candidates = 0
        with arcpy.da.SearchCursor(fc, ["local_name", "reg_name"]) as cursor:
            for row in cursor:
                if (not row[0] or not str(row[0]).strip()) and \
                   (not row[1] or not str(row[1]).strip()):
                    candidates += 1
        log.info(f"[{name}] {candidates} segment(s) have neither local_name nor reg_name")

        if candidates == 0:
            log.info(f"[{name}] No segments need the landline lookup")
            return

        _stamp_pipe_key(fc)

        join_output = os.path.join(WORK_GDB, f"_temp_{name}_landline_join")
        cleanup(join_output)

        arcpy.analysis.SpatialJoin(
            target_features=fc,
            join_features=landline_source,
            out_feature_class=join_output,
            join_operation="JOIN_ONE_TO_ONE",
            join_type="KEEP_ALL",
            match_option="CLOSEST",
            search_radius=LANDLINE_TOLERANCE
        )

        join_fields = field_names(join_output)
        suffixed = [
            f for f in join_fields
            if f.lower().startswith("reg_name") and f.lower() != "reg_name"
        ]
        landline_reg_field = max(suffixed, key=len) if suffixed else None

        if not landline_reg_field:
            log.error(
                f"[{name}] No suffixed reg_name field in the join output (fields present: {[f for f in join_fields if 'reg' in f.lower()]})."
                f"Cannot apply landline names."
            )
            cleanup(join_output)
            return

        log.info(f"[{name}] Reading landline names from '{landline_reg_field}'")

        ll_names = {}
        with arcpy.da.SearchCursor(
            join_output, ["_pipe_key", landline_reg_field]
        ) as cursor:
            for row in cursor:
                if row[0] is not None and row[1] and str(row[1]).strip():
                    ll_names[row[0]] = str(row[1]).strip()

        cleanup(join_output)
        log.info(f"[{name}] {len(ll_names)} segment(s) matched a landline with a non-empty reg_name within {LANDLINE_TOLERANCE}")

        applied = 0
        with arcpy.da.UpdateCursor(
            fc, ["_pipe_key", "local_name", "reg_name"]
        ) as cursor:
            for row in cursor:
                key = row[0]
                local_empty = not row[1] or str(row[1]).strip() == ""
                reg_empty = not row[2] or str(row[2]).strip() == ""

                if local_empty and reg_empty and key in ll_names:
                    row[2] = ll_names[key]
                    cursor.updateRow(row)
                    applied += 1

        log.info(f"[{name}] Applied landline reg_name to {applied} of {candidates} unnamed segment(s)")
        if applied == 0 and candidates > 0:
            log.warning(
                f"[{name}] {candidates} segment(s) needed a name and none were within {LANDLINE_TOLERANCE} of a named landline segment."
                f"Check that {landline_source} still has populated reg_name values."
            )

    except Exception as e:
        log.warning(f"[{name}] Landline reg_name lookup failed (non-critical): {e}")


def autogenerate_names(name, fc, muni_boundary):
    """Name the segments that have nothing at all: [AUTO] Acton_20260730_84613.

    The prefix is what the editor searches on -- local_name LIKE '[AUTO]%'.
    Needs muni_id already assigned; the town name comes from the boundary layer.
    """
    log.info(f"[{name}] Auto-generating names for unnamed segments...")

    try:
        muni_lookup = {}
        with arcpy.da.SearchCursor(muni_boundary, ["TOWN_ID", "TOWN"]) as cursor:
            for row in cursor:
                if row[0] is not None:
                    muni_lookup[int(row[0])] = row[1].title()  # e.g. "ACTON" → "Acton"

        date_str = datetime.now().strftime("%Y%m%d")
        auto_count = 0

        fields = field_names(fc)
        has_local = "local_name" in fields
        has_reg = "reg_name" in fields
        has_prop = "prop_name" in fields

        cursor_fields = ["OID@", "muni_id"]
        if has_local:
            cursor_fields.append("local_name")
        if has_reg:
            cursor_fields.append("reg_name")
        if has_prop:
            cursor_fields.append("prop_name")

        with arcpy.da.UpdateCursor(fc, cursor_fields) as cursor:
            for row in cursor:
                oid = row[0]
                muni_id = row[1]

                if all(v is None or str(v).strip() == "" for v in row[2:]):
                    town = muni_lookup.get(muni_id, "Unknown") if muni_id else "Unknown"
                    auto_name = f"[AUTO] {town}_{date_str}_{oid}"

                    # row[2] is local_name where the layer has one, else reg_name
                    if has_local or has_reg:
                        row[2] = auto_name

                    cursor.updateRow(row)
                    auto_count += 1

        if auto_count > 0:
            log.warning(f"[{name}] TIER 2: {auto_count} segments had no name: auto-generated [AUTO] names. Review with: local_name LIKE '[AUTO]%'")
        else:
            log.info(f"[{name}] No unnamed segments found: no auto-names needed")

    except Exception as e:
        log.warning(f"[{name}] Auto-name generation failed (non-critical): {e}")


class MergeFatal(Exception):
    """Raised when the merge step has already emptied or corrupted the target
    feature class. Must NOT be swallowed: overwrite_source() would then write
    a destroyed layer over the source."""


def merge_false_boundary_splits(name, fc):
    """Undo boundary splits that did not actually cross a municipality.

    Must run straight after muni_id assignment and BEFORE the trail-trail
    split. The other order rejoins valid intersection splits.
    """
    log.info(f"[{name}] Merging back false boundary splits (same ORIG_FID lineage + same muni_id)...")

    merged_output = os.path.join(WORK_GDB, f"_temp_{name}_unsplit")
    cleanup(merged_output)

    try:
        before_count = int(arcpy.management.GetCount(fc)[0])

        existing_fields = field_names(fc)
        orig_fid_fields = [f for f in existing_fields if f.upper().startswith("ORIG_FID")]

        if not orig_fid_fields:
            log.info(f"[{name}] No ORIG_FID field: no boundary splits occurred, nothing to merge.")
            cleanup(merged_output)
            return

        if "muni_id" not in existing_fields:
            log.warning(f"[{name}] muni_id field missing: cannot test for false splits. Skipping merge.")
            cleanup(merged_output)
            return

        dissolve_fields = orig_fid_fields + ["muni_id"]
        log.info(f"[{name}] Dissolve fields: {dissolve_fields}")

        arcpy.management.UnsplitLine(
            in_features=fc,
            out_feature_class=merged_output,
            dissolve_field=dissolve_fields
        )

        after_count = int(arcpy.management.GetCount(merged_output)[0])
        merged_away = before_count - after_count

        # Sanity guard. With the ORIG_FID constraint this should never fire:
        if before_count > 0 and (merged_away / before_count) > 0.25:
            log.error(
                f"[{name}] SAFETY ABORT: merge would collapse {merged_away} of {before_count} records ({100 * merged_away / before_count:.1f}%)."
                f"Boundary artifacts should be a small minority: this indicates the dissolve constraint is not working. Skipping merge."
            )
            cleanup(merged_output)
            return

        if merged_away == 0:
            log.info(f"[{name}] No false boundary splits found: nothing to merge")
            cleanup(merged_output)
            return

        # UnsplitLine can emit null geometry on awkward shapes (closed loops
        # where start == end, zero-length slivers). Those are edge cases; drop
        # the bad merged rows and restore the originals for just those groups
        # rather than discarding every good merge alongside them.
        bad_keys = set()
        with arcpy.da.SearchCursor(merged_output, ["SHAPE@"] + dissolve_fields) as cursor:
            for row in cursor:
                if row[0] is None:
                    bad_keys.add(tuple(row[1:]))

        if bad_keys:
            log.warning(f"[{name}] {len(bad_keys)} merged group(s) came out with null geometry: restoring those groups unmerged, keeping the rest.")

            with arcpy.da.UpdateCursor(merged_output, ["SHAPE@"]) as cursor:
                for row in cursor:
                    if row[0] is None:
                        cursor.deleteRow()

            restore_oids = [
                row[0]
                for row in arcpy.da.SearchCursor(fc, ["OID@"] + dissolve_fields)
                if tuple(row[1:]) in bad_keys
            ]

            if restore_oids:
                restore_fc = os.path.join(WORK_GDB, f"_temp_{name}_restore")
                cleanup(restore_fc)
                lyr = f"{name}_restore_lyr"
                arcpy.management.MakeFeatureLayer(fc, lyr)
                oid_field = arcpy.Describe(fc).OIDFieldName
                arcpy.management.SelectLayerByAttribute(
                    lyr, "NEW_SELECTION",
                    f"{oid_field} IN ({','.join(str(o) for o in restore_oids)})"
                )
                arcpy.management.CopyFeatures(lyr, restore_fc)
                arcpy.management.Delete(lyr)
                arcpy.management.Append(
                    inputs=restore_fc, target=merged_output, schema_type="NO_TEST"
                )
                log.info(f"[{name}] Restored {len(restore_oids)} original segment(s) unmerged")
                cleanup(restore_fc)

            residual = sum(
                1 for row in arcpy.da.SearchCursor(merged_output, ["SHAPE@"])
                if row[0] is None
            )
            if residual > 0:
                log.error(f"[{name}] SAFETY ABORT: {residual} null geometries remain after salvage. Skipping merge to avoid pushing broken data.")
                cleanup(merged_output)
                return

        final_count = int(arcpy.management.GetCount(merged_output)[0])
        log.info(f"[{name}] Merged back {before_count - final_count} false boundary split(s) ({before_count} -> {final_count} records)")

        lineage_field = orig_fid_fields[0]

        DO_NOT_CARRY = {
            # geodatabase-managed
            "objectid", "oid", "fid", "shape", "shape_length", "shape_area",
            "globalid", "st_length(shape)",
            # dissolve fields: already correct on merged_output, do not overwrite
            lineage_field.lower(), "muni_id",
            # recalculated after the merge anyway
            "length_ft",
            # internal pipeline key, dropped before the source is overwritten
            "_pipe_key",
        }

        carry_fields = [
            f.name for f in arcpy.ListFields(fc)
            if f.name.lower() not in DO_NOT_CARRY
            and f.type not in ("OID", "Geometry", "GlobalID")
            and f.editable
            and not _is_boundary_join_field(f.name)
        ]

        parent_vals = {}
        if carry_fields:
            log.info(f"[{name}] Carrying {len(carry_fields)} attribute(s) across the merge: {carry_fields}")
            with arcpy.da.SearchCursor(fc, [lineage_field] + carry_fields) as cursor:
                for row in cursor:
                    if row[0] is not None and row[0] not in parent_vals:
                        parent_vals[row[0]] = row[1:]
            log.info(f"[{name}] Snapshot taken for {len(parent_vals)} parent lineage key(s)")
        else:
            log.warning(f"[{name}] No carryable attribute fields found: the merge will produce records with only lineage and muni_id populated.")

        # Guarded replace. DeleteFeatures empties fc; if the Append then fails
        # the layer is EMPTY, which is not "non-critical". Raise loudly.
        try:
            arcpy.management.DeleteFeatures(fc)
            arcpy.management.Append(inputs=merged_output, target=fc, schema_type="NO_TEST")
        except Exception as append_err:
            log.error(
                f"[{name}] FATAL: merge replace failed after DeleteFeatures: {fc} is now EMPTY. Merged geometry is preserved at {merged_output};"
                f"do NOT run overwrite_source. Error: {append_err}"
            )
            raise MergeFatal(f"{name}: append failed after DeleteFeatures") from append_err

        appended = int(arcpy.management.GetCount(fc)[0])
        if appended != final_count:
            log.error(f"[{name}] FATAL: appended {appended} record(s) but merge produced {final_count}. Aborting before attribute restore.")
            raise MergeFatal(f"{name}: merge append count mismatch {appended} != {final_count}")

        if parent_vals and carry_fields:
            restored = 0
            orphaned = 0
            with arcpy.da.UpdateCursor(fc, [lineage_field] + carry_fields) as cursor:
                for row in cursor:
                    vals = parent_vals.get(row[0])
                    if vals is None:
                        orphaned += 1
                        continue
                    cursor.updateRow([row[0]] + list(vals))
                    restored += 1
            log.info(f"[{name}] Re-applied parent attributes to {restored} of {appended} post-merge record(s)")
            if orphaned:
                log.error(f"[{name}] {orphaned} post-merge record(s) had a lineage key with no snapshot match: their attributes are NULL. Investigate before pushing.")

        cleanup(merged_output)

    except MergeFatal:
        # fc has already been emptied or is inconsistent. Swallowing this would
        # hand a destroyed layer to overwrite_source(). Let it propagate.
        raise
    except Exception as e:
        log.warning(f"[{name}] Boundary-split merge failed (non-critical, keeping splits as-is): {str(e)}")
        cleanup(merged_output)


class LengthRecalcFailed(Exception):
    """length_ft could not be recalculated. Not survivable: see below."""


def recalculate_length(name, fc):
    log.info(f"[{name}] Recalculating length_ft...")
    try:
        arcpy.management.CalculateGeometryAttributes(
            in_features=fc,
            geometry_property=[["length_ft", "LENGTH"]],
            length_unit="FEET_US"
        )
    except Exception as e:
        raise LengthRecalcFailed(
            f"length_ft recalculation failed: {e}\n"
            f"This is FATAL: length_ft feeds the mileage on every Community Profile and the Dashboard view, so publishing stale lengths would "
            f"be worse than losing the run.\n"
            f"'General function failure' here is a geodatabase WRITE failure, "
            f"not bad geometry."
        ) from e

    # The tool can report success having written nothing. Verify.
    try:
        with arcpy.da.SearchCursor(fc, ["length_ft"]) as cur:
            bad = sum(1 for (v,) in cur if v is None or v <= 0)
    except Exception as e:
        raise LengthRecalcFailed(f"Could not verify length_ft: {e}") from e

    if bad:
        raise LengthRecalcFailed(
            f"length_ft is null or zero on {bad} record(s) after "
            f"recalculation. Do not publish this layer."
        )
    log.info(f"[{name}] length_ft recalculated and verified on every record")


def drop_join_fields(name, fc):
    try:
        existing = field_names(fc)
        # ORIG_FID and the Identity overlay's FID_<layer> fields were leaking
        # into the source: overwrite_source() renames this feature class over
        # the real layer, so anything left here becomes permanent schema
        lineage_leftovers = [
            f for f in existing
            if f.upper() == "ORIG_FID"
            or f.upper().startswith("ORIG_FID_")
            or f.upper().startswith("FID_")
            or f.upper() == "ORIG_SEQ"
            or f.upper().startswith("ORIG_SEQ_")
        ]
        join_artifacts = [
            f for f in existing if _is_boundary_join_field(f) or f == "_pipe_key"
        ]
        to_delete = list(dict.fromkeys(join_artifacts + lineage_leftovers))
        if to_delete:
            arcpy.management.DeleteField(fc, to_delete)
            log.info(f"[{name}] Removed {len(to_delete)} join fields")
    except Exception as e:
        log.warning(f"[{name}] Field cleanup failed (non-critical): {e}")


def publish_split_output(layer_config, final_fc, expected_count=None):
    """Write the split result to its own feature class. Never touches the
    source."""
    name = layer_config["name"]
    source = layer_config["source"]
    # Strip the _edit suffix before adding _split: `name` is already
    # "land_line_systems_edit", so f"{name}_split" produced the double-suffixed.The push
    # script expects land_line_systems_split.
    base = name[:-5] if name.endswith("_edit") else name
    target = layer_config.get("split_output") or os.path.join(
        SPLIT_OUTPUT_GDB, f"{base}_split"
    )

    try:
        actual = int(arcpy.management.GetCount(final_fc)[0])

        # Against the count the PIPELINE expected, not just the temp fc.
        if expected_count is not None and actual != expected_count:
            log.error(
                f"[{name}] RECORD LOSS: the pipeline produced {expected_count} record(s) but {actual} survive in the working"
                f"feature class ({expected_count - actual:+d}). Something failed silently between the last split and here: almost"
                f"certainly a geodatabase write failure. NOT writing the split output; the previous one is left in place."
            )
            return False

        expected = actual
        if expected == 0:
            log.error(f"[{name}] Split result has 0 records: refusing to publish an empty layer.")
            return False

        previous = None
        if arcpy.Exists(target):
            previous = int(arcpy.management.GetCount(target)[0])

        outgoing = os.path.join(SPLIT_OUTPUT_GDB, f"_temp_{base}_split_outgoing")
        cleanup(outgoing)
        if previous is not None:
            arcpy.management.Rename(target, outgoing)

        try:
            arcpy.management.CopyFeatures(final_fc, target)
            written = int(arcpy.management.GetCount(target)[0])
            if written != expected:
                raise RuntimeError(f"wrote {written}, expected {expected}")
        except Exception as write_err:
            log.error(f"[{name}] Writing {target} failed: {write_err}")
            try:
                if arcpy.Exists(target):
                    arcpy.management.Delete(target)
                if arcpy.Exists(outgoing):
                    arcpy.management.Rename(outgoing, target)
                    log.error(f"[{name}] Restored the previous split output. The SOURCE was never touched, so no source data is at risk.")
            except Exception as restore_err:
                log.error(f"[{name}] Could not restore the previous output: {restore_err}. The source is still intact: re-run.")
            return False

        cleanup(outgoing)

        src_count = int(arcpy.management.GetCount(source)[0])
        was = f" (was {previous})" if previous is not None else " (new)"
        log.info(f"[{name}] Split output written to {os.path.basename(target)}: {written} records{was}. Source unchanged at {src_count}.")
        return True

    except Exception as e:
        log.error(f"[{name}] Could not write the split output: {e}")
        return False

# Populated by assign_muni_id so the audit row can record it.
_LAST_FINGERPRINT = {}

SPLIT_LOG_FIELDS = [
    ("layer_name", "TEXT", 100),
    ("split_at", "DATE", None),
    ("source_count", "LONG", None),
    ("output_count", "LONG", None),
    ("fingerprint", "TEXT", 20),
    ("run_by", "TEXT", 100),
]


def ensure_split_log(sde_path):
    """Create the audit table if absent. Never fatal -- a missing log must not
    stop a split."""
    path = os.path.join(sde_path, f"{TRANS_DATABASE}.mapc.{SPLIT_LOG_TABLE}")
    try:
        if arcpy.Exists(path):
            return path
        log.info(f"Creating split audit table: {SPLIT_LOG_TABLE}")
        arcpy.management.CreateTable(sde_path, SPLIT_LOG_TABLE)
        for fname, ftype, flen in SPLIT_LOG_FIELDS:
            if flen:
                arcpy.management.AddField(path, fname, ftype, field_length=flen)
            else:
                arcpy.management.AddField(path, fname, ftype)
        return path
    except Exception as e:
        log.warning(
            f"Could not create {SPLIT_LOG_TABLE} ({e}). The split is unaffected, "
            f"but the push will not be able to confirm this run."
        )
        return None


def write_split_log(path, name, source_count, output_count, fingerprint):
    """Record one layer. Written only AFTER the output lands, never before."""
    if not path:
        return
    try:
        cols = [f[0] for f in SPLIT_LOG_FIELDS]
        with arcpy.da.InsertCursor(path, cols) as cur:
            cur.insertRow([
                name,
                datetime.now(),
                source_count,
                output_count,
                fingerprint or "",
                os.environ.get("USERNAME") or os.environ.get("USER") or "unknown",
            ])
    except Exception as e:
        log.warning(f"[{name}] Could not write the split audit row: {e}")


def ensure_work_gdb():
    """Create WORK_GDB if missing, then prove we can write to it. A missing or
    read-only work gdb should stop the run at the top, not 40 lines into the
    first layer."""
    folder, gdb_name = os.path.split(WORK_GDB)
    if not os.path.isdir(folder):
        os.makedirs(folder, exist_ok=True)
        log.info(f"Created work folder: {folder}")
    if not arcpy.Exists(WORK_GDB):
        arcpy.management.CreateFileGDB(folder, gdb_name)
        log.info(f"Created work geodatabase: {WORK_GDB}")

    # Existing is not the same as writable. A scheduled task runs without a
    # loaded user profile; prove a write works before doing 26 minutes of work.
    probe = os.path.join(WORK_GDB, "_temp_write_probe")
    if arcpy.Exists(probe):
        arcpy.management.Delete(probe)
    arcpy.management.CreateFeatureclass(WORK_GDB, "_temp_write_probe", "POLYLINE")
    arcpy.management.Delete(probe)
    log.info(f"Work geodatabase verified writable: {WORK_GDB}")


def run_split_pipeline():
    log.info("=" * 60)
    log.info("MAPC Trails Split & Spatial Join Pipeline: started")
    log.info(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    log.info("=" * 60)

    # Source is read from FILE_GDB over UNC; everything written goes to
    # WORK_GDB on local disk. See the SPLIT_OUTPUT_GDB comment.
    try:
        ensure_work_gdb()
    except Exception as e:
        log.error(f"Work geodatabase not usable ({WORK_GDB}): {e}")
        return EXIT_FAILED, f"work geodatabase not usable: {e}"

    try:
        sde_path = db_connection.make_connection(
            TEMP_SDE_PATH, TRANS_INSTANCE, TRANS_DATABASE, TRANS_USER, DB_PASSWORD, "transactional",
        )
    except Exception as e:
        log.error(f"Failed to create database connection: {e}")
        return EXIT_FAILED, "database connection failed"

    muni_boundary_path = os.path.join(
        sde_path, FEATURE_DATASET_NAME, MUNI_BOUNDARY_FC
    )

    if not arcpy.Exists(muni_boundary_path):
        log.error(f"Municipal boundary layer not found: {muni_boundary_path}")
        return EXIT_FAILED, "municipal boundary layer not found"

    muni_count = int(arcpy.management.GetCount(muni_boundary_path)[0])
    log.info(f"Municipal boundary: {muni_count} records")

    for layer in LAYERS:
        layer["muni_boundary_path"] = muni_boundary_path

    results = {}
    src_counts = {}
    split_log_path = ensure_split_log(sde_path) if WRITE_SPLIT_LOG else None

    name_rules = None
    if CLEAN_TRAIL_NAMES:
        try:
            name_rules = trail_name_cleanup.load_rules()
            log.info(f"Trail name cleanup on: {len(name_rules)} rename rule(s)")
        except trail_name_cleanup.RulesError as e:
            log.warning(f"Trail name cleanup skipped for this run: {e}")

    for layer in LAYERS:
        name = layer["name"]
        log.info(f"\n{'=' * 40}")
        log.info(f"Processing {name}")
        log.info(f"{'=' * 40}")
        arcpy.management.ClearWorkspaceCache(WORK_GDB)

        if not arcpy.Exists(layer["source"]):
            log.error(f"[{name}] Source not found: {layer['source']}")
            results[name] = "FAILED: SOURCE NOT FOUND"
            continue

        src_counts[name] = int(arcpy.management.GetCount(layer["source"])[0])

        # Boundary split runs FIRST, on the original source geometry.
        split_fc = split_at_boundaries(layer)
        if not split_fc:
            results[name] = "FAILED: BOUNDARY SPLIT STEP"
            continue

        # Must happen before the merge, because the merge test is
        # "did both children of a boundary split land in the same muni_id".
        final_fc = assign_muni_id(layer, split_fc)
        if not final_fc:
            results[name] = "FAILED: SPATIAL JOIN"
            cleanup(split_fc)
            continue
        cleanup(split_fc)

        # Runs BEFORE the intersection split. If it ran after, it would rejoin
        # the children of valid intersection splits (they share their own
        # parent's attributes), silently undoing them.
        merge_false_boundary_splits(name, final_fc)

        # No merge runs after this point: these splits are intentional.
        if layer.get("split_at_intersections", True):
            cfg = dict(layer)
            cfg["source"] = final_fc
            intersect_fc = split_at_trail_intersections(cfg)
            if not intersect_fc:
                results[name] = "FAILED: TRAIL INTERSECTION SPLIT"
                cleanup(final_fc)
                continue
            cleanup(final_fc)
            final_fc = intersect_fc
        else:
            log.info(f"[{name}] Trail-trail intersection split DISABLED for this layer (split_at_intersections=False): municipal boundary split only")

        # Record the count as soon as ALL splitting is finished. Everything from
        # here on is attribute work, naming, length, field cleanup, and none
        # of it should change the record count. If it does, something failed
        # silently (see publish_split_output).
        expected_count = int(arcpy.management.GetCount(final_fc)[0])
        log.info(f"[{name}] Post-split record count: {expected_count}")

        # Runs after ALL splitting so new segments get names too.
        landline_source = os.path.join(FILE_GDB, "land_line_systems_edit")
        apply_landline_names(name, final_fc, landline_source)

        if layer.get("allow_autoname", True):
            autogenerate_names(name, final_fc, layer["muni_boundary_path"])
        else:
            log.info(f"[{name}] Auto-naming DISABLED for this layer (allow_autoname=False): unnamed segments left unnamed rather than writing placeholders into reg_name")

        # Cleans reg_name after naming, before length_ft.
        if name_rules is not None:
            try:
                trail_name_cleanup.clean_reg_names(name, final_fc, name_rules)
            except Exception as e:
                log.warning(f"[{name}] Trail name cleanup failed, names left as they were: {e}")

        # FATAL if it fails: length_ft drives the mileage on every Community
        # Profile and the Dashboard view. Caught here so one layer failing does
        # not abandon the others.
        try:
            recalculate_length(name, final_fc)
        except LengthRecalcFailed as e:
            log.error(f"[{name}] {e}")
            results[name] = "FAILED: length_ft"
            continue

        drop_join_fields(name, final_fc)

        success = publish_split_output(layer, final_fc, expected_count)
        results[name] = "SUCCESS" if success else "FAILED: SPLIT OUTPUT"

        # After the output lands, never before. A row for a split that then
        # failed would be worse than no row -- the push would trust it.
        if success:
            write_split_log(
                split_log_path, name, src_counts.get(name),
                expected_count, _LAST_FINGERPRINT.get(name),
            )

    log.info("\n" + "=" * 60)
    log.info("SPLIT & JOIN PIPELINE SUMMARY")
    log.info("=" * 60)
    for layer_name, status in results.items():
        log.info(f"  {layer_name}: {status}")

    failed = [k for k, v in results.items() if "FAILED" in v]
    if failed:
        log.error(f"\nPipeline completed with {len(failed)} failure(s): {failed}")
    else:
        log.info("\nAll layers split and joined successfully.")
        log.info("Next step: run trails_push_mechanism.py")

    log.info("=" * 60)

    # Exit code, not just a log line. A scheduled task reads the exit code and
    # nothing else -- a failure that exits 0 reports as success in Task
    # Scheduler and nobody finds out. See notify.py for the code meanings.
    if failed:
        detail = "failed: " + ", ".join(f"{k} ({results[k]})" for k in failed)
        return EXIT_FAILED, detail
    return EXIT_OK, ""


if __name__ == "__main__":
    code, detail = EXIT_FAILED, "crashed before completing"
    try:
        code, detail = run_split_pipeline()
    except Exception as e:
        log.exception("Unhandled exception -- pipeline aborted")
        detail = f"crashed: {type(e).__name__}: {e}"
    finally:
        db_connection.cleanup()
    notify("trails_split_and_join.py", code, detail, LOG_FILE)
    sys.exit(code)