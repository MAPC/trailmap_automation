"""Cleans trail names in the reg_name field of the Trailmap trail layers.

Two kinds of change, both applied only to the pipeline's working copy:

  1. Spacing: trims each name, collapses repeated spaces, separates multiple
     names with a comma and one space, and drops repeated names on the same
     segment. A value that is only spaces becomes an empty string.
  2. Renames: replaces a name that exactly matches an entry in
     RENAME_RULES with that entry's replacement.

Called from trails_split_and_join.py, after naming and before the split
output is written. Never writes to FILE_GDB.

Run on its own for a dry run that reads the four edit layers in FILE_GDB,
writes nothing to any geodatabase, and lists every change it would make:

    $py = "C:\\Program Files\\ArcGIS\\Pro\\bin\\Python\\envs\\arcgispro-py3"
    & "$py\\python.exe" trail_name_cleanup.py
"""

import collections
import csv
import logging
import os
import re
import sys
from datetime import datetime

FIELD = "reg_name"

# (name in the data, change to). Exact, case-sensitive match on one name;
# a value with several comma-separated names is matched name by name.
RENAME_RULES = [
    # Typos
    ("MIlton Greenway", "Milton Greenway"),
    ("Sterlling", "Sterling"),
    ("Mass Cenral", "Mass Central"),
    ("ASsabet", "Assabet"),
    ("Border To Boston", "Border to Boston"),
    ("Yankee Doodlle Bikeway", "Yankee Doodle Bikeway"),
    ("GREAT ESKER PARK", "Great Esker Park"),
    ("+Titantic Rail Trail+", "Titanic Rail Trail"),
    ("+Titanic Rail Trail+_", "Titanic Rail Trail"),
    ("+Titanic Rail Trail+", "Titanic Rail Trail"),
    # Abbreviations, confirmed by David
    ("BCT", "Bay Circuit"),
    ("b2bh", "Boston to Blue Hills"),
]

EDIT_LAYERS = (
    "land_line_systems_edit",
    "shared_use_paths_edit",
    "bike_facilities_edit",
    "walking_trails_edit",
)

log = logging.getLogger(__name__)


class RulesError(Exception):
    """Raised when RENAME_RULES cannot be used."""


def load_rules(rename_rules=RENAME_RULES):
    """Checks the rename rules and returns them as a lookup.

    Args:
      rename_rules: A list of (name in the data, change to) pairs.

    Returns:
      A dict mapping each name in the data to its replacement.

    Raises:
      RulesError: An entry is not a pair, has an empty name or replacement,
        contains a comma, or repeats a name already listed.
    """
    rules = {}
    for number, entry in enumerate(rename_rules, start=1):
        if len(entry) != 2:
            raise RulesError(f"rule {number}: expected (name, change to)")
        old, new = (tidy_name(str(value or "")) for value in entry)
        if not old or not new:
            raise RulesError(f"rule {number}: empty name or replacement")
        if "," in old or "," in new:
            raise RulesError(f"rule {number}: names cannot contain commas")
        if old in rules:
            raise RulesError(f"rule {number}: '{old}' is listed twice")
        rules[old] = new
    return rules


def tidy_name(name):
    """Trims one name and collapses repeated whitespace to one space."""
    return re.sub(r"\s+", " ", name).strip()


def clean_value(value, rules):
    """Cleans one reg_name value.

    Args:
      value: The stored value, possibly several names separated by commas.
      rules: The dict returned by load_rules.

    Returns:
      A tuple of (new value, or None when no name is left; list of the rule
      names that matched).
    """
    if value is None:
        return None, []
    names = []
    seen = set()
    matched = []
    for part in str(value).split(","):
        name = tidy_name(part)
        if not name:
            continue
        if name in rules:
            matched.append(name)
            name = rules[name]
        key = name.casefold()
        if key in seen:
            continue
        seen.add(key)
        names.append(name)
    return (", ".join(names) or None), matched


def clean_reg_names(name, fc, rules, dry_run=False, changes=None):
    """Cleans reg_name on every row of one feature class.

    Args:
      name: Layer name, for the log.
      fc: Feature class to read, and to update unless dry_run is True.
      rules: The dict returned by load_rules.
      dry_run: When True, reads only and changes nothing.
      changes: Optional list; each change is appended as a tuple of
        (layer, OID, old value, new value).

    Returns:
      A dict with rows, changed, spacing_only, emptied, too_long and a
      Counter of rule hits under "rule_hits".
    """
    import arcpy

    field = next(
        (f for f in arcpy.ListFields(fc) if f.name.lower() == FIELD), None
    )
    stats = {
        "rows": 0,
        "changed": 0,
        "spacing_only": 0,
        "emptied": 0,
        "too_long": 0,
        "rule_hits": collections.Counter(),
    }
    if field is None:
        log.warning(f"[{name}] No {FIELD} field: name cleanup skipped")
        return stats
    cursor_type = arcpy.da.SearchCursor if dry_run else arcpy.da.UpdateCursor
    with cursor_type(fc, ["OID@", field.name]) as cursor:
        for row in cursor:
            stats["rows"] += 1
            old = row[1]
            new, matched = clean_value(old, rules)
            if new is None and old is not None:
                new = ""
            if new == old:
                continue
            if new and field.length and len(new) > field.length:
                stats["too_long"] += 1
                log.warning(
                    f"[{name}] OID {row[0]}: cleaned name is longer than "
                    f"{field.length} characters, left unchanged: {old!r}"
                )
                continue
            stats["changed"] += 1
            stats["rule_hits"].update(matched)
            if not matched:
                stats["spacing_only"] += 1
            if not new:
                stats["emptied"] += 1
            if changes is not None:
                changes.append((name, row[0], old, new))
            if not dry_run:
                row[1] = new
                cursor.updateRow(row)

    verb = "would change" if dry_run else "changed"
    log.info(
        f"[{name}] Name cleanup {verb} {stats['changed']} of "
        f"{stats['rows']} row(s): {stats['changed'] - stats['spacing_only']} "
        f"by rename rule, {stats['spacing_only']} spacing only, "
        f"{stats['emptied']} left empty"
    )
    for rule, hits in sorted(stats["rule_hits"].items()):
        log.info(f"[{name}]   {rule!r} -> {rules[rule]!r}: {hits}")
    return stats


def report_folder():
    """Returns the folder for dry-run reports, beside WORK_GDB."""
    from config import WORK_GDB

    folder = os.path.join(os.path.dirname(WORK_GDB), "name_cleanup")
    os.makedirs(folder, exist_ok=True)
    return folder


def dry_run():
    """Runs the cleanup read-only against the four edit layers.

    Returns:
      0 on success, 1 on error.
    """
    from config import FILE_GDB

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    folder = report_folder()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.FileHandler(
                os.path.join(folder, f"name_cleanup_dryrun_{stamp}.log")
            ),
            logging.StreamHandler(),
        ],
    )
    try:
        rules = load_rules()
    except RulesError as e:
        log.error(f"Rules not usable: {e}")
        return 1
    log.info(f"Dry run, nothing will be written. {len(rules)} rename rule(s)")

    changes = []
    all_hits = collections.Counter()
    for layer in EDIT_LAYERS:
        fc = os.path.join(FILE_GDB, layer)
        stats = clean_reg_names(layer, fc, rules, dry_run=True, changes=changes)
        all_hits.update(stats["rule_hits"])

    unused = sorted(set(rules) - set(all_hits))
    if unused:
        log.info(f"Rules that matched nothing in any layer: {unused}")

    out = os.path.join(folder, f"name_cleanup_dryrun_{stamp}.csv")
    with open(out, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(["layer", "objectid", "reg_name_now", "reg_name_after"])
        writer.writerows(changes)
    log.info(f"{len(changes)} change(s) listed in {out}")
    return 0


if __name__ == "__main__":
    sys.exit(dry_run())