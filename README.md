# Trailmap Automation

Automated weekly pipeline that moves MAPC trails edit from a local file gdb, through QA/QC, into two PostgreSQL
database and out to [trailmap.mapc.org] via ArcGIS feature services and finally rebuilds the vector tiles on ArcGIS Online.

## The four layers

| Layer                    | Description                                         |
| ------------------------ | --------------------------------------------------- |
| `walking_trails_edit`    | Foot trails, natural surface and narrow paved paths |
| `bike_facilities_edit`   | On-road bike lanes, cycle tracks, sharrows          |
| `shared_use_paths_edit`  | Multi-use paths                                     |
| `land_line_systems_edit` | The LandLine Greenway regional network overlay      |

---

## Pipeline

```
file GDB (*_edit)
    |
    | 1. trails_split_and_join.py       ds-arcgis2
    v
WORK_GDB (*_split)                      c:\MAPC_Trails_Work\trails_work.gdb
    |
    | 2. trails_push_mechanism.py       ds-arcgis2
    v
gisdata (*_edit)                        transactional
    |
    | 3. trails_publish_mechanism.py    ds-arcgis2
    v
gisdata2 (*_publish)                    publication
    |
    | 4. publish_vector_tiles.py        52.86.211.230
    v
ArcGIS Online vector tile cache         item bfcb5618827f4cf2a40e2bdad2554513
```

`gisdata2` feeds the ArcGIS Server feature services behind the community Profile and Dashboard. The
AGOL tile cache is a **snapshot taken at build time** which is why stage 4 must run after Stage 3 and
it doesn't read the database live.

## What each stage does

**1. Split and Join:** Splits every trail segments at municipal boundaries so each segment belongs to one town assignes `muni_id` from the overlay, with a nearest-municipality fallback and `muni_id = 999` for genuinely out-of-state segments merges back false splits; splits at trail-trail intersections (not for landline); applies a 50 m landline `reg_name` lookup to unnamed segments; recalculates `length_ft`. Writes `*_split` and a row per layer to `split_log`.

**2. Push:** Tier 1 QA/QC on the split output, then replaces the transactional table's contents inside an `arcpy.da.Editor` session so a failure rolls back rather than leaving the table empty.

**3. Publish:** Transactional to publication, dropping `muni_id = 999` records — they have no municipality to aggregate to. Writes `publication_log`.

**4. Vector tiles:** Builds a `.vtpk`, uploads it, and calls `gis.content.replace_service()` so the live item keeps its ID and URL. Prunes old generations, keeping `KEEP_GENERATIONS = 2`.

### Exit codes

Defined once in `notify.py`. A scheduled task reads the exit code and nothing else.

| Code | Meaning                                           | Slack                                                   |
| ---- | ------------------------------------------------- | ------------------------------------------------------- |
| 0    | Succeeded                                         | silent — except stage 4, which posts a weekly heartbeat |
| 1    | A layer or a step failed                          | FAILED                                                  |
| 2    | Upstream stage missing or stale — declined to run | BLOCKED                                                 |
| 3    | Ran, wrote nothing by design (dry run)            | NOTHING WRITTEN                                         |

Code 3 exists for a specific trap: `CONFIRM_REMOVALS = False` validates and writes nothing, so a scheduled run with that flag left off would publish nothing and look like success.

---
