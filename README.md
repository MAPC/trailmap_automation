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
    | 4. publish_vector_tiles.py        aws hosted machine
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

---

## Repository Layout

```
README.md
.gitignore
notify.py
ds-arcgis2/
  config.py
  db_connection.py
  trails_split_and_join.py
  trails_push_mechanism.py
  trails_publish_mechanism.py
  enable_editor_tracking.py
ec2-52.86.211.230/
  publish_vector_tiles.py
```

## Running it

```Powershell
git clone git@github.com:MAPC/trailmap_automation.git
cd trailmap_automation
& "C:\Program Files\ArcGIS\Pro\bin\Python\envs\arcgispro-py3\python.exe" trails_split_and_join.py
```

Stages must run in order and within six hours of each other. Each writes a timestamp log beside the script.

### Exit codes

Defined once in `notify.py`. A scheduled task reads the exit code and nothing else.

| Code | Meaning                                           | Slack                                                   |
| ---- | ------------------------------------------------- | ------------------------------------------------------- |
| 0    | Succeeded                                         | silent — except stage 4, which posts a weekly heartbeat |
| 1    | A layer or a step failed                          | FAILED                                                  |
| 2    | Upstream stage missing or stale — declined to run | BLOCKED                                                 |
| 3    | Ran, wrote nothing by design (dry run)            | NOTHING WRITTEN                                         |

Code 3 exists for a specific trap: `CONFIRM_REMOVALS = False` validates and writes nothing, so a scheduled run with that flag left off would publish nothing and look like success.

Every entry point catches exceptions and calls `log.exception()` before notifying. Without that, a crash writes its traceback to a stderr that Task Scheduler discards, and you get exit 1 with an empty log and no Slack message.

## Guards

The two machine cannot see each other, so ordering is enforced through audit tables rather than a orchestrator.

- **`split_log`:** - the push refuses if any layer's split is older than 6 hours.
- **`publication_log`:** - the title job refuses if publication is older than 6 hours.

## Alerting

Failures post to `#gis-trails-pipeline`. Stage 4 also posts one OK per successful week - **if that message stops arriving, the chain has stopped**. It is a signal task never fired at all.

## For whoever edits the data

Three attributes must be set, or the push halts

| Field | Layers | Valid Values |
|---|---|---|
| `fac_stat`| all four | 1, 2, 3, 4 |
| `fac_type`| walking| 1, 2, 3 |
| `fac_type`| shared use | 1, 2, 3 |
| `fac_type`| bike | 1, 2, 3, 4, 5, 7, 9 |
| `seg_type`| landline | 1, 2, 3, 4, 5, 6, 9, 11, 12, 19 |

Geometry must not be null — that is the only geometry check. **`muni_id` and `length_ft` are computed; do not fill them in.** Everything else (`local_name`, `prop_name`,`steward`, `datasource` …) is carried through untouched: blank in, blank out. Worth filling in, but nothing blocks on it.

**No field is bound to a domain in the geodatabase**, so ArcGIS Pro will not stop anyone
typing an invalid value. Validation exists only in the pipeline, which means the first
warning is a failed run rather than a red box while editing.

**Save before Monday night.** The pipeline reads the last saved state of the file
geodatabase; unsaved edits in an open Pro session are not picked up.

## Stack

Python 3 (`arcgispro-py3`), arcpy, ArcGIS API for Python, PostgreSQL, ArcGIS Pro, ArcGIS Server, ArcGIS Online, Windows Task Scheduler, Slack incoming webhooks.