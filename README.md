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

---
