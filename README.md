# Trailmap Automation

Automated weekly pipeline that moves MAPC trails edit from a local file gdb, through QA/QC, into two PostgreSQL
database and out to [trailmap.mapc.org] via ArcGIS feature services and finally rebuilds the vector tiles on ArcGIS Online.
