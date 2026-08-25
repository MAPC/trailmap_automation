"""
Shared constants for the MAPC trails pipeline scripts
"""

# READ-ONLY to this pipeline. David's editing geodatabase, on a share sessions on. UNC rather than K:\ -- a mapped 
# drive does not exist for a scheduled task with no interactive session.
FILE_GDB = r"\\data-sync\Public\DataServices\Projects\Current_Projects\Transportation\Bike_Pedestrian_Facilities\Analysis\Project Files\Trailmap Database\MAPC_Trails\MAPC_Trails_Database\MAPC_Trails_Database.gdb"

WORK_GDB = r"C:\MAPC_Trails_Work\trails_work.gdb"

# Transactional PostgreSQL — the shared source/target across all three scripts
TRANS_INSTANCE = "10.10.10.240"
TRANS_DATABASE = "gisdata"
TRANS_USER = "mapc"
TRANS_FEATURE_DATASET = "gisdata.mapc.mapc_trails_edit"

# muni_id value meaning "outside Massachusetts" — not a real municipality
OUT_OF_STATE_MUNI_ID = 999