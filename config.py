"""
Shared constants for the MAPC trails pipeline scripts.
"""
# READ-ONLY to this pipeline. David's editing geodatabase, on a share where
# four people hold Windows sessions, several disconnected for months. An
# ArcGIS Pro process in any of them holds a schema lock: reads succeed through
# it, writes do not. Hence WORK_GDB below.
#
# UNC, never K:\ -- a mapped drive is created per-session at login, so it does
# not exist for a task running with nobody logged on (ERROR 000732).
FILE_GDB = r"\\data-sync\Public\DataServices\Projects\Current_Projects\Transportation\Bike_Pedestrian_Facilities\Analysis\Project Files\Trailmap Database\MAPC_Trails\MAPC_Trails_Database\MAPC_Trails_Database.gdb"

# Everything the pipeline WRITES: the _temp_* classes and the *_split outputs
# the push reads. Local disk, deliberately -- not a network path (lock) and not
# under C:\Users (a task with no profile resolves that unreliably).
WORK_GDB = r"C:\MAPC_Trails_Work\trails_work.gdb"

# Transactional PostgreSQL — the shared source/target across all three scripts
TRANS_INSTANCE = "[INSTANCE]"
TRANS_DATABASE = "[DATABASE]"
TRANS_USER = "[USERNAME]"
TRANS_FEATURE_DATASET = "[FEATURE DATASET]"

# muni_id value meaning "outside Massachusetts" — not a real municipality
OUT_OF_STATE_MUNI_ID = 999


