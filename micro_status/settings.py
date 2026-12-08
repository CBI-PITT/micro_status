import os
import json

from dotenv import load_dotenv


os.umask(0o002)

FASTSTORE_ACQUISITION_FOLDER = "/CBI_FastStore/Acquire/"
RSCM_FASTSTORE_ACQUISITION_FOLDER = "/CBI_FastStore/Acquire/RSCM"
MESOSPIM_FASTSTORE_ACQUISITION_FOLDER = "/CBI_FastStore/Acquire/MesoSPIM"
HIVE_ACQUISITION_FOLDER = "/h20/Acquire/"
RSCM_HIVE_ACQUISITION_FOLDER = "/h20/Acquire/RSCM"
MESOSPIM_HIVE_ACQUISITION_FOLDER = "/h20/Acquire/MesoSPIM"
DB_LOCATION = "/CBI_FastStore/Iana/RSCM_MesoSPIM_datasets.db"
DB_BACKUPS_DIR = "/CBI_FastStore/Iana/db_backups"
FASTSTORE_TRASH_LOCATION = "/CBI_FastStore/trash/autodelete"
HIVE_TRASH_LOCATION = "/h20/trash/autodelete"
RSCM_FASTSTORE_TRASH_FOLDER = os.path.join(FASTSTORE_TRASH_LOCATION, "RSCM")
MESOSPIM_FASTSTORE_TRASH_FOLDER = os.path.join(FASTSTORE_TRASH_LOCATION, "MesoSPIM")
FASTSTORE_TRASH_CLEANUP_MARKER = "/CBI_FastStore/tmp/faststore_trash_cleanup_day.txt"
STALE_ACQUIRE_MOVE_MARKER = "/CBI_FastStore/tmp/stale_acquire_move_day.txt"
TRASH_RETENTION_DAYS = 3
STALE_ACQUIRE_MOVE_AGE_DAYS = 30

SLACK_URL = "https://slack.com/api/chat.postMessage"
load_dotenv()
SLACK_CHANNEL_ID = os.getenv("SLACK_CHANNEL")
SLACK_HEADERS = {'content-type': 'application/json', 'Accept-Charset': 'UTF-8', 'Authorization': f'Bearer {os.getenv("SLACK_TOKEN")}'}
PROGRESS_TIMEOUT = 1200  # seconds
RSCM_FOLDER_STITCHING = "/CBI_FastStore/clusterStitchTEST"
RSCM_FOLDER_BUILDING_IMS = "/CBI_FastStore/clusterStitch"
CBPY_FOLDER = "/CBI_FastStore/clusterPy"
# DASK_DASHBOARD = os.getenv("DASK_DASHBOARD")
CHROME_DRIVER_PATH = '/h20/CBI/Iana/projects/internal/micro_status/chromedriver'
MAX_ALLOWED_STORAGE_PERCENT = 94
STORAGE_THRESHOLD_0 = 85
STORAGE_THRESHOLD_1 = 90
CHECKING_TIFFS_ENABLED = True
MESSAGES_ENABLED = True
# MESSAGES_ENABLED = False
WHERE_PROCESSING_HAPPENS = {
    'stitch': 'faststore',
    'build_composites': 'faststore',
    'denoise': 'faststore',
    'build_ims': 'hive'
}
DATA_LOCATION = {
    'faststore': RSCM_FASTSTORE_ACQUISITION_FOLDER,
    'hive': RSCM_HIVE_ACQUISITION_FOLDER
}
DATETIME_FORMAT = "%Y-%m-%d_%H-%M-%S"
PEACE_JSON_FOLDER = "/h20/CBI/Iana/json"
BRAIN_DATA_PRODUCERS = ["klimstra", "cebra", "dutta", "dermody"]
OME_ZARR_PIS = set(['klimstra-w', 'delima-s', 'zhao-y'])

DASK_JSON_PATH = "/CBI_FastStore/cbiPythonTools/RSCM/RSCM/dask_scheduler_info.json"
if os.path.exists(DASK_JSON_PATH):
    dask_json = json.load(open(DASK_JSON_PATH, "r"))
    DASK_DASHBOARD = dask_json['address'].replace("tcp", "http")[:-4] + '8787/'
else:
    dask_json = None
    DASK_DASHBOARD = None

ALLOW_MOVES_ANYTIME = True
RESTRICT_MOVING_TIME = False
MOVE_TIMES = {'start': 17, 'stop': 6}

MESOSPIM_AUTO_STITCH_FOLDER = "/CBI_FastStore/tmp/stitch_jobs"
MOVE_JOBS_DIR = "/CBI_FastStore/tmp/move_jobs"

# Incremental MAX previews generated while MesoSPIM imaging is in progress.
# Each MAX tile is downscaled into its own PNG and placed on a per-channel
# grid composite; both are overwritten as new MAX files appear.
MESOSPIM_MAXIP_PREVIEW_PYTHON = '/h20/home/lab/miniconda3/envs/peace/bin/python'
MESOSPIM_MAXIP_PREVIEW_DIRNAME = 'png_maxips'
MESOSPIM_MAXIP_PREVIEW_DOWNSCALE = 4
# A MAX file must be at least this old before it is treated as fully written.
MESOSPIM_MAXIP_COMPLETE_AGE_SECONDS = 500

NEW_DATASET_MARKER_FILENAME = ".microstatus.json"
TRASH_TIMESTAMP_MARKER_SUFFIX = ".trash_moved_at"

# Microscope metadata archive: one zip per finished MesoSPIM dataset, plus a
# copy next to the final Imaris file in the PI's Public folder
MESOSPIM_METADATA_ARCHIVE_DIR = "/h20/CBI/Databases/mesospim_metadata_archive"
# SLURM logs archive: one zip of the logs_mesospim_utils dir per moved
# MesoSPIM dataset (same zip name as the metadata backup, _slurm_logs.zip)
MESOSPIM_SLURM_LOGS_ARCHIVE_DIR = "/h20/CBI/Databases/mesospim_logs_archive"
# Public folder root (module constant so sandbox QA can monkeypatch it)
PUBLIC_FOLDER_ROOT = "/h20/Public"

# Secondary MesoSPIM processing: launched once per dataset after the move to
# Hive completes, for datasets imaged on MesoSPIM 2 (instrument_id in the
# dataset DB). The script queues all SLURM jobs itself, so no monitoring after launch.
MESOSPIM_SECONDARY_PYTHON = '/h20/home/lab/miniconda3/envs/mesospim_dev/bin/python'
MESOSPIM_SECONDARY_SCRIPT = '/h20/CBI/Iana/src/mesospim_utils/mesospim_utils/automated.py'

# Automatic virtual-zarr mosaic manifest (channels format, consumable by
# mesospim-virtual-zarr): written once per OME-Zarr dataset into the dataset
# root when imaging finishes. Tile placement uses automatic grid offsets from
# overlap_yx, so users may hand-edit the file (e.g. fitted positions) - the bot
# never overwrites an existing manifest.
MESOSPIM_MOSAIC_MANIFEST_FILENAME = "mosaic.json"
# Default Neuroglancer layer color per channel wavelength token (unknown
# channels get no color key and render as the default grayscale layer)
MOSAIC_CHANNEL_COLORS = {
    "405": "blue",
    "488": "green",
    "561": "red",
    "638": "magenta",
    "640": "magenta",
    "647": "magenta",
}
# Fallback overlap when stage positions or camera parameters are missing
MOSAIC_DEFAULT_OVERLAP = [0.10, 0.10]

# Online scheduler (scheduler.cbi.pitt.edu) usage posting for MesoSPIM.
# Credentials (SCHEDULER_USER, SCHEDULER_PASS, SCHEDULER_EMAIL_PASSWORD) are
# read from .env. Set SCHEDULER_POSTING_ENABLED = True after validating.
SCHEDULER_URL = "https://scheduler.cbi.pitt.edu/cbi_logger.php"
SCHEDULER_LOG_DIR = "/CBI_FastStore/Iana/scheduler_transmit_logs"
SCHEDULER_POSTING_ENABLED = True
# Set to any value to spoof a failed transmit and test the error log and
# email path without contacting the scheduler (like timeLogs' fail_transmit)
SCHEDULER_POST_TEST_FAIL = None
# Scheduler MACHINE_IDs for MesoSPIM instruments (per Jesse, scheduler.cbi.pitt.edu).
# Lookups normalize the instrument_id (lowercase, non-alphanumerics stripped),
# so "mesoSPIM 1", "mesospim 1" and "mesoSPIM1" all resolve.
SCHEDULER_MACHINE_IDS = {
    "mesoSPIM 1": 1101,
    "mesoSPIM 2": 1102,
    "mesoSPIM 3": 1113,  # not a typo - the scheduler's ID for mesoSPIM 3
    # All 3 RSCM (ribbon scanner) scopes share one scheduler entity: metadata
    # (vs_series.dat device) is identical across them, so per-scope posting
    # is not possible.
    "Caliber Harley": 1056,
}
# MACHINENAME self-description used for RSCM usage posts (see above)
RSCM_SCHEDULER_MACHINE_NAME = "Caliber Harley"
