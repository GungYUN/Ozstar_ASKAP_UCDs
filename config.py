# ASKAP_Combined_Image (OzSTAR version) settings
# Constants only: Part 1 (download) and Part 2 (inside the SIF) run in different Python environments

# ===== Catalogue and range =====
CATALOGUE = '/fred/oz538/qhuang/DStools_Auto_Processing/UltracoolSheet_Version2.1_index_unbinaryUCD.csv'
UCS_START = 2001       # first source to download (any number)
UCS_END = 2100         # last source to download (any number); data go to UCS1-50, UCS51-100, ... by UCS number
SPTNUM_THRESHOLD = 20   # only process sources with sptnumabs_formula >= this value

# ===== Output paths =====
DATA_ROOT = '/fred/oz538/qhuang/DStools_Auto_Processing/Visibility'                # data saved to DATA_ROOT/UCS1-50/<source>/LongObs/
OBSERVATIONS = '/fred/oz538/qhuang/DStools_Auto_Processing/UCDs_observations.csv'  # output of query_catalogue.py, used by check_remaining.py

# ===== Record files =====
PROCESSED = '/fred/oz538/qhuang/DStools_Auto_Processing/processed_SBs.csv'  # source,sb; listed SBs are not downloaded or processed again
FAILED_LOG = '/fred/oz538/qhuang/DStools_Auto_Processing/failed_downloads.txt'  # files and sources that failed to download

# ===== CASDA download =====
CASDA_USER = 'qhua0119@uni.sydney.edu.au'
MAX_DOWNLOAD_TB = 2    # download limit per run of query_visibility.py (TB)
MAX_FILE_GB = 50       # files larger than this (GB) are not downloaded

# ===== Part 2: DStools processing with Slurm (DStools options are in dstools_config.py) =====
SIF = '/fred/oz538/qhuang/dstools/dstools-260925.sif'
N_SOURCES = 4            # sources in the Slurm queue at the same time (submit_source.py waits while it is full)
N_PARALLEL = 8           # SBs of one source running at the same time
CPUS_PER_SB = 8          # cores for each SB task (keep -j in dstools_config.py the same)
MEM_PER_SB_GB = 40       # memory for each SB task in GB (keep --abs-mem in dstools_config.py below it)
TIME_PER_SB = '5:00:00'  # time limit for each SB task (hours:minutes:seconds)
# Set MEM_PER_SB_GB and TIME_PER_SB from a test run: sacct -j <job id> -o JobID,State,Elapsed,MaxRSS

# ===== Part 3: download-process loop (run_pipeline.py) =====
GROUP_SIZE = 25          # UCS numbers per group: download the group, submit it, then go to the next group
# Groups start at UCS_START and need not match the UCS1-50, UCS51-100, ... folders (one group can span two)
