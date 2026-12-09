# DStools options used by process_dstools.py, one option per line.
# A line starting with # is not passed, so DStools uses its own default (shown in [brackets]).
# To use an option, remove the # in front of its line and set the value; process_dstools.py needs no change.
# Options noted as set by process_dstools.py, and all file paths of the data, must not be added here.
# Options and defaults are those of the DStools version inside the SIF (config.SIF).
import config

# ===== dstools-askap-preprocess (no options) =====
PREPROCESS = 'dstools-askap-preprocess'

# ===== dstools-create-model =====
CREATE_MODEL = (
    'dstools-create-model'
    ' --band AK_low'                               # AK_low, AK_mid, AK_high, AT_L, AT_C, AT_X, AT_K, MKT_UHF, MKT_L; sets imsize and cell [AT_L]
    ' --iterations 100000'                          # maximum number of clean iterations [30000]
    f' --threads {config.CPUS_PER_SB}'             # CPU cores, from CPUS_PER_SB in config.py [all cores WSClean sees]
    f' --abs-mem {config.MEM_PER_SB_GB * 3 // 4}'  # WSClean memory limit in GB, 75% of MEM_PER_SB_GB in config.py [no limit]
    # ' --imsize 6144'                             # image size in pixels [from --band: AK_low 6144, AK_mid and AK_high 4500]
    # ' --cell 2.5'                                # pixel size in arcsec [from --band: AK_low 2.5, AK_mid 1.5, AK_high 1.25]
    # ' --config 6km'                              # ATCA array configuration: 6km, 750_no6, 750_6, H168; ignored for ASKAP [6km]
    # ' --mgain 0.8'                               # major cycle loop gain [0.8]
    # ' --threshold 3'                             # clean threshold in multiples of the RMS [3]
    # ' --channels-out 8'                          # number of sub-band images [8]
    # ' --datacolumn corrected'                    # data or corrected [corrected]
    # ' --deconvolution-channels 8'                # number of sub-bands used in deconvolution [8]
    # ' --subimages 1'                             # subimages per axis for parallel deconvolution [1]
    # ' --spectral-pol-terms 3'                    # polynomial terms for the spectral structure in MFS deconvolution [3]
    ' --minuvw-m 200'                            # minimum uv distance in metres [none]
    # ' --minuvw-l 100'                            # minimum uv distance in wavelengths [none]
    ' --multiscale'                              # multiscale deconvolution [off]
    # ' --multiscale-scale-bias 0.7'               # higher values give more weight to large scales [0.7]
    # ' --multiscale-max-scales 8'                 # maximum number of multiscale scales [8]
    # ' --fits-mask /path/to/mask.fits'            # FITS image used as the deconvolution mask [none]
    # ' --target-mask /path/to/target.fits'        # FITS image of target pixels excluded from the mask [none]
    # ' --galvin-clip-mask /path/to/clip.fits'     # FITS image for the minimum absolute clip mask [none]
    # ' --erode-beam-shape'                        # erode the mask with the synthesised beam [off]
    # ' --local-rms-window 25'                     # local RMS window in multiples of the PSF [none]
    # ' --mask-threshold 5'                        # automask threshold in multiples of the RMS [5]
    # ' --robust 0.5'                              # Briggs robust weighting [0.5]
    # ' --phasecentre 180.0 -45.0'                 # imaging phase centre RA Dec in degrees [phase centre of the MS]
    # ' --temp-dir /path/to/tmp'                   # folder for temporary WSClean files [the model folder]
    # ' --parallel-gridding 4'                     # number of gridders run in parallel [WSClean default]
    # ' --parallel-reordering 4'                   # threads used for reordering [WSClean default]
    # ' --savelogs'                                # store processing logs [off]
    # ' --verbose'                                 # verbose logging [off]
    # --name and --out-dir must keep their defaults: process_dstools.py looks for wsclean_model/wsclean-MFS-I-model.fits
)

# ===== dstools-insert-model =====
INSERT_MODEL = (
    'dstools-insert-model'
    # ' --mask-radius 10'                          # radius of the automatic target mask in arcsec [decided by DStools]
    # --mask-pos (-p) is set by process_dstools.py (proper-motion corrected position); --interactive is not for batch jobs
)

# ===== dstools-subtract-model =====
SUBTRACT_MODEL = (
    'dstools-subtract-model'
    ' --split-ms'                                  # write the subtracted data to <ms>.subtracted.ms; process_dstools.py needs it [off]
)

# ===== dstools-extract-ds =====
EXTRACT_DS = (
    'dstools-extract-ds'
    ' --minuvdist 500'                             # minimum uv distance in metres kept when averaging over baselines [0]
    # ' --datacolumn data'                         # data, corrected or model [data]
    # ' --primary-beam /path/to/pb.fits'           # primary beam image for the flux scale; a path that does not exist computes it [none]
    # ' --noflag'                                  # remove the flagging mask [off]
    # ' --no-baseline-average'                     # do not average over baselines [average]
    # ' --verbose'                                 # verbose logging [off]
    # --phasecentre (-p) is set by process_dstools.py (proper-motion corrected position)
)
