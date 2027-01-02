# ASKAP UCD DStools Pipeline (OzSTAR)

**English** | [中文](README_zh.md)

Downloads ASKAP visibilities from CASDA for the ultracool dwarfs (UCDs) in the UltracoolSheet catalogue, and uses DStools to make a dynamic spectrum (`.ds`) and Stokes I/V images for every SB. Processing runs as Slurm jobs on OzSTAR.

## Files

| File | What it does |
|---|---|
| `config.py` | All settings: source range, paths, download limits, SIF, Slurm resources, queue sizes |
| `dstools_config.py` | Options for each DStools command |
| `env.sh` | Loads the Python environment on OzSTAR |
| `query_catalogue.py` | Queries CASDA for the visibilities of all catalogue sources and saves the observation table (`OBSERVATIONS`) |
| `query_visibility.py` | Downloads the `.ms.tar` files and their `.checksum` files for sources `UCS_START`–`UCS_END` |
| `submit_source.py` | Submits each source as one Slurm job array (one task per SB), with at most `N_SOURCES` sources in the queue |
| `process_decompress.sh` | One Slurm task: checks the MD5, unpacks one SB, runs `process_dstools.py` inside the SIF, and deletes the `.ms.tar` after success |
| `process_dstools.py` | Processes one SB with DStools: builds and subtracts the sky model, extracts the dynamic spectrum, cleans up |
| `record_processed.py` | Adds every SB that has a `.ds` to the processed table (`PROCESSED`); SBs in this table are not downloaded or processed again |
| `run_pipeline.py` | Runs everything automatically, group by group: download, submit, record |
| `check_remaining.py` | Counts the sources and SBs in `UCS_START`–`UCS_END` that are not processed yet (read-only) |
| `Documents/` | Detailed flow of every program (`PIPELINE_FLOW.md`, in Chinese) |

## How to run

1. **Set up (once).** Copy the files to a folder on OzSTAR. In `config.py`, set the paths (catalogue, data, tables, SIF), `CASDA_USER` and the source range. In `env.sh`, set the path of your Python venv. The venv needs numpy, pandas, astropy, astroquery, keyring and keyrings.alt.

2. **Load the environment** in every new shell:
   ```bash
   cd <code folder>
   source env.sh
   ```

3. **Build the observation table** (once, and again when CASDA has new data). `check_remaining.py` uses it to count the remaining SBs. Each run rewrites the whole table, with only the sources that pass `SPTNUM_THRESHOLD`.
   ```bash
   python query_catalogue.py
   ```

4. **Run the pipeline** in tmux on farnarkle (Slurm jobs can only be submitted from there):
   ```bash
   tmux new -s pipeline
   python run_pipeline.py
   ```
   - The source range is split into groups of `GROUP_SIZE` UCS numbers. Each group is downloaded and submitted, then the next group is downloaded without waiting for the jobs to finish.
   - The first run asks for the CASDA password; keyring saves it.
   - To come back to the session, log in to the same farnarkle node and run `tmux attach -t pipeline`.

5. **Check and resume.** A login-node restart stops `run_pipeline.py`, but the submitted jobs keep running. To see what is left:
   ```bash
   python check_remaining.py
   ```
   If anything is left, run `python run_pipeline.py` again. Downloaded SBs, processed SBs and sources already in the queue are skipped. For a long range, first set `UCS_START` to the group where it stopped.

**Steps by hand (instead of step 4):**
```bash
python query_visibility.py                              # download UCS_START–UCS_END
python submit_source.py <DATA_ROOT>/UCS2001-2050/UCS*   # submit these sources
python record_processed.py                              # record the finished SBs
```
After the jobs finish, the same `submit_source.py` command submits only the SBs that failed; each one starts again from its `.ms.tar`.

## Results

Each SB folder keeps the dynamic spectrum and the Stokes I and V images:
```
DATA_ROOT/UCS2001-2050/UCS2030/LongObs/SB55829_beam01/
├── SB55829_beam01.ds
└── wsclean_model/
    ├── wsclean-MFS-I-image.fits
    └── wsclean-MFS-V-image.fits
```
Slurm logs are in `logs/` in the code folder.

## Notes

- Before moving data off OzSTAR, run `python record_processed.py`, so the moved SBs are not downloaded again.
- To reprocess an SB, delete its line from the processed table, and its SB folder if it is still there.
- To record results made on another machine, run `record_processed.py` there with `DATA_ROOT` and `PROCESSED` set to paths on that machine, then append its lines (without the header) to the table on OzSTAR.
