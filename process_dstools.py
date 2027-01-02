"""用 DStools 处理一个 SB，每个 Slurm 数组任务处理一个 SB。
由 process_decompress.sh 在 SIF 中运行，SB 文件夹中只有刚解压的 MS。
任何一步失败就停止，不生成 .ds；再次提交时从头开始。
Process one SB with DStools, one SB per Slurm array task.
Run by process_decompress.sh inside the SIF, on a freshly unpacked MS:
  python process_dstools.py <source>/LongObs/SB<id>_beam<nn>
If any step fails, it stops without a .ds; a new submission starts again."""
import glob
import os
import shutil
import subprocess
import sys

import numpy as np
import pandas as pd
from astropy.io import fits
from casacore.tables import table

import config
import dstools_config as ds

MJD_J2000 = 51545  # J2000.0 的 MJD (MJD of J2000.0)
SEC_PER_DAY = 86400
DAYS_PER_YEAR = 365.25
MAS_PER_DEG = 3600000  # 1 度 = 3600000 毫角秒 (milliarcseconds in a degree)
KEEP_IMAGES = ('wsclean-MFS-I-image.fits', 'wsclean-MFS-V-image.fits')

sb_path = os.path.abspath(sys.argv[1])
# 路径为 <源>/LongObs/<SB 文件夹> (path is <source>/LongObs/<SB folder>)
source, _, sb_folder = sb_path.split(os.sep)[-3:]
ms_file = glob.glob(os.path.join(sb_path, '*.ms'))[0]
model_path = os.path.join(sb_path, 'wsclean_model')
ds_file = os.path.join(sb_path, f'{sb_folder}.ds')


def run(command):
    """在 SB 文件夹中运行一个 DStools 命令，失败则停止整个任务
    Run one DStools command in the SB folder; stop the task if it fails"""
    print('Running:', command)
    if subprocess.run(command, shell=True, cwd=sb_path).returncode != 0:
        sys.exit(f'{sb_folder}: failed: {command}')


# 观测时刻的源位置：星表位置 + J2000 以来的自行
# 观测时刻取 MS 中的第一个时间，由秒换算为天，即 MJD
# Source position at the observation time: catalogue position + proper motion
# since J2000. The time is the first one in the MS, from seconds to days (MJD)
star = pd.read_csv(config.CATALOGUE, index_col='UCS_name').loc[source]
with table(ms_file, ack=False) as t:
    mjd = t.getcell('TIME', 0) / SEC_PER_DAY
years = (mjd - MJD_J2000) / DAYS_PER_YEAR
# 自行的单位为 mas/yr，缺失时按 0 处理 (mas/yr; missing proper motion = 0)
pmra = np.nan_to_num(star['pmra_formula'])
pmdec = np.nan_to_num(star['pmdec_formula'])
# pmra 含 cos(Dec)，所以 RA 改正要除以 cos(Dec) (pmra includes cos(Dec))
cos_dec = np.cos(np.radians(star['dec_j2000_formula']))
ra = star['ra_j2000_formula'] + pmra * years / MAS_PER_DEG / cos_dec
dec = star['dec_j2000_formula'] + pmdec * years / MAS_PER_DEG
print(f'{source} {sb_folder}: MJD {mjd:.4f}, '
      f'{years:.2f} years after J2000, RA {ra}, Dec {dec}')

# 1. 预处理并建立天空模型 (preprocess and build the sky model)
run(f'{ds.PREPROCESS} {ms_file}')
run(f'{ds.CREATE_MODEL} {ms_file}')

# 2. 插入模型并减去 (insert the model and subtract it)
# 被完全 flag 的通道成像为 NaN，wsclean -predict 会拒绝；改为 0，即该通道不减模型
# A fully flagged channel images to NaN, which wsclean -predict refuses;
# set it to 0 (no model for that channel)
for f in glob.glob(os.path.join(model_path, 'wsclean-*-model*.fits')):
    with fits.open(f, mode='update') as hdul:
        hdul[0].data = np.nan_to_num(hdul[0].data, posinf=0, neginf=0)
run(f'{ds.INSERT_MODEL} -p {ra} {dec} {model_path} {ms_file}')
run(f'{ds.SUBTRACT_MODEL} {ms_file}')

# 3. 提取动态谱 (extract the dynamic spectrum)
subtracted_ms = glob.glob(os.path.join(sb_path, '*.subtracted.ms'))[0]
run(f'{ds.EXTRACT_DS} -p {ra} {dec} {subtracted_ms} {ds_file}')
if not os.path.exists(ds_file):
    sys.exit(f'{sb_folder}: extract-ds made no .ds')

# 4. 清理：只保留 .ds 和 Stokes I、V 图像
# Clean up: keep only the .ds and the Stokes I and V images
shutil.rmtree(ms_file)
shutil.rmtree(subtracted_ms)
for f in os.listdir(model_path):
    if f not in KEEP_IMAGES:
        os.remove(os.path.join(model_path, f))
print(f'{sb_folder}: done')
