"""用 DStools 处理一个 SB：即原程序的 process_sb_folder()，每个 Slurm 数组任务处理一个 SB。
Process one SB with DStools: the original process_sb_folder(), one SB per Slurm array task.
由 process_decompress.sh 在 SIF 中运行 / Run by process_decompress.sh inside the SIF:  python process_dstools.py <source>/LongObs/SB<id>_beam<nn>
某一步的输出已存在时跳过该步，所以失败的任务直接重新提交即可。
A step is skipped when its output already exists, so a failed task can simply be submitted again."""
import glob
import os
import re
import shutil
import stat
import subprocess
import sys

import numpy as np
import pandas as pd
from astropy.io import fits

import config
import dstools_config as ds

MJD_J2000 = 51545  # J2000.0 的 MJD (MJD of J2000.0)
sb_path = os.path.abspath(sys.argv[1])
sb_folder = os.path.basename(sb_path)
source = sb_path.split(os.sep)[-3]  # 路径为 <源>/LongObs/<SB文件夹> (path is <source>/LongObs/<SB folder>)


def run(command):
    """在 SB 文件夹中运行一个 DStools 命令，成功返回 True
    Run one DStools command in the SB folder; True if it succeeded"""
    print('Running:', command)
    return subprocess.run(command, shell=True, cwd=sb_path).returncode == 0


def remove_readonly(func, path, _):
    """rmtree 的出错处理：把只读文件改为可写后再删除
    rmtree error handler: make the file writable and delete it again"""
    os.chmod(path, stat.S_IWRITE)
    func(path)


if any(f.endswith('.ds') for f in os.listdir(sb_path)):  # 已有 .ds 说明已处理完成 (already processed)
    print(f'{sb_folder}: .ds already exists, skipped')
    sys.exit()

# 上次中断（如超时）时 extract-ds 留下的临时 MS 会使它拒绝再次运行，开始前先删除；与 extract-ds 正常结束时自己删除的文件相同
# Temp MSs left by an interrupted extract-ds (e.g. a timeout) make it refuse to run again, so delete them first;
# they are the same files extract-ds deletes itself when it finishes
for f in glob.glob(os.path.join(sb_path, '*dstools-temp*')):
    print('Removing a temp MS left by an earlier run:', os.path.basename(f))
    shutil.rmtree(f, onexc=remove_readonly)

# 观测时刻的源位置：星表位置 + J2000 以来的自行（t_min 为 MJD）
# Source position at the observation time: catalogue position + proper motion since J2000 (t_min in MJD)
star = pd.read_csv(config.CATALOGUE, index_col='UCS_name').loc[source]
obs = pd.read_csv(config.OBSERVATIONS, usecols=['obs_id', 't_min'])
sb_number = re.search(r'SB(\d+)_beam', sb_folder).group(1)
t_min = obs.loc[obs['obs_id'] == f'ASKAP-{sb_number}', 't_min'].max()  # 找不到时为 NaN (NaN if not found)
if np.isnan(t_min):
    print(f'Warning: SB{sb_number} not in {config.OBSERVATIONS}, using t_min = 60800')
    t_min = 60800
years = (t_min - MJD_J2000) / 365.25
# 自行缺失时按 0 处理；单位 mas/yr，除以 3600000 换算为度 (missing proper motion = 0; mas/yr to deg)
pmra = 0 if np.isnan(star['pmra_formula']) else star['pmra_formula']
pmdec = 0 if np.isnan(star['pmdec_formula']) else star['pmdec_formula']
ra = star['ra_j2000_formula'] + pmra * years / 3600000 / np.cos(np.radians(star['dec_j2000_formula']))  # pmra_formula 含 cos(Dec)，所以 RA 改正要除以 cos(Dec) (pmra_formula includes cos(Dec))
dec = star['dec_j2000_formula'] + pmdec * years / 3600000
print(f'{source} {sb_folder}: {years:.2f} years after J2000, RA {ra}, Dec {dec}')

# 原始 MS（排除 .subtracted.ms）(the original MS, not the .subtracted.ms)
ms_file = os.path.join(sb_path, next(f for f in os.listdir(sb_path) if f.endswith('.ms') and not f.endswith('.subtracted.ms')))
model_path = os.path.join(sb_path, 'wsclean_model')

# 1. 预处理并建立天空模型（模型已存在时跳过）。
#    preprocess 对已修正过的 MS 会报错退出，所以它失败只作警告，与原程序相同。
# 1. Preprocess and build the sky model (skipped when the model exists).
#    Preprocess refuses an MS it has already fixed, so its failure is only a warning, as in the original.
if not os.path.exists(os.path.join(model_path, 'wsclean-MFS-I-model.fits')):
    if not run(f'{ds.PREPROCESS} {ms_file}'):
        print('Warning: preprocess failed, continuing')
    if not run(f'{ds.CREATE_MODEL} {ms_file}'):
        sys.exit(f'{sb_folder}: create-model failed')
    for f in os.listdir(sb_path):  # 新模型使旧的 .subtracted.ms 过时，删除后第 2 步会重做 (a new model makes any old .subtracted.ms out of date)
        if f.endswith('.subtracted.ms'):
            shutil.rmtree(os.path.join(sb_path, f), onexc=remove_readonly)

# 2. 插入模型并减去（.subtracted.ms 已存在时跳过）
# 2. Insert the model and subtract it (skipped when the .subtracted.ms exists)
if not any(f.endswith('.subtracted.ms') for f in os.listdir(sb_path)):
    # 被完全 flag 的通道成像为 NaN，wsclean -predict 会拒绝；改为 0，即该通道不减模型
    # A fully flagged channel images to NaN, which wsclean -predict refuses; set it to 0 (no model for that channel)
    for f in glob.glob(os.path.join(model_path, 'wsclean-*-model*.fits')):
        with fits.open(f, mode='update') as hdul:
            hdul[0].data = np.nan_to_num(hdul[0].data, nan=0, posinf=0, neginf=0)
    if not run(f'{ds.INSERT_MODEL} -p {ra} {dec} {model_path} {ms_file}'):
        sys.exit(f'{sb_folder}: insert-model failed')
    if not run(f'{ds.SUBTRACT_MODEL} {ms_file}'):
        sys.exit(f'{sb_folder}: subtract-model failed')

# 3. 提取动态谱 (extract the dynamic spectrum)
subtracted_ms = os.path.join(sb_path, next(f for f in os.listdir(sb_path) if f.endswith('.subtracted.ms')))
ds_file = os.path.join(sb_path, f'{sb_folder}.ds')
if not run(f'{ds.EXTRACT_DS} -p {ra} {dec} {subtracted_ms} {ds_file}') or not os.path.exists(ds_file):
    sys.exit(f'{sb_folder}: extract-ds failed')

# 4. 清理：只保留 .ds 和 Stokes I、V 图像 (keep only the .ds and the Stokes I and V images)
shutil.rmtree(ms_file, onexc=remove_readonly)
shutil.rmtree(subtracted_ms, onexc=remove_readonly)
for f in os.listdir(model_path):
    if f not in ('wsclean-MFS-I-image.fits', 'wsclean-MFS-V-image.fits'):
        path = os.path.join(model_path, f)
        if os.path.isdir(path):
            shutil.rmtree(path, onexc=remove_readonly)
        else:
            os.remove(path)
print(f'{sb_folder}: done')
