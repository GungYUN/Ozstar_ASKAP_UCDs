"""查询源表中所有满足光谱型条件的源在 CASDA 的 visibility 观测，结果保存为 observations.csv。
运行：python query_catalogue.py
query_visibility.py 也调用这里的 query_source()，两者的筛选条件一致。
Query CASDA visibilities of all catalogue sources that pass the spectral-type cut, saved to observations.csv.
Usage: python query_catalogue.py. query_visibility.py uses the same query_source(), so both apply the same cuts."""
import time

import numpy as np
import pandas as pd
import astropy.units as un
from astropy.coordinates import SkyCoord
from astroquery.utils.tap.core import TapPlus

import config

tap = TapPlus(url="https://casda.csiro.au/casda_vo_tools/tap")
C = 299792458.0  # 光速（m/s）(speed of light)


def query_source(ra, dec):
    """查询一个源的 visibility，按原下载程序的条件筛选；只保留源在主波束半功率半径内的行，每个 SB 只保留离源最近的 beam
    Query one source with the original download cuts; keep rows within the half-power radius and the nearest beam per SB"""
    job = tap.launch_job_async(F"SELECT TOP 2000 * FROM ivoa.obscore where(dataproduct_type = 'visibility'"
                               F"And t_exptime > 500 And obs_id LIKE 'ASKAP-%' )"
                               F"AND 1 = CONTAINS(POINT('ICRS',{ra},{dec}),"
                               F"circle('ICRS', s_ra,s_dec, 1))")
    r = job.get_results()
    print(f'  Found {len(r)} rows')
    if len(r) == 2000:
        print('  WARNING: hit the TOP 2000 limit, results may be incomplete')
    r = r[(r['quality_level'] == 'GOOD') | (r['quality_level'] == 'UNCERTAIN')]
    sb_numbers = np.array([int(str(obs_id).replace('ASKAP-', '').replace("b'", "").replace("'", "")) for obs_id in r['obs_id']])
    r = r[(sb_numbers >= 10000) & (sb_numbers != 65478)]
    size_limit_kb = config.MAX_FILE_GB * 1024**2  # access_estsize 单位为 KB (access_estsize is in KB)
    for row in r[r['access_estsize'] > size_limit_kb]:
        print(f"  Removed, larger than {config.MAX_FILE_GB} GB: {row['obs_id']} | {row['filename']} | {row['access_estsize'] / 1024**2:.1f} GB")
    r = r[r['access_estsize'] <= size_limit_kb]

    # 主波束半功率半径随频率变化：1.4 GHz 时 FWHM ≈ 1.2 度，半径 = 0.6 度 × 1.4 GHz / 中心频率
    # Half-power radius scales with frequency: 0.6 deg x 1.4 GHz / central frequency
    central_freq = (C / r['em_min'] + C / r['em_max']) / 2  # em_min、em_max 为波长（m）(wavelengths in m)
    target = SkyCoord(ra=ra*un.deg, dec=dec*un.deg, frame='icrs')
    r['separation'] = target.separation(SkyCoord(ra=r['s_ra'], dec=r['s_dec'], frame='icrs')).deg
    r = r[r['separation'] <= 0.6 * 1.4e9 / central_freq]

    # 每个 SB 只保留离源最近的 beam (keep the nearest beam per SB)
    r.sort(['obs_id', 'separation'])
    r = r[np.unique(r['obs_id'], return_index=True)[1]]
    r.remove_column('separation')
    return r


if __name__ == '__main__':
    df = pd.read_csv(config.CATALOGUE)
    df = df[df['sptnumabs_formula'] >= config.SPTNUM_THRESHOLD]  # NaN 自动排除 (NaN is excluded)
    frames, failed = [], []
    for n, (_, row) in enumerate(df.iterrows(), 1):
        print(f"[{n}/{len(df)}] {row['UCS_name']}")
        for attempt in range(5):
            try:
                data = query_source(row['ra_j2000_formula'], row['dec_j2000_formula'])
                break
            except Exception as e:
                print(f'  Query failed (attempt {attempt + 1}), retrying in 30 s: {e}')
                time.sleep(30)
        else:
            failed.append(row['UCS_name'])
            continue
        if len(data) == 0:
            continue
        frame = data.to_pandas()
        start = (int(row['UCS']) - 1) // 50 * 50 + 1
        frame.insert(0, 'batch', f'UCS{start}-{start + 49}')
        frame.insert(0, 'UCS_name', row['UCS_name'])
        frame.insert(0, 'UCS', int(row['UCS']))
        frames.append(frame)

    obs = pd.concat(frames, ignore_index=True)
    obs.to_csv(config.OBSERVATIONS, index=False)
    print(f'\n{len(obs)} observations saved to {config.OBSERVATIONS}')
    print('Estimated download per batch (TB, including data already downloaded or not yet released):')
    print((obs.groupby('batch', sort=False)['access_estsize'].sum() / 1024**3).round(2).to_string())
    if failed:
        print('Query failed for these sources, run again:', failed)
