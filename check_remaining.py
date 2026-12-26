"""检查 config.py 的 UCS_START–UCS_END 范围内还有多少 SB 没有处理。只读，不修改任何文件，也不登录 CASDA。
运行（farnarkle 上，随时可以）：python check_remaining.py
剩余 = 观测表（query_catalogue.py 的输出）中已公开的 SB - 已处理表中的 SB - 已有 .ds 的 SB。
观测表之后才公开的 SB 不会算入；要包括它们，先重新运行 query_catalogue.py。
Count the SBs in UCS_START-UCS_END of config.py that are not processed yet. Read-only, no CASDA login.
Usage (on farnarkle, at any time): python check_remaining.py
Remaining = released SBs in the observation table (made by query_catalogue.py) - SBs in the processed table - SBs with a .ds.
SBs released after the table was made are not counted; run query_catalogue.py again to include them."""
import os
import time

import pandas as pd

import config
from record_processed import ds_sbs, processed_sbs
from submit_source import queued_sources

# 范围内满足光谱型条件的源，与 query_visibility.py 相同 (sources in the range that pass the spectral-type cut, as in query_visibility.py)
stars = pd.read_csv(config.CATALOGUE)
stars = stars[stars['UCS'].between(config.UCS_START, config.UCS_END) & (stars['sptnumabs_formula'] >= config.SPTNUM_THRESHOLD)]

# 这些源的已公开的 SB；未公开的 SB 没有公开日期 (released SBs of these sources; an unreleased SB has no release date)
obs = pd.read_csv(config.OBSERVATIONS, usecols=['UCS_name', 'obs_id', 'obs_release_date'])
obs = obs[obs['UCS_name'].isin(stars['UCS_name']) & obs['obs_release_date'].notna()]

done = processed_sbs() | ds_sbs()
sources_left = sbs_left = 0
for source, rows in obs.groupby('UCS_name', sort=False):
    sbs = [obs_id.replace('ASKAP-', '') for obs_id in rows['obs_id']]
    left = [sb for sb in sbs if (source, sb) not in done]
    if left:
        print(f'{source}: {len(left)} of {len(sbs)} SBs left: {" ".join(left)}')
        sources_left += 1
        sbs_left += len(left)

print(f'\nUCS{config.UCS_START}-{config.UCS_END}: {sbs_left} of {len(obs)} SBs left, in {sources_left} sources')
print('Sources in the Slurm queue now:', ' '.join(sorted(queued_sources())) or 'none')
print('Observation table made on', time.ctime(os.path.getmtime(config.OBSERVATIONS)))
