"""第三步：下载-处理自动循环。把 config.py 的 UCS_START–UCS_END 从 UCS_START 起每 GROUP_SIZE 个编号分为一组，
每组先下载、再提交处理；全部提交后不等处理完，直接下载下一组。每组提交后把已处理完的 SB 记入已处理表（record_processed.py）。
磁盘上最多同时有：上一组最后至多 N_SOURCES 个源的未处理数据 + 新一组的数据。只运行一个实例。
运行（farnarkle 的 tmux 中）：python run_pipeline.py
中途停止后，重新运行同一命令即可续跑：已下载的 SB、已处理的 SB（有 .ds 或在已处理表中）、已在队列中的源都会跳过，前面各组失败的 SB 会再提交一次；
范围很长时，可先把 UCS_START 改为当前组的起点，避免把前面的组再走一遍。
Step 3: download-process loop. UCS_START-UCS_END is split into groups of GROUP_SIZE numbers; each group is downloaded and
submitted, then the next group is downloaded without waiting for the jobs to finish. After each group the SBs finished so far are
added to the processed table (record_processed.py). On disk at the same time: at most the unprocessed data of the last N_SOURCES
sources of the previous group, plus the new group. Run one instance only.
Usage (in tmux on farnarkle): python run_pipeline.py. Run the same command again to resume."""
import os
import subprocess
import sys
import time

import config
from query_visibility import download, source_folder  # 导入时登录 CASDA (logs in to CASDA on import)
from record_processed import record
from submit_source import queued_sources


def wait_for(group):
    """等到 group 中的源都离开 Slurm 队列，每 5 分钟检查一次 (wait until no source of the group is in the Slurm queue)"""
    while queued_sources() & group:
        time.sleep(300)


os.chdir(os.path.dirname(os.path.abspath(__file__)))  # submit_source.py 在本文件夹中 (submit_source.py is in this folder)
for start in range(config.UCS_START, config.UCS_END + 1, config.GROUP_SIZE):
    end = min(start + config.GROUP_SIZE - 1, config.UCS_END)
    group = {f'UCS{n}' for n in range(start, end + 1)}
    print(f'\n===== {time.strftime("%Y-%m-%d %H:%M")} group UCS{start}-{end} =====', flush=True)
    limit_reached = True
    while limit_reached:  # 下载在 MAX_DOWNLOAD_TB 处停止时，处理完已下载的部分再下载本组剩下的 (then download the rest)
        # 重启后，或下载达到上限后，本组可能还有作业在队列中：先等它们结束再下载，否则新下载的 .checksum 会改变排序，使任务号错位
        # (after a restart or the download limit this group may still have jobs in the queue: new .checksum files would shift their task numbers)
        wait_for(group)
        limit_reached = download(start, end)
        dirs = [d for d in map(source_folder, range(start, end + 1)) if os.path.isdir(d)]  # 本组中有数据的源 (sources with data)
        # sbatch 失败（如 Slurm 维护）：5 分钟后对本组重试，成功之前不下载下一组；每次重试都会重新读取 config.py
        # (sbatch failed, e.g. Slurm maintenance: retry this group every 5 minutes and never download the next group first)
        while subprocess.run([sys.executable, 'submit_source.py', *dirs]).returncode:
            print('submit_source.py failed, retrying in 5 minutes', flush=True)
            time.sleep(300)
    record()  # 把目前已生成的 .ds 记入已处理表 (add the .ds made so far to the processed table)

print('\nAll groups submitted, waiting for the last jobs to finish', flush=True)
wait_for({f'UCS{n}' for n in range(config.UCS_START, config.UCS_END + 1)})
record()
print('All groups done')
