"""逐个提交源进行处理：每个已下载的 SB 是一个 Slurm 数组任务，资源设置见 config.py 的 Part 2。
Submit sources one by one: one Slurm array task per downloaded SB, with the Part 2 settings in config.py.

用法（在 farnarkle 的 tmux 中，源下载完成后）/ Usage (on farnarkle, in tmux, after the sources have finished downloading):
  python submit_source.py /fred/oz299/qhuang/DStools_Auto_Processing/Visibility/UCS2001-2050/UCS*
队列中最多同时有 N_SOURCES 个源：队列满时，下一个源等到有源完成后再提交。
At most N_SOURCES sources are in the queue: when it is full, the next source waits until one has finished.
已在队列中的源、已有 .ds 或已在已处理表（config.py 的 PROCESSED）中的 SB 都会跳过，所以之后再次运行同一命令，只会提交剩下的或失败的部分。
Sources already in the queue and SBs that have a .ds or are in the processed table (PROCESSED in config.py) are skipped,
so running the same command again later only submits what is left or has failed."""
import glob
import os
import re
import subprocess
import sys
import time

import config
from record_processed import processed_sbs


def queued_sources():
    """返回本用户 Slurm 队列中属于源的作业名（以 UCS 开头）
    Names of this user's jobs in the Slurm queue that are sources (UCS...)"""
    while True:
        result = subprocess.run(['squeue', '-u', os.environ['USER'], '-h', '-o', '%j'], capture_output=True, text=True)
        if result.returncode == 0:
            return {name for name in result.stdout.split() if name.startswith('UCS')}
        time.sleep(60)  # Slurm 繁忙时 squeue 可能短暂失败，1 分钟后重试 (squeue can fail for a moment when Slurm is busy)


if __name__ == '__main__':  # run_pipeline.py 只导入上面的 queued_sources() (run_pipeline.py imports queued_sources() only)
    source_dirs = [os.path.abspath(d) for d in sys.argv[1:]]  # 先转为完整路径，因为下一行会切换目录 (full paths before chdir)
    os.chdir(os.path.dirname(os.path.abspath(__file__)))  # 作业在本文件夹运行（需要 process_dstools.py、config.py），日志写入 logs/ (jobs run here, logs in logs/)
    os.makedirs('logs', exist_ok=True)
    processed = processed_sbs()  # 已处理表 (the processed table)

    for source_dir in source_dirs:
        source = os.path.basename(source_dir)
        if source in queued_sources():  # 已在队列中，避免重复提交 (already queued, do not submit twice)
            print(f'{source}: already in the queue, skipped', flush=True)
            continue

        # 任务号 i = 按文件名排序的第 i 个 .checksum，与 process_decompress.sh 中 LC_ALL=C ls 的顺序相同
        # Task number i = the i-th .checksum in name order, the same order as LC_ALL=C ls in process_decompress.sh
        checksums = sorted(glob.glob(os.path.join(source_dir, 'LongObs', '*.checksum')))
        todo = []  # 不在已处理表中、也还没有 .ds 的 SB 的任务号 (task numbers of the SBs not in the processed table and without a .ds)
        for i, checksum in enumerate(checksums, 1):
            # 由文件名得到 SB 编号和 beam，SB 文件夹名如 SB55829_beam01；有些文件把 beam 写作 _B（如 _B31）。规则与 process_decompress.sh 相同
            # (SB number and beam; some files write beam as _B, e.g. _B31; same rule as process_decompress.sh)
            sb, beam = re.match(r'.*SB(\d+).*(?:beam|_B)(\d+)', os.path.basename(checksum)).groups()
            if (source, sb) not in processed and not glob.glob(os.path.join(source_dir, 'LongObs', f'SB{sb}_beam{beam}', '*.ds')):
                todo.append(str(i))
        print(f'{source}: {len(todo)} of {len(checksums)} SBs to process', flush=True)
        if not todo:
            continue

        while len(queued_sources()) >= config.N_SOURCES:  # 队列已满：每 5 分钟检查一次，等有源完成 (queue full: wait for a source to finish)
            time.sleep(300)
        # 只提交 todo 中的任务号，每个源最多同时运行 N_PARALLEL 个 SB (only the tasks in todo, at most N_PARALLEL at once)
        if subprocess.run(['sbatch', f'--array={",".join(todo)}%{config.N_PARALLEL}', f'--job-name={source}',
                           f'--cpus-per-task={config.CPUS_PER_SB}', f'--mem={config.MEM_PER_SB_GB}G',
                           f'--time={config.TIME_PER_SB}', '--output=logs/%x_%A_%a.out',
                           'process_decompress.sh', source_dir, config.SIF]).returncode:
            sys.exit(f'sbatch failed at {source}; run the same command again to continue')  # 提交失败则停止，重新运行即可接着提交
    print('All sources submitted')
