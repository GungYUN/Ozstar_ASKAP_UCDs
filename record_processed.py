"""已处理表：扫描 DATA_ROOT 下的 .ds，把表中还没有的"源 × SB"追加到 config.py 的 PROCESSED。
表有两列 source,sb，如 UCS2,80890；只按源和 SB 编号判断，不看 beam。
表中的 SB 不再下载（query_visibility.py），也不再提交处理（submit_source.py）。
运行：python record_processed.py
- run_pipeline.py 每组提交后、以及最后全部处理完时自动运行；把数据从 OzSTAR 搬走前，先手动运行一次
- 记录 ada 上原有的结果：在 ada 上把 config.py 的 DATA_ROOT 改为 /import/ada1/qhua0119/Visibility、PROCESSED 改为 ada 上的路径，
  运行一次，再把生成的行加到 OzSTAR 的表中；ada 上生成的这个文件就是 ada 处理过的 SB 名单，可以留作记录
- 想重做某个 SB：删掉表中它那一行；它的 SB 文件夹如果还在，也一并删掉
Processed table: appends every source x SB that has a .ds under DATA_ROOT and is not in PROCESSED yet
(columns source,sb, e.g. UCS2,80890; only the source and SB number count, not the beam).
SBs in the table are not downloaded or submitted again.
Usage: python record_processed.py. run_pipeline.py runs it after each group and at the end; run it by hand before moving data off OzSTAR.
For the ada results: on ada set DATA_ROOT to the ada Visibility folder and PROCESSED to a path on ada, run it, then add the rows
to the table on OzSTAR; the file made on ada is the list of SBs processed on ada and can be kept as a record.
To reprocess an SB, delete its row (and its SB folder, if it is still there)."""
import csv
import glob
import os
import re

import config


def processed_sbs():
    """读取已处理表，返回 {(源名, SB 编号), ...}；还没有表时为空
    The table as a set of (source, SB number); empty if there is no table yet"""
    if not os.path.exists(config.PROCESSED):
        return set()
    with open(config.PROCESSED) as f:
        return {(row['source'], row['sb']) for row in csv.DictReader(f)}


def ds_sbs():
    """扫描 DATA_ROOT，返回已有 .ds 的 {(源名, SB 编号), ...}；一个 SB 有多个 .ds 或多个 beam 时只算一次
    Scan DATA_ROOT for the SBs that have a .ds, as a set of (source, SB number); once, even with several .ds or beams"""
    ds_files = glob.glob(os.path.join(config.DATA_ROOT, 'UCS*', 'UCS*', 'LongObs', 'SB*_beam*', '*.ds'))
    return {re.search(r'([^/]+)/LongObs/SB(\d+)_', ds).groups() for ds in ds_files}  # .../<源>/LongObs/SB<编号>_beam<nn>/<名>.ds


def record():
    """把有 .ds、但表中还没有的源 × SB 追加到表末尾 (append each source x SB that has a .ds and is not in the table yet)"""
    new_sbs = sorted(ds_sbs() - processed_sbs())
    with open(config.PROCESSED, 'a') as f:
        if f.tell() == 0:  # 新表先写表头 (a new table starts with the header)
            f.write('source,sb\n')
        f.writelines(f'{source},{sb}\n' for source, sb in new_sbs)
    print(f'{len(new_sbs)} processed SBs added to {config.PROCESSED}', flush=True)


if __name__ == '__main__':
    record()
