#!/bin/bash
# 一个 Slurm 数组任务 = 一个源的一个 SB。由 submit_source.py 按 config.py 的资源设置提交，不要直接 sbatch 本文件。
# One Slurm array task = one SB of one source. Submitted by submit_source.py with the resources set in config.py; do not sbatch this file directly.
# 参数 / arguments: $1 = 源文件夹 (source folder), $2 = SIF
# 流程：校验 MD5，把 .ms.tar 解压到 LongObs/SB<id>_beam<nn>/，然后在 SIF 中运行 process_dstools.py。
# Checks the MD5, unpacks the .ms.tar into LongObs/SB<id>_beam<nn>/, then runs process_dstools.py inside the SIF.

# 任务号 i = 按文件名排序的第 i 个 .checksum（解压后 .checksum 保留，所以编号不会变）。
# LC_ALL=C 按字节排序，与 submit_source.py 中挑选任务号时用的 sorted() 顺序相同。
# Task number i = the i-th .checksum in name order (kept after unpacking, so numbers never shift);
# LC_ALL=C sorts byte by byte, the same order as sorted() in submit_source.py.
checksum=$(LC_ALL=C ls "$1"/LongObs/*.checksum | sed -n "${SLURM_ARRAY_TASK_ID}p")
tar_file=${checksum%.checksum}
sb_dir="$1/LongObs/$(basename "$tar_file" | sed -E 's/.*SB([0-9]+).*(beam|_B)([0-9]+).*/SB\1_beam\3/')"  # 如 SB55829_beam01；beam 写作 _B 时也可 (e.g. SB55829_beam01; also when beam is written _B)
echo "Task $SLURM_ARRAY_TASK_ID: $(basename "$tar_file")"

# tar 还在说明尚未解压：校验 MD5 后解压并删除 tar (tar still there: check MD5, unpack, delete the tar)
if [ -f "$tar_file" ]; then
    if [ "$(md5sum < "$tar_file" | cut -c1-32)" != "$(head -c 32 "$checksum")" ]; then
        echo "MD5 does not match the .checksum, skipped: $tar_file"
        exit 1
    fi
    mkdir -p "$sb_dir" && tar -xf "$tar_file" -C "$sb_dir" && rm "$tar_file" || exit 1
fi

module load apptainer
apptainer exec --cleanenv -B /fred "$2" python -u process_dstools.py "$sb_dir"
