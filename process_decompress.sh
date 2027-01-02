#!/bin/bash
# 一个 Slurm 数组任务 = 一个源的一个 SB。由 submit_source.py 按 config.py 的资源设置提交，不要直接 sbatch 本文件。
# One Slurm array task = one SB of one source. Submitted by submit_source.py with the resources set in config.py; do not sbatch this file directly.
# 参数 / arguments: $1 = 源文件夹 (source folder), $2 = SIF
# 流程：校验 MD5，把 .ms.tar 解压到 LongObs/SB<id>_beam<nn>/，在 SIF 中运行 process_dstools.py，成功后才删除 .ms.tar。
# 失败或中断后再次提交时，总是删掉旧的 SB 文件夹、从 .ms.tar 重新开始，不会接着用已改动过的 MS。
# Checks the MD5, unpacks the .ms.tar into LongObs/SB<id>_beam<nn>/, runs process_dstools.py inside the SIF, and deletes the .ms.tar only after success.
# When a failed or interrupted SB is submitted again, its old folder is deleted and it starts again from the .ms.tar, never from an MS that was already changed.

md5_length=32  # .checksum 中 MD5 的长度 (length of the MD5 in the .checksum)

# 任务号 i = 按文件名排序的第 i 个 .checksum（处理后 .checksum 保留，所以编号不会变）。
# LC_ALL=C 按字节排序，与 submit_source.py 中挑选任务号时用的 sorted() 顺序相同。
# Task number i = the i-th .checksum in name order (kept after processing, so numbers never shift);
# LC_ALL=C sorts byte by byte, the same order as sorted() in submit_source.py.
checksum=$(LC_ALL=C ls "$1"/LongObs/*.checksum | sed -n "${SLURM_ARRAY_TASK_ID}p")
tar_file=${checksum%.checksum}
sb_dir="$1/LongObs/$(basename "$tar_file" | sed -E 's/.*SB([0-9]+).*(beam|_B)([0-9]+).*/SB\1_beam\3/')"  # 如 SB55829_beam01；beam 写作 _B 时也可 (e.g. SB55829_beam01; also when beam is written _B)
echo "Task $SLURM_ARRAY_TASK_ID: $(basename "$tar_file")"

# 已有 .ds 说明已处理完成 (a .ds means this SB is already processed)
if ls "$sb_dir"/*.ds > /dev/null 2>&1; then
    echo ".ds already exists, skipped"
    exit
fi

if [ ! -f "$tar_file" ]; then
    echo "No .ms.tar, stopped. Delete the SB folder (if any) and download again: $sb_dir"
    exit 1
fi
if [ "$(md5sum < "$tar_file" | head -c $md5_length)" != "$(head -c $md5_length "$checksum")" ]; then
    echo "MD5 does not match the .checksum, stopped: $tar_file"
    exit 1
fi

# 从头开始：删掉上次留下的文件夹，重新解压 (start fresh: delete the folder of an earlier run and unpack again)
rm -rf "$sb_dir" && mkdir "$sb_dir" && tar -xf "$tar_file" -C "$sb_dir" || exit 1

module load apptainer
apptainer exec --cleanenv -B /fred "$2" python -u process_dstools.py "$sb_dir" && rm "$tar_file"
