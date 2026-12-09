# 第三步：下载-处理自动循环 — 改动方案（已与用户确认）

原则：保持最简单的结构，不加调度框架；计算仍交给 Slurm；总控在 farnarkle 的 tmux 中运行，只运行一个实例。
程序输出全部英文；除 config.py、dstools_config.py 外，注释以中文为主、英文为辅。

## 1. config.py

- 新增 `GROUP_SIZE = 50`：总控每轮处理的 UCS 编号个数（经光谱型筛选后实际源数可能更少）。
- 注释说明：分组与存放文件夹（UCS1-50、UCS51-100…）相互独立，一组可以跨两个文件夹。

## 2. query_visibility.py

1. 命令行可选传入起止编号：`python query_visibility.py 2001 2050`；不传时仍用 config.py 的 UCS_START / UCS_END，单独运行与现在完全一样。
2. 退出码约定：
   - 0：范围内全部源遍历完毕；
   - 2：本次运行下载量达到 MAX_DOWNLOAD_TB 而停止（这一组还没下完）；
   - 1：致命错误（如 CASDA 登录失败）。
3. 个别文件、个别源的失败保持现在的做法：记录到 failed_downloads.txt 后跳过，不影响退出码。
4. 其余逻辑（按源 UCS 编号决定文件夹、跳过已下载 SB、403 修复、checksum 配对）不变。

## 3. submit_source.py

- 把主体（从 `source_dirs = ...` 到结尾）放进 `if __name__ == '__main__':`，这样 run_pipeline.py 可以 `from submit_source import queued_sources` 复用该函数。
- 单独运行时行为不变；不加 `--wait` 之类的新选项。

## 4. run_pipeline.py（新文件）

用法：`python run_pipeline.py`（farnarkle，tmux 中），范围用 config.py 的 UCS_START–UCS_END。

逻辑：
```
for 每一组 start..end（从 UCS_START 起每 GROUP_SIZE 个编号，最后一组截到 UCS_END）:
    group = {'UCS<n>' for n in start..end}
    while True:
        等待：queued_sources() & group 非空时每 5 分钟检查一次   # 重启时的残留作业
        code = 运行 query_visibility.py start end 的退出码
        code == 1 → 打印错误，总控退出
        提交：对本组中有数据文件夹的源，按 (UCS-1)//50*50+1 计算路径
              DATA_ROOT/UCS<a>-<a+49>/UCS<n>，把存在的路径传给 submit_source.py
        等待：queued_sources() & group 为空                    # 等最后几个源跑完
        code == 0 → break，进入下一组
        code == 2 → 回到 while 开头，继续下载同一组剩下的
打印 "All groups done"
```

要点：
- 两处等待用同一段代码（建议写成一个小函数 `wait_for(group)`）。
- 第一处等待保证：同一组还有作业在队列中时不下载新文件（否则新 .checksum 会改变排序，使任务号错位）。
- 下载和提交都通过 subprocess 调用现有程序，不复制它们的代码。

## 不做的内容（用户决定）

- 不检查/不自动重试失败的 SB（以后手动处理）。
- 不加 .done 标记，不加 `submit_source.py --wait`。
- 2 TB 实际磁盘占用会略多于阈值，不做处理。
- 建议先在 OzSTAR 上跑通现有批量提交，再加此循环。
