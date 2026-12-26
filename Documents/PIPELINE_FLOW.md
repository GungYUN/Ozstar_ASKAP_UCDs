# ASKAP UCD 处理流程（OzSTAR 版）— 用于生成流程图

目标：对 UltracoolSheet 星表中的超冷矮星，从 CASDA 下载 ASKAP visibility，用 DStools 生成每个 SB 的动态谱（.ds）和 Stokes I/V 图像（fits）。

## 0. 文件与角色

| 文件 | 运行位置 | 作用 |
|---|---|---|
| config.py | — | 所有可调参数（范围、路径、已处理表、下载上限、SIF、Slurm 资源、N_SOURCES、N_PARALLEL、GROUP_SIZE） |
| dstools_config.py | — | 所有 DStools 命令参数 |
| env.sh | 登录节点 | 加载 Python 环境 |
| query_catalogue.py | 有网络的节点 | 查询观测表 → UCDs_observations.csv |
| query_visibility.py | 有网络的节点（tmux），或被 run_pipeline.py 导入 | 下载 .ms.tar 和 .checksum |
| submit_source.py | farnarkle 登录节点（tmux），或被 run_pipeline.py 调用 | 逐个源提交 Slurm 数组作业，控制队列 |
| run_pipeline.py | farnarkle 登录节点（tmux） | 第三步总控：按组自动交替下载和处理 |
| check_remaining.py | farnarkle 登录节点 | 只读：统计范围内还没有处理的源和 SB |
| record_processed.py | 登录节点（被 run_pipeline.py 每组调用一次），也在 ada 上运行一次 | 扫描 .ds，把已处理的"源 × SB"追加到已处理表 PROCESSED |
| process_decompress.sh | Slurm 计算节点 | 一个任务 = 一个 SB：MD5 校验、解压、进入 SIF |
| process_dstools.py | 计算节点，SIF 内 | DStools 四步处理 |

整体顺序：query_catalogue.py → query_visibility.py → submit_source.py → (Slurm) process_decompress.sh → process_dstools.py。
run_pipeline.py 按组自动重复"下载 → 提交 → 记入已处理表"，组与组之间不等待处理完（第 6、7 节）；也可以手动分别运行 query_visibility.py 和 submit_source.py。
下载和提交都跳过已处理表中的 SB（第 7 节）。

## 1. query_catalogue.py：建立观测表

1. 读取星表 CATALOGUE，保留 sptnumabs_formula ≥ SPTNUM_THRESHOLD 的源（NaN 排除）。
2. 对每个源调用 query_source(ra, dec)（失败重试最多 5 次，间隔 30 s）：
   1. CASDA TAP 查询：visibility、t_exptime > 500、obs_id LIKE 'ASKAP-%'、源在 1° 圆内，TOP 2000。
   2. 只保留 quality_level 为 GOOD 或 UNCERTAIN。
   3. 去掉 SB < 10000 以及 SB65478。
   4. 去掉大于 MAX_FILE_GB 的文件。
   5. 只保留源在主波束半功率半径内的行：半径 = 0.6° × 1.4 GHz / 中心频率。
   6. 每个 SB 只保留离源最近的 beam。
3. 给每行加上 UCS、UCS_name、batch（UCS{(UCS-1)//50*50+1}-{+49}）。
4. 输出 OBSERVATIONS（UCDs_observations.csv），并打印每个 batch 的预计下载量；查询失败的源列出，需重跑。

## 2. query_visibility.py：下载

1. 登录 CASDA（keyring 保存密码）；登录失败则退出。被 run_pipeline.py 导入时，在导入时登录一次。
2. download(start, end)：读取一次已处理表；选出 start ≤ UCS ≤ end 且通过光谱型条件的源。单独运行时 start–end 为 config.py 的 UCS_START–UCS_END；run_pipeline.py 每组调用一次。
3. 对每个源（失败重试最多 5 次）：
   1. 决定文件夹：DATA_ROOT/UCS{(UCS-1)//50*50+1}-{+49}/<源名>/LongObs/。
   2. query_source() 得到该源的 SB 列表。无数据 → 跳过该源。
   3. 已处理表中的 SB、LongObs 下已有 SB*_beam* 文件夹的 SB 视为已下载，去掉。
   4. 去掉尚未公开的数据。还有要下载的 → 建立 LongObs 文件夹（没有要下载的就不建）。
   5. 每 20 个文件 stage 一次；把链接中的 '+' 改回 %2B（修复 403）。
   6. 逐对下载：先下载数据文件；成功才下载对应 .checksum；数据失败则删除残留文件、记录到 failed_downloads.txt（位置由 config.py 的 FAILED_LOG 设置），继续下一个。
   7. 累加本次运行的下载量。
4. 本次运行（一次 download 调用）累计下载量 ≥ MAX_DOWNLOAD_TB → 停止，返回"达到上限"（单独运行时提示处理后再运行；run_pipeline.py 会在处理完后自动下载本组剩下的）。否则继续下一个源。
5. 再次运行时，已下载或已处理的 SB 自动跳过（续传）。

下载完成后的数据状态：每个 SB 在 LongObs/ 下有 <name>.ms.tar 和 <name>.ms.tar.checksum。

## 3. submit_source.py：逐个源提交（排队补位）

输入：多个源文件夹，例如 Visibility/UCS*/UCS*（shell 展开）。开始时读取一次已处理表。

对每个源文件夹，按顺序：
1. 判断 1：该源名是否已在本用户 squeue 中（只计作业名以 UCS 开头的）？
   - 是 → 打印 "already in the queue, skipped"，下一个源。
2. 列出 LongObs/*.checksum，按字节顺序排序，编号 1..N。
3. 对每个编号 i：由文件名得到 SB 编号和 SB 文件夹名（SB<id>_beam<nn>）；该 SB 不在已处理表中、且文件夹里没有 .ds → 加入 todo。
4. 打印 "<源>: k of N SBs to process"。
5. 判断 2：todo 为空？
   - 是 → 下一个源。
6. 判断 3：队列中的源数 ≥ N_SOURCES？
   - 是 → 等待 5 分钟，再判断（循环）。
   - squeue 失败 → 等 1 分钟重试。
7. sbatch：--array=<todo 列表>%N_PARALLEL，作业名=源名，CPU/内存/时间来自 config.py，日志 logs/<源>_<作业号>_<任务号>.out，运行 process_decompress.sh <源文件夹> <SIF>。
8. 判断 4：sbatch 是否失败？
   - 是 → 打印停在哪个源，程序退出（重新运行同一命令可继续）。
   - 否 → 下一个源。
9. 全部源处理完 → 打印 "All sources submitted"。

全部作业完成后再运行同一命令：只重新提交失败（没有 .ds）的 SB。

## 4. process_decompress.sh：一个 Slurm 数组任务 = 一个 SB

1. 由任务号 SLURM_ARRAY_TASK_ID 取 LC_ALL=C 排序后的第 i 个 .checksum（与 submit_source.py 顺序一致）。
2. 得到 tar 文件名和 SB 文件夹名 SB<id>_beam<nn>。
3. 判断：tar 是否还在（尚未解压）？
   - 是 → MD5 与 .checksum 比较：
     - 不一致 → 打印错误，任务失败退出。
     - 一致 → 解压到 SB 文件夹，删除 tar（.checksum 保留）。失败则退出。
   - 否 → 已解压，直接下一步。
4. module load apptainer，在 SIF 中运行 python process_dstools.py <SB 文件夹>。

## 5. process_dstools.py：DStools 处理（SIF 内）

1. 判断：SB 文件夹里已有 .ds？
   - 是 → 打印 skipped，正常退出。
2. 删除 SB 文件夹里的 *dstools-temp*（上次 extract-ds 被中断时留下的临时 MS，否则它会拒绝再次运行）。
3. 计算观测时刻的源位置：
   - 观测时刻 = 原始 MS 的 TIME 列第一个值 / 86400（秒换算为天，即 MJD）。不读观测表。
   - 年数 = (MJD − 51545) / 365.25。
   - RA = RA_J2000 + pmra × 年数 / 3600000 / cos(Dec)；Dec = Dec_J2000 + pmdec × 年数 / 3600000（自行缺失按 0）。
4. 步骤 1 — 建模。判断：wsclean_model/wsclean-MFS-I-model.fits 已存在？
   - 是 → 跳过步骤 1。
   - 否 →
     1. dstools-askap-preprocess（失败只警告，继续；已修正过的 MS 会"失败"）。
     2. dstools-create-model（失败 → 任务失败退出）。
     3. 删除已有的 .subtracted.ms（旧结果已过时）。
5. 步骤 2 — 插入并减去模型。判断：.subtracted.ms 已存在？
   - 是 → 跳过步骤 2。
   - 否 →
     1. dstools-insert-model -p <RA> <Dec>（失败 → 退出）。
     2. dstools-subtract-model --split-ms，生成 .subtracted.ms（失败 → 退出）。
6. 步骤 3 — 提取动态谱：dstools-extract-ds -p <RA> <Dec> <.subtracted.ms> <SB文件夹>.ds。
   - 失败或 .ds 未生成 → 任务失败退出。
7. 步骤 4 — 清理：删除原始 .ms 和 .subtracted.ms；wsclean_model 中只保留 wsclean-MFS-I-image.fits 和 wsclean-MFS-V-image.fits。
8. 打印 "<SB>: done"，正常退出。

最终每个 SB 文件夹保留：SB<id>_beam<nn>.ds、wsclean_model/wsclean-MFS-I-image.fits、wsclean_model/wsclean-MFS-V-image.fits。

## 6. run_pipeline.py：下载-处理自动循环（第三步）

运行：farnarkle 登录节点的 tmux 中 python run_pipeline.py，只运行一个实例。启动时导入 query_visibility.py（登录 CASDA、读取星表）。

对每一组（从 UCS_START 起每 GROUP_SIZE 个编号，最后一组截到 UCS_END；分组与 UCS1-50 等存放文件夹无关）：
1. 打印组名和时间。
2. 判断：本组还有源在 Slurm 队列中（重启后，或从第 5 步回来时可能出现）？
   - 是 → 每 5 分钟检查一次，等它们全部离开队列（否则新下载的 .checksum 会改变排序，使任务号错位）。
3. 下载：download(start, end)。
4. 提交：本组中有数据文件夹的源（DATA_ROOT/UCS<a>-<a+49>/UCS<n>）→ 运行 submit_source.py <这些文件夹>。
   - 失败（sbatch 出错，如 Slurm 维护）→ 打印提示，5 分钟后对本组重试；成功之前不下载下一组。
5. 判断：第 3 步是否因达到 MAX_DOWNLOAD_TB 而停止？
   - 是 → 回到第 2 步，等已下载的部分处理完，再下载本组剩下的。
   - 否 → 第 6 步。
6. 记录：record()（第 7 节），把目前已生成的 .ds 记入已处理表，然后直接进入下一组，不等本组处理完。

全部组提交后 → 等范围内的源全部离开队列 → 再 record() 一次 → 打印 "All groups done"。失败的 SB 不自动重试。

磁盘上最多同时有：上一组最后至多 N_SOURCES 个源的未处理数据 + 新一组的数据（submit_source.py 在队列满时会等待，所以不会继续积压）。

## 7. record_processed.py：已处理表

已处理表 PROCESSED（processed_SBs.csv，放在 Visibility 外面）记录哪些"源 × SB"已经处理完。
两列 source,sb，如 UCS2,80890。只按源和 SB 编号判断，不看 beam。

1. 读取已处理表（还没有表时为空）。
2. 扫描 DATA_ROOT/UCS*/UCS*/LongObs/SB*_beam*/*.ds。
3. 对每个 .ds：由路径得到源名和 SB 编号。判断：表中已有？
   - 是 → 跳过。
   - 否 → 追加一行（新表先写表头）。
4. 打印新增的行数。表只追加，不删除。

运行时机：
- run_pipeline.py 每组提交后、以及最后全部处理完时自动运行。
- 把数据从 OzSTAR 搬到 ada 前，先手动运行一次（python record_processed.py）；只搬已处理完的组。
- ada 原有的结果：在 ada 上把 config.py 的 DATA_ROOT 改为 ada 的 Visibility、PROCESSED 改为 ada 上的路径，运行一次，再把生成的行加到 OzSTAR 的表中。ada 上生成的这个文件就是 ada 处理过的 SB 名单，可以留作记录。

使用：query_visibility.py 不下载表中的 SB；submit_source.py 不提交表中的 SB；process_dstools.py 不读这张表。

检查剩余：check_remaining.py（只读，不登录 CASDA，随时可以运行）。
剩余 = 观测表中 UCS_START–UCS_END 范围内、通过光谱型条件、已公开的 SB − 已处理表中的 SB − 已有 .ds 的 SB。
打印每个还有剩余的源及其 SB 编号、总数、当前在队列中的源、观测表的生成时间。
观测表生成之后才公开的 SB 不会算入；要包括它们，先重新运行 query_catalogue.py。

## 8. 续跑与失败处理（流程图中的回路）

- 下载中断或达到 2 TB 上限 → 重新运行 query_visibility.py，已下载的 SB 跳过（run_pipeline.py 中自动进行）。
- 个别文件、个别源下载失败 → 记录到 failed_downloads.txt 后跳过；之后再运行下载时补下。
- SB 处理失败（没有 .ds）→ 作业全部结束后重新运行 submit_source.py，只提交这些 SB；process_dstools.py 从缺少输出的那一步继续。
  失败的 SB 不会记入已处理表；如果它的数据已经搬走，再次运行这一段时会重新下载、处理。
- 重做某个 SB → 删掉已处理表中它那一行；它的 SB 文件夹如果还在 OzSTAR 上，也一并删掉（否则仍视为已下载，.ds 也会被重新记入）。
- 已在队列中的源、已完成的 SB 都会被跳过，所以重复运行同一命令是安全的。
- 登录节点重启会中断 run_pipeline.py，但不影响已提交的作业。运行 check_remaining.py 查看还剩多少。
- run_pipeline.py 中断 → 重新运行同一命令：从第一组开始，已完成的组很快走过（每个源查询一次 CASDA），前面各组失败的 SB 会再提交一次；范围很长时可先把 UCS_START 改为当前组的起点。
- CASDA 登录失败（密码错误，或登录时网络、服务器故障）→ run_pipeline.py 退出，需手动重新运行。

## 9. 并行结构（层级）

- 一次 run_pipeline.py 运行 → 多个组，依次下载和提交；下载新一组时，上一组最后的源可以仍在处理。
- 一次 submit_source.py 运行 → 多个源（队列中同时最多 N_SOURCES 个）。
- 一个源 → 一个 Slurm 数组作业（同时最多 N_PARALLEL 个 SB 任务）。
- 一个 SB → 一个数组任务：process_decompress.sh → process_dstools.py（四步依次执行）。
- 同时运行的 SB 最多 N_SOURCES × N_PARALLEL 个；每个 SB 的核数、内存、时间为 config.py 的 CPUS_PER_SB、MEM_PER_SB_GB、TIME_PER_SB。
