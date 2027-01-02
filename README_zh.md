# ASKAP 超冷矮星 DStools 处理流程（OzSTAR）

[English](README.md) | **中文**

对 UltracoolSheet 星表中的超冷矮星（UCD），从 CASDA 下载 ASKAP visibility，用 DStools 为每个 SB 生成动态谱（`.ds`）和 Stokes I/V 图像。处理以 Slurm 作业的形式在 OzSTAR 上运行。

## 文件

| 文件 | 作用 |
|---|---|
| `config.py` | 所有设置：源的范围、路径、下载上限、SIF、Slurm 资源、队列大小 |
| `dstools_config.py` | 各个 DStools 命令的参数 |
| `env.sh` | 在 OzSTAR 上加载 Python 环境 |
| `query_catalogue.py` | 在 CASDA 查询星表中所有源的 visibility，保存观测表（`OBSERVATIONS`） |
| `query_visibility.py` | 下载 `UCS_START`–`UCS_END` 范围内源的 `.ms.tar` 及对应的 `.checksum` |
| `submit_source.py` | 把每个源作为一个 Slurm 数组作业提交（每个 SB 一个任务），队列中同时最多 `N_SOURCES` 个源 |
| `process_decompress.sh` | 一个 Slurm 任务：校验 MD5、解压一个 SB，在 SIF 中运行 `process_dstools.py`，成功后删除 `.ms.tar` |
| `process_dstools.py` | 用 DStools 处理一个 SB：建立并减去天空模型，提取动态谱，清理中间文件 |
| `record_processed.py` | 把所有已有 `.ds` 的 SB 记入已处理表（`PROCESSED`）；表中的 SB 不再下载、不再处理 |
| `run_pipeline.py` | 按组自动运行全部流程：下载、提交、记录 |
| `check_remaining.py` | 统计 `UCS_START`–`UCS_END` 范围内还没有处理的源和 SB（只读） |
| `Documents/` | 每个程序的详细流程（`PIPELINE_FLOW.md`） |

## 运行步骤

1. **准备（只需一次）**：把文件拷到 OzSTAR 上的一个文件夹。在 `config.py` 中设置各个路径（星表、数据、表格、SIF）、`CASDA_USER` 和源的范围；在 `env.sh` 中设置 Python venv 的路径。venv 需要安装 numpy、pandas、astropy、astroquery、keyring 和 keyrings.alt。

2. **加载环境**（每次新开终端都要运行）：
   ```bash
   cd <代码文件夹>
   source env.sh
   ```

3. **建立观测表**（运行一次；CASDA 有新数据时再运行）。`check_remaining.py` 用这张表统计剩余的 SB。每次运行都会重写整张表，只包含满足 `SPTNUM_THRESHOLD` 的源。
   ```bash
   python query_catalogue.py
   ```

4. **运行流程**：在 farnarkle 的 tmux 中运行（Slurm 作业只能从 farnarkle 提交）：
   ```bash
   tmux new -s pipeline
   python run_pipeline.py
   ```
   - 源的范围按 `GROUP_SIZE` 个 UCS 编号分组。每组下载并提交后，直接下载下一组，不等作业处理完。
   - 第一次运行时会询问 CASDA 密码，keyring 会把它保存下来。
   - 要回到会话，先登录同一台 farnarkle 节点，再运行 `tmux attach -t pipeline`。

5. **检查和续跑**：登录节点重启会中断 `run_pipeline.py`，但已提交的作业会继续运行。查看还剩多少：
   ```bash
   python check_remaining.py
   ```
   如果还有剩余，重新运行 `python run_pipeline.py` 即可。已下载的 SB、已处理的 SB、已在队列中的源都会跳过。范围很长时，可以先把 `UCS_START` 改为停下时所在组的起点。

**手动分步运行（代替第 4 步）：**
```bash
python query_visibility.py                              # 下载 UCS_START–UCS_END
python submit_source.py <DATA_ROOT>/UCS2001-2050/UCS*   # 提交这些源
python record_processed.py                              # 记录已处理完的 SB
```
作业全部结束后，再运行同一条 `submit_source.py` 命令，只会提交失败的 SB，每个都从 `.ms.tar` 重新开始。

## 结果

每个 SB 文件夹保留动态谱和 Stokes I、V 图像：
```
DATA_ROOT/UCS2001-2050/UCS2030/LongObs/SB55829_beam01/
├── SB55829_beam01.ds
└── wsclean_model/
    ├── wsclean-MFS-I-image.fits
    └── wsclean-MFS-V-image.fits
```
Slurm 日志在代码文件夹的 `logs/` 中。

## 注意

- 把数据从 OzSTAR 搬走前，先运行 `python record_processed.py`，这样搬走的 SB 不会被重新下载。
- 想重做某个 SB：删掉已处理表中它那一行；它的 SB 文件夹如果还在，也一并删掉。
- 记录在其他机器上处理的结果：在那台机器上把 `DATA_ROOT` 和 `PROCESSED` 改为那里的路径，运行 `record_processed.py`，再把生成的行（不含表头）追加到 OzSTAR 上的表中。
