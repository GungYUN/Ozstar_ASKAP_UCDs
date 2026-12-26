# 用 git 更新程序：Mac → GitHub → OzSTAR

仓库：https://github.com/GungYUN/Ozstar_ASKAP_UCDs （公开，在 OzSTAR 上下载不需要登录）

| 分支 | 用途 |
|---|---|
| `test` | 新的修改先上传到这里，在 OzSTAR 上测试 |
| `main` | 测试通过的版本 |

顺序：第 1 节（Mac 上传到 `test`）→ 第 2 节（OzSTAR 更新）→ 测试通过后，第 3 节（合并到 `main`）。
只在 Mac 上修改和提交代码；OzSTAR 上只下载，不提交。

## 1. 在 Mac 上：上传到 test

1. 进入代码文件夹，确认在 `test` 分支（第一行应为 `On branch test`），并查看改了哪些文件：
   ```bash
   cd /Users/qhua0119/Documents/Claude/Ozstar-DStools/Ozstar-Version
   git status
   ```
   如果不在 `test`，先运行 `git switch test`。

2. 查看具体修改（按 `q` 退出）：
   ```bash
   git diff
   ```

3. 选中全部修改（包括新文件），再看一遍列表，确认没有多余的文件：
   ```bash
   git add .
   git status
   ```

4. 提交，引号中写这次改了什么：
   ```bash
   git commit -m "Read the date from the MS, no waiting between groups, add check_remaining.py"
   ```

5. 上传到 GitHub 的 `test` 分支，`main` 不受影响：
   ```bash
   git push origin test
   ```

6. 记下最新提交的编号，第 2 节用来核对：
   ```bash
   git log -1 --oneline
   ```

## 2. 在 OzSTAR 上：更新

### 2.1 停止总控

登录运行 tmux 的那台 farnarkle 节点，进入会话，按 `Ctrl+C` 停止 `run_pipeline.py`：
```bash
tmux attach -t pipeline
```
已提交的 Slurm 作业会继续运行，不受影响。如果 tmux 已经不在了，跳过这一步。

### 2.2 判断代码文件夹是否由 git 管理

```bash
cd <代码文件夹>
git status
```
- 显示 `fatal: not a git repository` → 做 2.3（只需做一次）。
- 显示 `On branch ...` → 做 2.4。

### 2.3 第一次使用 git：下载到一个新文件夹

旧文件夹保留不动，还在队列中的作业仍然从旧文件夹运行。
```bash
cd /fred/oz538/qhuang
git clone -b test https://github.com/GungYUN/Ozstar_ASKAP_UCDs.git
cd Ozstar_ASKAP_UCDs
```
比较旧的和新的 `config.py`：
```bash
diff <旧代码文件夹>/config.py config.py
```
然后做 2.5。以后都在这个新文件夹中运行，更新时用 2.4。

### 2.4 以后每次更新

1. 备份 OzSTAR 上的 `config.py`（里面有当前的范围和路径）：
   ```bash
   cp config.py ../config_backup.py
   ```
2. 查看 OzSTAR 上改过哪些文件。除了 `config.py`，如果还有其他想保留的修改，也先备份：
   ```bash
   git status
   ```
3. 撤销 OzSTAR 上对代码文件的修改。**没有备份的修改会丢失**；`logs/` 和数据不受影响：
   ```bash
   git restore .
   ```
4. 切换到 `test` 并下载更新：
   ```bash
   git fetch origin
   git switch test
   git pull
   ```
5. 比较备份的和新的 `config.py`，然后做 2.5：
   ```bash
   diff ../config_backup.py config.py
   ```

### 2.5 修改 config.py，核对版本

`diff` 中 `<` 开头的是 OzSTAR 原来的值，`>` 开头的是新的值。用编辑器打开新的 `config.py`，把需要保留的值改回来：
```bash
nano config.py
```
重点检查：`UCS_START`、`UCS_END`、`SPTNUM_THRESHOLD`，以及所有路径（特别是 `SIF`）。

核对版本，编号应与第 1 节第 6 步相同：
```bash
git log -1 --oneline
```

### 2.6 测试并重新运行

1. 加载环境，查看剩余的 SB：
   ```bash
   source env.sh
   python check_remaining.py
   ```
2. 在 tmux 中运行（会话还在时，用 `tmux attach -t pipeline` 进入，不需要新建）：
   ```bash
   tmux new -s pipeline
   source env.sh
   python run_pipeline.py
   ```

## 3. 测试通过后：合并到 main

在 Mac 上运行：
```bash
cd /Users/qhua0119/Documents/Claude/Ozstar-DStools/Ozstar-Version
git switch main
git pull
git merge test
git push origin main
git switch test
```
OzSTAR 可以一直使用 `test`，不需要切换。

## 4. 常见问题

| 提示 | 原因和处理 |
|---|---|
| `Your local changes ... would be overwritten` | OzSTAR 上有修改过的文件。做 2.4 的第 1–3 步，再继续 |
| `untracked working tree files would be overwritten` | 列出的文件是以前手动上传的（如 `check_remaining.py`）。删除这些文件，再运行一次同一命令 |
| `git push` 显示 `rejected` | GitHub 上的 `test` 有 Mac 上没有的提交。先运行 `git pull`，再 `git push origin test`；不要用 `--force` |
| 新版本有问题，想退回 | 先备份 `config.py` 并运行 `git restore .`，再运行 `git switch --detach <旧的提交编号>`；编号用 `git log --oneline` 查看。恢复最新版本：`git switch test` |
