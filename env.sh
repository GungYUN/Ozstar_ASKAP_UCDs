# 加载本流程的 Python 环境，用法：source env.sh
# Load the Python environment for this pipeline. Usage: source env.sh
module load gcc/13.3.0 python/3.12.3
source /fred/oz538/qhuang/DStools_Auto_Processing/venv/bin/activate
# 作业记在 oz538 项目上（sbatch 读取此变量，等同 --account=oz538）
# Charge jobs to the oz538 project (sbatch reads this, same as --account=oz538)
export SBATCH_ACCOUNT=oz538
