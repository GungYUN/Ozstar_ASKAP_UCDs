"""下载 config.py 中 UCS_START–UCS_END 范围内源的 visibility（.ms.tar 及对应的 .checksum）。
运行：python query_visibility.py（第一次运行时输入 CASDA 密码，之后由 keyring 保存）
- 范围可任意设置；每个源按自己的 UCS 编号保存到 DATA_ROOT/UCS1-50、UCS51-100 等文件夹的 {源名}/LongObs/
- 本次运行的总下载量达到 MAX_DOWNLOAD_TB 后停止
- LongObs 下已有 SB*_beam* 目录的 SB、已处理表（config.py 的 PROCESSED）中的 SB 都视为已下载，不再下载
- run_pipeline.py 导入本文件（导入时登录 CASDA），按组调用 download(start, end)
Download the visibilities (.ms.tar + .checksum) of sources in UCS_START-UCS_END (any range); each source is saved
in its 50-source folder by its UCS number; stops when this run has downloaded MAX_DOWNLOAD_TB; an SB with an SB*_beam* folder in LongObs
or in the processed table (PROCESSED in config.py) counts as downloaded.
run_pipeline.py imports this file (which logs in to CASDA) and calls download(start, end) for each group."""
import os
import re
import sys
import time
from urllib.parse import unquote, urlparse

import numpy as np
import pandas as pd
import keyring
from keyrings.alt.file import PlaintextKeyring
from astroquery.casda import Casda

import config
from query_catalogue import query_source
from record_processed import processed_sbs

keyring.set_keyring(PlaintextKeyring())
casda = Casda()
casda.login(username=config.CASDA_USER, store_password=True)  # login() 不返回结果，需用 authenticated() 检查 (login() returns None; check authenticated())
if not casda.authenticated():
    sys.exit('CASDA login failed: check the username and password')

total_downloaded = 0


def _url_basename(url):
    """从url中提取真实的文件名(不含查询参数)，用于data文件和checksum文件的配对。
    Real file name in a URL (no query string), used to pair data and checksum files."""
    return unquote(os.path.basename(urlparse(url).path))


def _pair_data_and_checksum_urls(url_list):
    """
    把url_list按文件名配对成 {数据文件名: {'data': url或None, 'checksum': url或None}}。
    checksum文件的url文件名固定是 "<数据文件名>.checksum"，据此配对。
    Pair URLs by file name: the checksum file is always "<data file>.checksum".
    """
    pairs = {}
    for url in url_list:
        fname = _url_basename(url)
        if fname.endswith('.checksum'):
            base_name = fname[: -len('.checksum')]
            pairs.setdefault(base_name, {})['checksum'] = url
        else:
            pairs.setdefault(fname, {})['data'] = url
    return pairs


def download_urls_safely(url_list, savedir, source_name):
    """
    逐个下载url_list中的文件，data文件与checksum文件按文件名配对处理：

    - 只有当data文件下载成功，才会去下载它对应的checksum文件；
      如果data文件失败(如403权限问题)，直接跳过对应checksum的下载。
    - 若data文件下载过程中抛异常中断(403、网络中断等)，会立刻检查本地
      是否留下了不完整的残留文件，如果有就直接删除。
    - 单个文件失败只记录并跳过，不会中断其余文件的下载。
    Download data/checksum pairs one by one; a checksum only after its data file succeeded;
    a failed file is logged, its partial file removed, and the rest continue.

    Returns:
    --------
    success_urls : 成功下载的url列表(含成功下载的checksum)
    failed_urls  : [(url, error_message), ...] 下载失败的url及对应错误信息
    """
    global total_downloaded
    success_urls = []
    failed_urls = []

    pairs = _pair_data_and_checksum_urls(url_list)

    for base_name, entry in pairs.items():
        data_url = entry.get('data')
        checksum_url = entry.get('checksum')
        data_ok = False

        if data_url:
            try:
                single_filelist = casda.download_files([data_url], savedir=savedir)
                for f in single_filelist:
                    if os.path.exists(f):
                        total_downloaded += os.path.getsize(f)
                success_urls.append(data_url)
                data_ok = True
                print(f"    OK: {data_url}")
            except Exception as e:
                print(f"    WARNING: download failed, file skipped: {data_url}")
                print(f"       Error: {e}")
                failed_urls.append((data_url, str(e)))
                with open('failed_downloads.txt', 'a') as f_log:
                    f_log.write(f"{source_name} | {data_url} | {e}\n")

                # 清理可能因下载中断而留下的不完整残留文件 (remove a partial file left by a failed download)
                partial_path = os.path.join(savedir, base_name)
                if os.path.exists(partial_path):
                    try:
                        os.remove(partial_path)
                        print(f"       Removed the incomplete file: {partial_path}")
                    except Exception as cleanup_err:
                        print(f"       Could not remove the incomplete file: {cleanup_err}")
        else:
            if checksum_url:
                print(f"    WARNING: {base_name}: checksum URL without a data file URL, skipped")

        # 只有data文件确认下载成功后，才下载对应的checksum (checksum only after the data file succeeded)
        if checksum_url:
            if data_ok:
                try:
                    casda.download_files([checksum_url], savedir=savedir)
                    success_urls.append(checksum_url)
                    print(f"    OK: {checksum_url}")
                except Exception as e:
                    # 缺少checksum的tar在第二部分解压时会被跳过，重新运行本程序即可补下 (a tar without checksum is skipped in Part 2; rerun to fetch it)
                    print(f"    WARNING: checksum download failed (data file was downloaded): {checksum_url} ({e})")
                    failed_urls.append((checksum_url, str(e)))
            else:
                print(f"    SKIPPED: checksum not downloaded (data file failed): {checksum_url}")

    return success_urls, failed_urls


ultracool_df = pd.read_csv(config.CATALOGUE)
RA = ultracool_df['ra_j2000_formula']
Dec = ultracool_df['dec_j2000_formula']
Name = ultracool_df['UCS_name']
UCS_id = ultracool_df['UCS']
SpTNum = ultracool_df['sptnumabs_formula']

max_retries = 5
retry_delay = 30


def source_folder(ucs):
    """源的数据文件夹：按 UCS 编号放入固定的 50 个一组的文件夹，与 query_catalogue.py 的 batch 相同，如 DATA_ROOT/UCS2001-2050/UCS2030
    Data folder of a source: its fixed 50-number folder by UCS number, the same batch as in query_catalogue.py"""
    first = (int(ucs) - 1) // 50 * 50 + 1
    return os.path.join(config.DATA_ROOT, f'UCS{first}-{first + 49}', f'UCS{ucs}')


def download(start, end):
    """下载 UCS 编号 start–end 范围内的源；本次下载量达到 MAX_DOWNLOAD_TB 而停止时返回 True
    Download the sources with UCS numbers start-end; returns True if it stopped at MAX_DOWNLOAD_TB"""
    global total_downloaded
    total_downloaded = 0
    limit = config.MAX_DOWNLOAD_TB * 1024**4
    processed = processed_sbs()  # 已处理表 (the processed table)
    in_range = ultracool_df.index[(UCS_id >= start) & (UCS_id <= end)]
    qualified = [i for i in in_range if SpTNum[i] >= config.SPTNUM_THRESHOLD]  # NaN 自动排除 (NaN is excluded)
    print(f"UCS{start}-{end}: "
          f"{len(qualified)}/{len(in_range)} sources with sptnumabs_formula >= {config.SPTNUM_THRESHOLD}")

    for n, i in enumerate(qualified, 1):
        print(f"\n[{n}/{len(qualified)}] {Name[i]}: sptnumabs_formula = {SpTNum[i]}")
        for attempt in range(max_retries):
            try:
                data = query_source(RA[i], Dec[i])
                if len(data) == 0:
                    print(f"Skipped {Name[i]}: no matching data")
                    break

                casda_filepath = os.path.join(source_folder(UCS_id[i]), 'LongObs')

                # 已处理表中的 SB、LongObs 下已有 SB*_beam* 目录的 SB 都视为已下载
                # (an SB in the processed table or with an SB*_beam* folder counts as downloaded)
                downloaded = {sb for source, sb in processed if source == Name[i]}
                if os.path.isdir(casda_filepath):
                    for folder in os.listdir(casda_filepath):
                        match = re.search(r'SB(\d+)_beam\d+', folder)
                        if match and os.path.isdir(os.path.join(casda_filepath, folder)):
                            downloaded.add(match.group(1))
                print('Downloaded or processed SBs:', sorted(downloaded))
                data = data[~np.isin(data['obs_id'], [f'ASKAP-{sb}' for sb in downloaded])]
                public_data = Casda.filter_out_unreleased(data)
                print('To download:', ' '.join(public_data['obs_id']))
                if len(public_data):
                    os.makedirs(casda_filepath, exist_ok=True)  # 有文件要下载时才建文件夹 (create the folder only when there is something to download)

                # 每 20 个文件 stage 一次再逐个下载；单个文件失败只记录并跳过 (stage 20 files at a time, then download one by one; a failed file is skipped)
                all_success_urls, all_failed_urls = [], []
                for row_start in range(0, len(public_data), 20):
                    try:
                        # astroquery 会对 CASDA 返回的签名链接做 unquote，把文件名中的 %2B 变成 '+'，
                        # 服务器把 '+' 当作空格导致 403 Forbidden，这里改回 %2B
                        # astroquery unquotes the signed URLs, turning %2B into '+', which the server reads as a space (403)
                        url_list = [url.replace('+', '%2B') for url in casda.stage_data(public_data[row_start: row_start + 20])]
                    except Exception as e:
                        print(f"    WARNING: stage_data failed for group {row_start // 20 + 1}, group skipped: {e}")
                        continue
                    success_urls, failed_urls = download_urls_safely(url_list, casda_filepath, Name[i])
                    all_success_urls.extend(success_urls)
                    all_failed_urls.extend(failed_urls)

                print(f"Downloaded in this run: {total_downloaded / 1024**4:.2f} TB")
                print(f"This source: {len(all_success_urls)} files downloaded, {len(all_failed_urls)} failed")
                break

            except Exception as e:
                print(f"Download failed: {e}")
                if attempt < max_retries - 1:
                    print(f"Retrying in {retry_delay} s ...")
                    time.sleep(retry_delay)
                else:
                    print("Maximum retries reached, source skipped")
                    with open('failed_downloads.txt', 'a') as f:
                        f.write(f"Failed to download for {Name[i]}\n")

        if total_downloaded >= limit:
            print(f"\nDownload limit of {config.MAX_DOWNLOAD_TB} TB reached, stopped after {Name[i]}; "
                  f"the rest is downloaded by the next run, after this data has been processed")
            break

    print(f"\nDone, {total_downloaded / 1024**4:.4f} TB downloaded in this run")
    return total_downloaded >= limit


if __name__ == '__main__':  # 单独运行：下载 config.py 的整个范围 (run alone: the whole range of config.py)
    download(config.UCS_START, config.UCS_END)
