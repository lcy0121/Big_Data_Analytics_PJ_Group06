"""从提交版 GH-AWTrace/ 更新相邻的 ZIP 和使用说明；--check 只核对。"""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile, ZipInfo


DELIVERY = Path(__file__).resolve().parents[1] / "submission" / "01-源码及使用说明"
SOURCE = DELIVERY / "GH-AWTrace"
ARCHIVE = DELIVERY / "GH-AWTrace.zip"
GUIDE = "使用说明.md"


def source_files():
    # 在提交目录中盘点工作副本，包含新增文件，跳过 Git 忽略的缓存和虚拟环境。
    output = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "."],
        cwd=SOURCE,
    )
    files = {}
    for name in sorted(os.fsdecode(item) for item in output.split(b"\0") if item):
        path = SOURCE / name
        if path.is_symlink():
            raise ValueError(f"提交目录含符号链接：{name}")
        if path.is_file():
            files[f"{SOURCE.name}/{name}"] = path
    return files


def matches(files):
    if not ARCHIVE.is_file():
        return False
    try:
        with ZipFile(ARCHIVE) as archive:
            return (sorted(archive.namelist()) == sorted(files)
                    and all(archive.read(name) == path.read_bytes() for name, path in files.items()))
    except BadZipFile:
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    files = source_files()
    inner, outer = SOURCE / GUIDE, DELIVERY / GUIDE
    zip_ok = matches(files)
    guide_ok = outer.is_file() and outer.read_bytes() == inner.read_bytes()
    if args.check and not (zip_ok and guide_ok):
        parser.exit(1, "提交版目录、压缩包或外层说明有差异。\n")
    if not (zip_ok and guide_ok):
        with TemporaryDirectory(dir=DELIVERY) as working:
            stage = Path(working)
            if not zip_ok:
                with ZipFile(stage / ARCHIVE.name, "w") as archive:
                    for name, path in files.items():
                        info = ZipInfo(name)  # 固定 ZIP 时间戳，避免每次打包产生无关差异。
                        info.create_system = 3
                        info.external_attr = (0o100644 | (path.stat().st_mode & 0o111)) << 16
                        archive.writestr(info, path.read_bytes(), compress_type=ZIP_DEFLATED)
                (stage / ARCHIVE.name).replace(ARCHIVE)
            if not guide_ok:
                shutil.copyfile(inner, stage / GUIDE)
                (stage / GUIDE).replace(outer)
    print(f"已核对 {len(files)} 个提交文件和内外两份使用说明。")


if __name__ == "__main__":
    main()
