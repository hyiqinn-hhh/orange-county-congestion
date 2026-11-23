"""Build a deterministic runtime bundle without credentials or raw data."""
import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', type=Path, default=Path('artifacts/cloud'))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    files = [root / 'pyproject.toml']
    for folder in ['src', 'sql', 'configs', 'cloud']:
        files.extend(p for p in (root / folder).rglob('*')
                     if p.is_file() and '__pycache__' not in p.parts and p.suffix != '.pyc')
    files.extend(root / p for p in ['examples/final/rankings.parquet',
                                    'examples/final/atlas_query_snapshot.json'])
    args.output.mkdir(parents=True, exist_ok=True)
    target = args.output / 'project.zip'
    with ZipFile(target, 'w', compression=ZIP_DEFLATED) as archive:
        for path in sorted(files):
            info = ZipInfo(path.relative_to(root).as_posix(), date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            archive.writestr(info, path.read_bytes())
    report = {'file': str(target), 'sha256': hashlib.sha256(target.read_bytes()).hexdigest(),
              'files': len(files)}
    (args.output / 'bundle.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report))


if __name__ == '__main__':
    main()
