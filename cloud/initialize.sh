#!/bin/bash
set -euo pipefail
python3 -m pip install --disable-pip-version-check 'duckdb>=1.4,<2' 'pandas>=2.2,<3' 'pyarrow>=18,<24' 'pymongo>=4.10,<5' 'scikit-learn>=1.6,<2' 'matplotlib>=3.9,<4' google-cloud-storage
