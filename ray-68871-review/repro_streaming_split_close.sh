#!/usr/bin/env bash
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
work=$(mktemp -d)
trap 'rm -r -- "$work"' EXIT
base=${RAY_REPRO_COMMIT:-7ff9fd739a65aeed30d079f6cf14660d6d767975}
case "$base" in
    7ff9fd739a65aeed30d079f6cf14660d6d767975|525d21bdbc5924397b6f7e8082561167b5786490) ;;
    *) echo "Unsupported Ray reproduction commit: $base" >&2; exit 2 ;;
esac
wheel="https://ray-wheels.s3.us-west-2.amazonaws.com/master/$base/ray-3.0.0.dev0-cp312-cp312-manylinux2014_x86_64.whl"
if [[ $# -ge 1 ]]; then
    wheel="file://$(realpath -- "$1")"
fi

uv venv --python 3.12 "$work/env"
python="$work/env/bin/python"
uv pip install --python "$python" pytest "ray[data,default] @ $wheel"
"$python" -c "import ray; assert ray.__commit__ == '$base', ray.__commit__; print(ray.__commit__)"
site=$("$python" -c 'import sysconfig; print(sysconfig.get_path("purelib"))')

fixtures=""
if [[ $# -ge 2 ]]; then
    fixtures=$(realpath -- "$2")
fi
cd "$site"
for file in ray/tests/conftest.py ray/data/tests/{conftest,mock_server,util,test_output_splitter,test_split}.py; do
    mkdir -p -- "$(dirname -- "$file")"
    if [[ $# -ge 2 ]]; then
        cp -- "$fixtures/$file" "$file"
        continue
    fi
    curl --fail --silent --show-error --location --retry 2 --max-time 20 \
        --header 'Accept: application/vnd.github.raw+json' \
        "https://api.github.com/repos/ray-project/ray/contents/python/$file?ref=$base" \
        --output "$file"
done

git apply -p2 "$here/streaming-split-close-review.patch"
RAY_USAGE_STATS_ENABLED=0 "$python" -m pytest -q -p no:cacheprovider \
    ray/data/tests/test_output_splitter.py ray/data/tests/test_split.py \
    -k 'output_splitter or streaming_split or inflight_get'
RAY_USAGE_STATS_ENABLED=0 "$python" "$here/ray39595-close-multinode.py"
