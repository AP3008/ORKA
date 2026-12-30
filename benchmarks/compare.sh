#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  trial) rounds=3 ;;
  full) rounds=5 ;;
  smoke) rounds=1 ;;
  *) exit 1 ;;
esac
size=$1
delay=$2
shift 2
[[ "$delay" == 0 || "$delay" == 1 ]]
(( $# > 0 ))
for setup in "$@"; do
  case "$setup" in
    A|B-growing|B-fixed|C|D|E) ;;
    *) echo "Unknown setup" >&2; exit 1 ;;
  esac
done

run() {
  ./gradlew -q :benchmarks:run --args="$*"
}

if compgen -G "benchmarks/results/*.json" >/dev/null; then
  echo "Move earlier result files out of benchmarks/results first." >&2
  exit 1
fi
cd benchmarks
mkdir -p results
mkdir results/search results/comparison
cd ..
search="find-maximum $size A"
if [[ "$size" == smoke ]]; then
  search+=" warmUpSeconds=2 measuredSeconds=6 drainLimitSeconds=5"
fi
run "$search"
mv benchmarks/results/*-"$size"-A.json benchmarks/results/search/
maximum=(benchmarks/results/search/*.json)
for ((round=1; round<=rounds; round++)); do
  for rank in 1 100; do
    for setup in "$@"; do
      echo "Round $round, rank $rank, setup $setup"
      run "$size" "$setup" "maximum=${maximum[0]#benchmarks/}" "firstFailingCustomer=$rank" "failureDelaySeconds=$delay"
      mv benchmarks/results/*-"$size"-"$setup".json benchmarks/results/comparison/
    done
  done
done
run report results/comparison
