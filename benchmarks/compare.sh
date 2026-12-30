#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  trial) rounds=3 ;;
  full) rounds=5 ;;
  *) exit 1 ;;
esac
size=$1
delay=$2
shift 2
[[ "$delay" == 0 || "$delay" == 1 ]]
(( $# > 0 ))
seen=" "
for setup in "$@"; do
  case "$setup" in
    A|B-growing|B-fixed|C|D|E) ;;
    *) echo "Unknown setup" >&2; exit 1 ;;
  esac
  if [[ "$seen" == *" $setup "* ]]; then
    echo "Duplicate setup" >&2
    exit 1
  fi
  seen+="$setup "
done

run() {
  ./gradlew -q :benchmarks:run --args="$*"
}

if compgen -G "benchmarks/results/*.json" >/dev/null; then
  echo "Move earlier result files out of benchmarks/results first." >&2
  exit 1
fi
mkdir -p benchmarks/results
mkdir benchmarks/results/search benchmarks/results/comparison

run find-maximum "$size" A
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
