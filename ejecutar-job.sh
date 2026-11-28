#!/bin/bash
set -e
IN="$1"
OUT="$2"
REDUCERS="$3"
NAME="$4"
hdfs dfs -rm -r -f "$OUT"
cd /workspace
time hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \
  -D "mapreduce.job.name=${NAME}" \
  -D "mapreduce.job.reduces=${REDUCERS}" \
  -input "$IN" \
  -output "$OUT" \
  -mapper "python mapper.py" \
  -reducer "python reducer.py" \
  -file mapper.py \
  -file reducer.py
