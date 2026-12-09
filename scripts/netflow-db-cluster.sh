#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/netflow-db-cluster.sh [options] -- [extra pipeline flags]

Split an inclusive local-date range into contiguous day shards, build each shard with
`netflow-db pipeline` as a detached job on a remote host, copy the shards back, merge them with
`netflow-db merge-shards`, and verify the merged product.

Required:
  --hosts LIST         Comma-separated ssh hosts. Append :N for N concurrent shards on a host
                       (e.g. nodeA:2,nodeB,nodeC). The range splits into min(days, slots)
                       contiguous shards whose sizes differ by at most one day, assigned to
                       slots round-robin across hosts so every listed host gets work when
                       there are at least as many days as hosts.
  --dataset ID         Dataset ID in the remote registry. Repeat it for a coordinated run of two
                       or more daily_active_sources datasets: each shard then runs one
                       `netflow-db pipeline --dataset A --dataset B ...` process that decodes
                       the captures once and builds every product.
  --start-date DATE    First local day (YYYY-MM-DD).
  --end-date DATE      Last local day, inclusive.
  --output PATH        New merged product on this machine; it must not exist. Give one --output
                       per --dataset, in the same order.

Options (defaults may also come from the environment):
  --remote-dir DIR     Remote install directory [NETFLOW_CLUSTER_REMOTE_DIR, default:
                       $HOME/atlantis-cluster expanded with this machine's $HOME]. Every host
                       uses this same absolute path. It holds bin/netflow-db,
                       nfdump/libexec/nfdump, datasets.json and work/.
  --work-dir DIR       Local directory for shard copies, logs and the recorded layout
                       [NETFLOW_CLUSTER_WORK_DIR, default: <first output>.shards].
  --keep-shards        Merge without consuming the local shard copies and keep them. By default
                       merge-shards --consume deletes each copy once its rows are committed,
                       so peak local disk stays near the output size plus one shard.
  --deploy-bin PATH    Copy this netflow-db binary to every host first.
  --deploy-nfdump PATH Copy this nfdump executable to every host first.
  --deploy-datasets PATH
                       Copy this dataset registry to every host first.
  --netflow-db PATH    Local netflow-db used for merge and verify
                       [NETFLOW_DB_BIN, default: <remote-dir>/bin/netflow-db on this machine].

Every shard uses identical flags, an explicit end date, and the same nfdump content, so every
shard records the same product identity. Remote shard databases stay on host-local disk under
<remote-dir>/work, named by dataset and day range. Rerun the same command to resume: running
shards are reattached, completed days are skipped, every shard is copied back again, and a
partial merge left by an earlier failed run is deleted first. A rerun with a different layout is
refused.

A coordinated run names each shard <A>+<B>.<first>_<last> and writes its products to
<remote-dir>/work/<shard>/<dataset>.sqlite with `pipeline --database-dir`, which needs a
netflow-db that supports that flag on every host. A shard fails as a whole when its pipeline
fails, and no product is merged until every shard succeeds. Products are merged and verified in
<work-dir> and move to their outputs only after every product verifies, so peak local disk is
about the sum of all products plus one shard. Coordinated dataset IDs may only use A-Z, a-z, 0-9,
'_', '.' and '-'.
EOF
}

hosts=""
datasets=()
start_date=""
end_date=""
outputs=()
remote_dir="${NETFLOW_CLUSTER_REMOTE_DIR:-}"
work_dir="${NETFLOW_CLUSTER_WORK_DIR:-}"
keep_shards=0
deploy_bin=""
deploy_nfdump=""
deploy_datasets=""
local_bin="${NETFLOW_DB_BIN:-}"
poll_seconds="${NETFLOW_CLUSTER_POLL_SECONDS:-30}"
extra=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --hosts) hosts="$2"; shift 2 ;;
    --dataset) datasets+=("$2"); shift 2 ;;
    --start-date) start_date="$2"; shift 2 ;;
    --end-date) end_date="$2"; shift 2 ;;
    --output) outputs+=("$2"); shift 2 ;;
    --remote-dir) remote_dir="$2"; shift 2 ;;
    --work-dir) work_dir="$2"; shift 2 ;;
    --keep-shards) keep_shards=1; shift ;;
    --deploy-bin) deploy_bin="$2"; shift 2 ;;
    --deploy-nfdump) deploy_nfdump="$2"; shift 2 ;;
    --deploy-datasets) deploy_datasets="$2"; shift 2 ;;
    --netflow-db) local_bin="$2"; shift 2 ;;
    -h | --help) usage; exit 0 ;;
    --) shift; extra=("$@"); break ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

for required in hosts start_date end_date; do
  if [[ -z "${!required}" ]]; then
    echo "missing --${required//_/-}" >&2
    usage >&2
    exit 2
  fi
done
if [[ ${#datasets[@]} -eq 0 ]]; then
  echo "missing --dataset" >&2
  usage >&2
  exit 2
fi
if [[ ${#outputs[@]} -eq 0 ]]; then
  echo "missing --output" >&2
  usage >&2
  exit 2
fi
if [[ ${#outputs[@]} -ne ${#datasets[@]} ]]; then
  echo "got ${#datasets[@]} --dataset and ${#outputs[@]} --output; give one --output per --dataset, in the same order" >&2
  exit 2
fi
coordinated=0
if ((${#datasets[@]} > 1)); then
  coordinated=1
fi
remote_dir="${remote_dir:-$HOME/atlantis-cluster}"
if [[ "$remote_dir" != /* ]]; then
  echo "--remote-dir must be absolute" >&2
  exit 2
fi
local_bin="${local_bin:-$remote_dir/bin/netflow-db}"
if ! "$local_bin" merge-shards --help >/dev/null 2>&1; then
  echo "local netflow-db at $local_bin cannot run merge-shards; pass --netflow-db" >&2
  exit 2
fi
safe_datasets=()
for index in "${!datasets[@]}"; do
  if [[ -z "${datasets[$index]}" || -z "${outputs[$index]}" ]]; then
    echo "--dataset and --output values must not be empty" >&2
    exit 2
  fi
  outputs[index]="$(realpath -m "${outputs[$index]}")"
  safe_datasets+=("$(printf '%s' "${datasets[$index]}" | tr -c 'A-Za-z0-9_.-' '-')")
  if ((coordinated)) && [[ "${safe_datasets[$index]}" != "${datasets[$index]}" ]]; then
    echo "coordinated dataset IDs may only use A-Z, a-z, 0-9, '_', '.' and '-': ${datasets[$index]}" >&2
    exit 2
  fi
  for ((other = 0; other < index; other++)); do
    if [[ "${safe_datasets[$other]}" == "${safe_datasets[$index]}" ]]; then
      echo "datasets ${datasets[$other]} and ${datasets[$index]} share the shard name ${safe_datasets[$index]}" >&2
      exit 2
    fi
    if [[ "${outputs[$other]}" == "${outputs[$index]}" ]]; then
      echo "two datasets share the output ${outputs[$index]}" >&2
      exit 2
    fi
    for pair in "$other $index" "$index $other"; do
      read -r one two <<<"$pair"
      if [[ "$(dirname "${outputs[$one]}")" == "$(dirname "${outputs[$two]}")" && "$(basename "${outputs[$two]}")" == ".$(basename "${outputs[$one]}")."* ]]; then
        echo "output ${outputs[$two]} collides with the staging names of ${outputs[$one]}" >&2
        exit 2
      fi
    done
    for sidecar in -journal -wal -shm; do
      if [[ "${outputs[$other]}$sidecar" == "${outputs[$index]}" || "${outputs[$index]}$sidecar" == "${outputs[$other]}" ]]; then
        echo "outputs ${outputs[$other]} and ${outputs[$index]} collide with a SQLite sidecar" >&2
        exit 2
      fi
    done
  done
done
work_dir="$(realpath -m "${work_dir:-${outputs[0]}.shards}")"
for index in "${!outputs[@]}"; do
  output="${outputs[$index]}"
  if [[ -e "$output" ]]; then
    echo "output already exists: $output" >&2
    exit 1
  fi
  if ((coordinated)); then
    if [[ "$output" == "$work_dir"/* ]]; then
      echo "output $output must not be inside the work dir $work_dir" >&2
      exit 2
    fi
    for sidecar in -journal -wal -shm; do
      if [[ -e "$output$sidecar" ]]; then
        echo "found $output$sidecar without its database; SQLite would apply it to the new product: move it away, then rerun" >&2
        exit 1
      fi
    done
    shopt -s nullglob
    prefix="$(dirname "$output")/.$(basename "$output")."
    leftovers=("$prefix"??????.publish.tmp "$prefix"??????.copying)
    shopt -u nullglob
    for leftover in "${leftovers[@]}"; do
      if [[ "$leftover" == *.publish.tmp ]]; then
        echo "found $leftover from an interrupted publish; it should hold a verified ${datasets[$index]} product: check it with \`netflow-db verify $leftover --dataset-id ${datasets[$index]}\`, then move it to $output or delete it, and rerun" >&2
      else
        echo "found $leftover from an interrupted publish; it is an incomplete copy: delete it, then rerun" >&2
      fi
      exit 1
    done
  fi
done

IFS=',' read -r -a host_specs <<<"$hosts"
unique_hosts=()
host_counts=()
max_count=0
for spec in "${host_specs[@]}"; do
  host="${spec%%:*}"
  count=1
  if [[ "$spec" == *:* ]]; then
    count="${spec##*:}"
  fi
  if ! [[ "$count" =~ ^[1-9][0-9]*$ ]]; then
    echo "invalid host concurrency in $spec" >&2
    exit 2
  fi
  unique_hosts+=("$host")
  host_counts+=("$count")
  if ((count > max_count)); then
    max_count=$count
  fi
done
slots=()
for ((round = 0; round < max_count; round++)); do
  for index in "${!unique_hosts[@]}"; do
    if ((round < host_counts[index])); then
      slots+=("${unique_hosts[$index]}")
    fi
  done
done

days=()
day="$start_date"
while [[ ! "$day" > "$end_date" ]]; do
  days+=("$day")
  day="$(date -d "$day + 1 day" +%F)"
done
if [[ ${#days[@]} -eq 0 ]]; then
  echo "empty date range" >&2
  exit 2
fi
shard_count=${#slots[@]}
if ((shard_count > ${#days[@]})); then
  shard_count=${#days[@]}
fi
per_shard=$((${#days[@]} / shard_count))
longer_shards=$((${#days[@]} % shard_count))

shard_hosts=()
shard_names=()
shard_ranges=()
shard_suffixes=()
shard_group="$(IFS=+; printf '%s' "${safe_datasets[*]}")"
if ((coordinated && ${#shard_group} > 200)); then
  echo "the joined dataset IDs are too long for shard file names (${#shard_group} > 200 characters)" >&2
  exit 2
fi
first=0
for ((shard = 0; shard < shard_count; shard++)); do
  last=$((first + per_shard - 1))
  if ((shard < longer_shards)); then
    last=$((last + 1))
  fi
  shard_hosts+=("${slots[$shard]}")
  shard_ranges+=("${days[$first]} ${days[$last]}")
  shard_suffixes+=("${days[$first]}_${days[$last]}")
  shard_names+=("$shard_group.${days[$first]}_${days[$last]}")
  first=$((last + 1))
done

mkdir -p "$work_dir"
layout="$(
  printf 'dataset %s\n' "${datasets[@]}"
  printf 'remote-dir %s\nflags %s\n' "$remote_dir" "${extra[*]}"
  for index in "${!shard_names[@]}"; do
    printf 'shard %s %s\n' "${shard_hosts[$index]}" "${shard_ranges[$index]}"
  done
)"
if [[ -f "$work_dir/layout" ]]; then
  if [[ "$(cat "$work_dir/layout")" != "$layout" ]]; then
    echo "$work_dir/layout records a different shard layout; rerun with the same --hosts, dates," >&2
    echo "dataset and flags, or delete that file to start over" >&2
    exit 1
  fi
else
  if ((coordinated)); then
    if ! entries="$(find "$work_dir" -mindepth 1 -maxdepth 1 -print -quit)"; then
      echo "cannot list $work_dir; use an empty, readable work dir" >&2
      exit 1
    fi
    if [[ -n "$entries" ]]; then
      echo "$work_dir has no layout but is not empty; use an empty work dir" >&2
      exit 1
    fi
  fi
  printf '%s\n' "$layout" >"$work_dir/layout"
fi

trap 'trap - INT TERM; kill 0' INT TERM

remote_quote() {
  printf '%q' "$1"
}

deploy() {
  local host=$1 source=$2 target=$3
  local staged="$target.deploy.$$"
  scp -q -p -- "$source" "$host:$staged"
  ssh -o BatchMode=yes -- "$host" "mv -f $(remote_quote "$staged") $(remote_quote "$target")"
}

for host in "${unique_hosts[@]}"; do
  ssh -o BatchMode=yes -- "$host" "mkdir -p $(remote_quote "$remote_dir")/bin $(remote_quote "$remote_dir")/nfdump/libexec $(remote_quote "$remote_dir")/work"
  if [[ -n "$deploy_bin" ]]; then
    deploy "$host" "$deploy_bin" "$remote_dir/bin/netflow-db"
  fi
  if [[ -n "$deploy_nfdump" ]]; then
    deploy "$host" "$deploy_nfdump" "$remote_dir/nfdump/libexec/nfdump"
  fi
  if [[ -n "$deploy_datasets" ]]; then
    deploy "$host" "$deploy_datasets" "$remote_dir/datasets.json"
  fi
done

run_shard() {
  local host=$1 name=$2 first=$3 last=$4 suffix=$5
  local remote_work="$remote_dir/work"
  local status="$remote_work/$name.status"
  local pid_file="$remote_work/$name.pid"
  local remote_log="$remote_work/$name.log"
  local pipeline=("$remote_dir/bin/netflow-db" pipeline)
  local dbs=() snapshots=() index
  for index in "${!datasets[@]}"; do
    pipeline+=(--dataset "${datasets[$index]}")
    if ((coordinated)); then
      dbs+=("$remote_work/$name/${datasets[$index]}.sqlite")
      snapshots+=("$remote_work/$name.snapshots/${datasets[$index]}.sqlite")
    else
      dbs+=("$remote_work/$name.sqlite")
      snapshots+=("$remote_work/$name.snapshot.sqlite")
    fi
  done
  pipeline+=(
    --datasets "$remote_dir/datasets.json"
    --start-date "$first"
    --end-date "$last"
  )
  if ((coordinated)); then
    pipeline+=(--database-dir "$remote_work/$name")
  else
    pipeline+=(--database-path "${dbs[0]}")
  fi
  pipeline+=(
    --nfdump "$remote_dir/nfdump/libexec/nfdump"
    "${extra[@]}"
  )
  local job
  job="$(printf '%q ' "${pipeline[@]}") && rm -f $(printf '%q ' "${snapshots[@]}")"
  if ((coordinated)); then
    job+=" && mkdir -p $(remote_quote "$remote_work/$name.snapshots")"
  fi
  for index in "${!dbs[@]}"; do
    job+=" && $(printf '%q ' "$remote_dir/bin/netflow-db" sqlite-maintenance "${dbs[$index]}" "${snapshots[$index]}")"
  done
  job+="; echo \$? > $(remote_quote "$status.tmp") && mv -f $(remote_quote "$status.tmp") $(remote_quote "$status")"
  local start
  start="cd $(remote_quote "$remote_work")
if [ -f $(remote_quote "$pid_file") ] && kill -0 \"\$(cat $(remote_quote "$pid_file"))\" 2>/dev/null; then
  echo attached
  exit 0
fi
rm -f $(remote_quote "$status")
setsid nohup bash -c $(remote_quote "$job") >$(remote_quote "$remote_log") 2>&1 </dev/null &
echo \$! >$(remote_quote "$pid_file")
echo started"
  local state
  state="$(ssh -o BatchMode=yes -- "$host" bash -s <<<"$start")"
  echo "shard $name on $host: $state"

  local probe
  probe="if [ -f $(remote_quote "$status") ]; then echo \"exit \$(cat $(remote_quote "$status"))\"
elif kill -0 \"\$(cat $(remote_quote "$pid_file") 2>/dev/null)\" 2>/dev/null; then echo running
elif [ -f $(remote_quote "$status") ]; then echo \"exit \$(cat $(remote_quote "$status"))\"
else echo lost; fi"
  local result=""
  while true; do
    if ! result="$(ssh -o BatchMode=yes -o ConnectTimeout=20 -- "$host" bash -s <<<"$probe")"; then
      echo "shard $name on $host: cannot reach host, retrying" >&2
      result=""
    fi
    case "$result" in
      exit* | lost) break ;;
    esac
    sleep "$poll_seconds"
  done
  scp -q -- "$host:$remote_log" "$work_dir/$name.log" || true
  if [[ "$result" != "exit 0" ]]; then
    echo "shard $name on $host failed ($result); see $work_dir/$name.log" >&2
    return 1
  fi
  for index in "${!snapshots[@]}"; do
    scp -q -- "$host:${snapshots[$index]}" "$work_dir/${safe_datasets[$index]}.$suffix.sqlite"
  done
  local cleanup
  cleanup="rm -f $(printf '%q ' "${snapshots[@]}")"
  if ((coordinated)); then
    cleanup+=" && rmdir $(remote_quote "$remote_work/$name.snapshots")"
  fi
  ssh -o BatchMode=yes -- "$host" "$cleanup"
}

pids=()
for index in "${!shard_names[@]}"; do
  read -r first last <<<"${shard_ranges[$index]}"
  echo "shard ${shard_names[$index]}: $first..$last on ${shard_hosts[$index]}"
  run_shard "${shard_hosts[$index]}" "${shard_names[$index]}" "$first" "$last" "${shard_suffixes[$index]}" &
  pids+=("$!")
done

failed=0
for pid in "${pids[@]}"; do
  if ! wait "$pid"; then
    failed=1
  fi
done
if ((failed)); then
  echo "rerun the same command to resume; completed days are skipped" >&2
  exit 1
fi

verify_flags=(--require-data --require-processed --require-rollup-parity --require-no-raw-ip)
if [[ " ${extra[*]} " != *" --no-maad "* ]]; then
  verify_flags+=(--require-maad-data)
fi
merged=()
for index in "${!datasets[@]}"; do
  target="${outputs[$index]}"
  if ((coordinated)); then
    target="$work_dir/${safe_datasets[$index]}.merged.sqlite"
  fi
  merged+=("$target")
  merge_flags=(--output "$target")
  if ((!keep_shards)); then
    merge_flags+=(--consume)
  fi
  shopt -s nullglob
  stale_merges=("$(dirname "$target")/.$(basename "$target")."*.merge.tmp)
  shopt -u nullglob
  if ((coordinated)) && [[ -e "$target" ]]; then
    stale_merges+=("$target")
  fi
  for stale in "${stale_merges[@]}"; do
    echo "removing partial merge from an earlier run: $stale"
    rm -f -- "$stale" "$stale-journal" "$stale-wal" "$stale-shm"
  done
  shard_paths=()
  for suffix in "${shard_suffixes[@]}"; do
    shard_paths+=("$work_dir/${safe_datasets[$index]}.$suffix.sqlite")
  done
  "$local_bin" merge-shards "${merge_flags[@]}" "${shard_paths[@]}"
  "$local_bin" verify "$target" --dataset-id "${datasets[$index]}" "${verify_flags[@]}"
done
if ((coordinated)); then
  staged=()
  for index in "${!outputs[@]}"; do
    output="${outputs[$index]}"
    mkdir -p "$(dirname "$output")"
    copying="$(mktemp -p "$(dirname "$output")" --suffix=.copying ".$(basename "$output").XXXXXX")"
    mv -fT -- "${merged[$index]}" "$copying"
    staged+=("${copying%.copying}.publish.tmp")
    ln -T -- "$copying" "${staged[$index]}"
    rm -f -- "$copying"
  done
  for index in "${!outputs[@]}"; do
    if ! ln -T -- "${staged[$index]}" "${outputs[$index]}"; then
      echo "could not publish ${outputs[$index]}" >&2
      for ((published = 0; published < index; published++)); do
        echo "already published: ${outputs[$published]}" >&2
      done
      echo "verified products, kept for you to move or delete: ${staged[*]}" >&2
      exit 1
    fi
  done
  rm -f -- "${staged[@]}"
fi
for output in "${outputs[@]}"; do
  echo "merged product: $output"
done
