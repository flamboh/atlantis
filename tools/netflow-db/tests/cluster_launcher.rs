#![cfg(unix)]

use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use tempfile::{TempDir, tempdir};

const FAKE_SSH: &str = r#"#!/usr/bin/env bash
while [ "$1" != "--" ]; do shift; done
shift 2
exec bash -c "$*"
"#;

const FAKE_SCP: &str = r#"#!/usr/bin/env bash
while [ "$1" != "--" ]; do shift; done
shift
cp -- "${1#*:}" "${2#*:}"
"#;

const FAKE_NETFLOW_DB: &str = r#"#!/usr/bin/env bash
if [ "$2" = "--help" ]; then
  exit 0
fi
echo "$*" >> "$FAKE_NETFLOW_DB_LOG"
lock() {
  touch "$(dirname "$1")/.$(basename "$1").operation.lock"
}
command=$1
shift
case "$command" in
  pipeline)
    datasets=()
    while [ $# -gt 0 ]; do
      case "$1" in
        --dataset) datasets+=("$2"); shift 2 ;;
        --database-path) database_path=$2; shift 2 ;;
        --database-dir) database_dir=$2; shift 2 ;;
        --start-date) start_date=$2; shift 2 ;;
        *) shift ;;
      esac
    done
    if [ "$start_date" = "${FAKE_FAIL_START_DATE:-}" ]; then
      exit 3
    fi
    if [ -n "${database_dir:-}" ]; then
      mkdir -p "$database_dir"
      for dataset in "${datasets[@]}"; do
        echo "$dataset $start_date" > "$database_dir/$dataset.sqlite"
        lock "$database_dir/$dataset.sqlite"
      done
    else
      echo "${datasets[0]} $start_date" > "$database_path"
      lock "$database_path"
    fi
    ;;
  sqlite-maintenance)
    cp -- "$1" "$2"
    lock "$1"
    lock "$2"
    ;;
  merge-shards)
    output=$2
    shift 2
    if [ "$1" = "--consume" ]; then
      shift
    fi
    cat -- "$@" > "$output"
    lock "$output"
    ;;
  verify)
    lock "$1"
    if [ -n "${FAKE_VERIFY_CREATES:-}" ] && [ ! -e "$FAKE_VERIFY_CREATES" ]; then
      echo intruder > "$FAKE_VERIFY_CREATES"
    fi
    ;;
esac
"#;

fn write_executable(path: &Path, contents: &str) {
    fs::write(path, contents).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

struct Cluster {
    temporary: TempDir,
}

impl Cluster {
    fn new() -> Self {
        let temporary = tempdir().unwrap();
        let cluster = Self { temporary };
        let fakes = cluster.path("fakes");
        fs::create_dir_all(&fakes).unwrap();
        write_executable(&fakes.join("ssh"), FAKE_SSH);
        write_executable(&fakes.join("scp"), FAKE_SCP);
        write_executable(&fakes.join("netflow-db"), FAKE_NETFLOW_DB);
        let remote_bin = cluster.remote().join("bin");
        fs::create_dir_all(&remote_bin).unwrap();
        write_executable(&remote_bin.join("netflow-db"), FAKE_NETFLOW_DB);
        cluster
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.temporary.path().join(relative)
    }

    fn remote(&self) -> PathBuf {
        self.path("remote")
    }

    fn launch(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/netflow-db-cluster.sh")
            .canonicalize()
            .unwrap();
        let path = format!(
            "{}:{}",
            self.path("fakes").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut command = Command::new("bash");
        command
            .arg(&script)
            .arg("--remote-dir")
            .arg(self.remote())
            .arg("--netflow-db")
            .arg(self.path("fakes/netflow-db"))
            .args(args)
            .env("PATH", path)
            .env("NETFLOW_CLUSTER_POLL_SECONDS", "0")
            .env("FAKE_NETFLOW_DB_LOG", self.path("netflow-db.log"));
        for (key, value) in env {
            command.env(key, value);
        }
        command.output().unwrap()
    }

    fn launch_ok(&self, args: &[&str]) -> String {
        let output = self.launch(args, &[]);
        assert!(
            output.status.success(),
            "launcher failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    fn invocations(&self, command: &str) -> Vec<String> {
        let mut lines = fs::read_to_string(self.path("netflow-db.log"))
            .unwrap_or_default()
            .lines()
            .filter(|line| line.starts_with(command))
            .map(|line| line.replace(&self.temporary.path().display().to_string(), "T"))
            .collect::<Vec<_>>();
        lines.sort();
        lines
    }

    fn clear_invocations(&self) {
        let _ = fs::remove_file(self.path("netflow-db.log"));
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn single_args(cluster: &Cluster, hosts: &str, start: &str, end: &str) -> Vec<String> {
    vec![
        "--hosts".into(),
        hosts.into(),
        "--dataset".into(),
        "example".into(),
        "--start-date".into(),
        start.into(),
        "--end-date".into(),
        end.into(),
        "--output".into(),
        cluster.path("out.sqlite").display().to_string(),
    ]
}

fn launch_single(cluster: &Cluster, hosts: &str, start: &str, end: &str, extra: &[&str]) -> String {
    let mut args = single_args(cluster, hosts, start, end);
    args.extend(extra.iter().map(|value| (*value).to_owned()));
    cluster.launch_ok(&args.iter().map(String::as_str).collect::<Vec<_>>())
}

fn merge_invocation(extra: &[&str]) -> String {
    let cluster = Cluster::new();
    launch_single(&cluster, "nodeA,nodeB", "2025-06-01", "2025-06-02", extra);
    cluster.invocations("merge-shards").remove(0)
}

fn shard_plan(hosts: &str, start: &str, end: &str) -> Vec<String> {
    let cluster = Cluster::new();
    launch_single(&cluster, hosts, start, end, &[])
        .lines()
        .filter_map(|line| line.split_once(": ").map(|(_, plan)| plan))
        .filter(|plan| plan.contains(".."))
        .map(str::to_owned)
        .collect()
}

const FIRST: &str = "uoregon-active-0-220";
const SECOND: &str = "uoregon-active-72-5";

fn coordinated_args(cluster: &Cluster, hosts: &str) -> Vec<String> {
    vec![
        "--hosts".into(),
        hosts.into(),
        "--dataset".into(),
        FIRST.into(),
        "--dataset".into(),
        SECOND.into(),
        "--start-date".into(),
        "2025-06-01".into(),
        "--end-date".into(),
        "2025-06-02".into(),
        "--output".into(),
        cluster.path("first/netflow.sqlite").display().to_string(),
        "--output".into(),
        cluster.path("second/netflow.sqlite").display().to_string(),
        "--work-dir".into(),
        cluster.path("work").display().to_string(),
    ]
}

fn as_strs(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

#[test]
fn launcher_consumes_shards_by_default() {
    let merge = merge_invocation(&[]);
    assert!(merge.contains(" --consume "), "{merge}");
    assert!(
        merge.contains("example.2025-06-01_2025-06-01.sqlite")
            && merge.contains("example.2025-06-02_2025-06-02.sqlite"),
        "{merge}"
    );
}

#[test]
fn keep_shards_disables_consuming_merge() {
    let merge = merge_invocation(&["--keep-shards"]);
    assert!(!merge.contains("--consume"), "{merge}");
}

#[test]
fn shards_use_every_slot_and_every_host() {
    assert_eq!(
        shard_plan("nodeA:4,nodeB", "2025-06-01", "2025-06-06"),
        [
            "2025-06-01..2025-06-02 on nodeA",
            "2025-06-03..2025-06-03 on nodeB",
            "2025-06-04..2025-06-04 on nodeA",
            "2025-06-05..2025-06-05 on nodeA",
            "2025-06-06..2025-06-06 on nodeA",
        ]
    );
    assert_eq!(
        shard_plan("nodeA:4,nodeB", "2025-06-01", "2025-06-03"),
        [
            "2025-06-01..2025-06-01 on nodeA",
            "2025-06-02..2025-06-02 on nodeB",
            "2025-06-03..2025-06-03 on nodeA",
        ]
    );
    assert_eq!(
        shard_plan("nodeA,nodeB", "2025-06-01", "2025-06-07"),
        [
            "2025-06-01..2025-06-04 on nodeA",
            "2025-06-05..2025-06-07 on nodeB",
        ]
    );
}

#[test]
fn single_dataset_names_layout_and_commands_are_unchanged() {
    let cluster = Cluster::new();
    launch_single(&cluster, "nodeA,nodeB", "2025-06-01", "2025-06-02", &[]);

    assert_eq!(
        fs::read_to_string(cluster.path("out.sqlite.shards/layout")).unwrap(),
        format!(
            "dataset example\nremote-dir {}\nflags \nshard nodeA 2025-06-01 2025-06-01\nshard nodeB 2025-06-02 2025-06-02\n",
            cluster.remote().display()
        )
    );
    assert_eq!(
        cluster.invocations("pipeline"),
        ["2025-06-01", "2025-06-02"].map(|day| format!(
            "pipeline --dataset example --datasets T/remote/datasets.json --start-date {day} --end-date {day} --database-path T/remote/work/example.{day}_{day}.sqlite --nfdump T/remote/nfdump/libexec/nfdump"
        ))
    );
    assert_eq!(
        cluster.invocations("sqlite-maintenance"),
        ["2025-06-01", "2025-06-02"].map(|day| format!(
            "sqlite-maintenance T/remote/work/example.{day}_{day}.sqlite T/remote/work/example.{day}_{day}.snapshot.sqlite"
        ))
    );
    assert_eq!(
        cluster.invocations("verify"),
        [
            "verify T/out.sqlite --dataset-id example --require-data --require-processed --require-rollup-parity --require-no-raw-ip --require-maad-data"
        ]
    );
    for day in ["2025-06-01", "2025-06-02"] {
        let status = cluster
            .remote()
            .join(format!("work/example.{day}_{day}.status"));
        assert_eq!(fs::read_to_string(status).unwrap(), "0\n");
    }
    assert!(cluster.path("out.sqlite").is_file());
}

#[test]
fn coordinated_run_builds_every_product_in_one_pipeline_per_shard() {
    let cluster = Cluster::new();
    let stdout = cluster.launch_ok(&as_strs(&coordinated_args(&cluster, "nodeA,nodeB")));

    let group = format!("{FIRST}+{SECOND}");
    assert_eq!(
        cluster.invocations("pipeline"),
        ["2025-06-01", "2025-06-02"].map(|day| format!(
            "pipeline --dataset {FIRST} --dataset {SECOND} --datasets T/remote/datasets.json --start-date {day} --end-date {day} --database-dir T/remote/work/{group}.{day}_{day} --nfdump T/remote/nfdump/libexec/nfdump"
        ))
    );
    let maintenance = cluster.invocations("sqlite-maintenance");
    let mut expected_maintenance = Vec::new();
    for day in ["2025-06-01", "2025-06-02"] {
        for dataset in [FIRST, SECOND] {
            expected_maintenance.push(format!(
                "sqlite-maintenance T/remote/work/{group}.{day}_{day}/{dataset}.sqlite T/remote/work/{group}.{day}_{day}.snapshots/{dataset}.sqlite"
            ));
        }
    }
    expected_maintenance.sort();
    assert_eq!(maintenance, expected_maintenance);
    assert_eq!(
        cluster.invocations("merge-shards"),
        [FIRST, SECOND].map(|dataset| format!(
            "merge-shards --output T/work/{dataset}.merged.sqlite --consume T/work/{dataset}.2025-06-01_2025-06-01.sqlite T/work/{dataset}.2025-06-02_2025-06-02.sqlite"
        ))
    );
    assert_eq!(
        cluster.invocations("verify"),
        [FIRST, SECOND].map(|dataset| format!(
            "verify T/work/{dataset}.merged.sqlite --dataset-id {dataset} --require-data --require-processed --require-rollup-parity --require-no-raw-ip --require-maad-data"
        ))
    );
    for (dataset, output) in [(FIRST, "first"), (SECOND, "second")] {
        assert_eq!(
            fs::read_to_string(cluster.path(&format!("{output}/netflow.sqlite"))).unwrap(),
            format!("{dataset} 2025-06-01\n{dataset} 2025-06-02\n")
        );
        assert!(
            !cluster
                .path(&format!("work/{dataset}.merged.sqlite"))
                .exists()
        );
        assert!(stdout.contains(&format!(
            "merged product: {}",
            cluster.path(&format!("{output}/netflow.sqlite")).display()
        )));
    }
    assert_eq!(
        fs::read_to_string(cluster.path("work/layout")).unwrap(),
        format!(
            "dataset {FIRST}\ndataset {SECOND}\nremote-dir {}\nflags \nshard nodeA 2025-06-01 2025-06-01\nshard nodeB 2025-06-02 2025-06-02\n",
            cluster.remote().display()
        )
    );
}

#[test]
fn coordinated_verify_follows_the_single_dataset_maad_rule() {
    let cluster = Cluster::new();
    let mut args = coordinated_args(&cluster, "nodeA");
    args.extend(["--keep-shards", "--", "--no-maad"].map(str::to_owned));
    cluster.launch_ok(&as_strs(&args));

    for line in cluster.invocations("verify") {
        assert!(!line.contains("--require-maad-data"), "{line}");
    }
    for line in cluster.invocations("merge-shards") {
        assert!(!line.contains("--consume"), "{line}");
    }
    assert!(cluster.invocations("pipeline")[0].ends_with(" --no-maad"));
    for dataset in [FIRST, SECOND] {
        assert!(
            cluster
                .path(&format!("work/{dataset}.2025-06-01_2025-06-02.sqlite"))
                .is_file()
        );
    }
}

#[test]
fn coordinated_failure_merges_nothing_and_rerun_resumes() {
    let cluster = Cluster::new();
    let args = coordinated_args(&cluster, "nodeA,nodeB");
    let failed = cluster.launch(&as_strs(&args), &[("FAKE_FAIL_START_DATE", "2025-06-02")]);
    assert!(!failed.status.success());
    assert!(
        stderr(&failed).contains("failed (exit 3)"),
        "{}",
        stderr(&failed)
    );
    assert!(cluster.invocations("merge-shards").is_empty());
    assert!(!cluster.path("first/netflow.sqlite").exists());
    assert!(!cluster.path("second/netflow.sqlite").exists());

    let mut changed = args.clone();
    changed[1] = "nodeA,nodeC".into();
    let refused = cluster.launch(&as_strs(&changed), &[]);
    assert!(!refused.status.success());
    assert!(
        stderr(&refused).contains("records a different shard layout"),
        "{}",
        stderr(&refused)
    );
    let mut reordered = args.clone();
    reordered.swap(3, 5);
    reordered.swap(11, 13);
    let refused = cluster.launch(&as_strs(&reordered), &[]);
    assert!(stderr(&refused).contains("records a different shard layout"));
    assert!(stderr(&refused).contains("new, empty --work-dir"));

    let stale = cluster.path(&format!("work/.{FIRST}.merged.sqlite.abc.merge.tmp"));
    fs::write(&stale, "partial").unwrap();
    fs::write(
        cluster.path(&format!("work/{SECOND}.merged.sqlite")),
        "unpublished",
    )
    .unwrap();
    cluster.clear_invocations();
    let stdout = cluster.launch_ok(&as_strs(&args));

    assert!(!stale.exists());
    assert!(stdout.contains("removing partial merge from an earlier run"));
    assert_eq!(cluster.invocations("pipeline").len(), 2);
    assert_eq!(cluster.invocations("merge-shards").len(), 2);
    assert_eq!(
        fs::read_to_string(cluster.path("second/netflow.sqlite")).unwrap(),
        format!("{SECOND} 2025-06-01\n{SECOND} 2025-06-02\n")
    );
}

#[test]
fn coordinated_arguments_are_validated_before_any_host_is_contacted() {
    let cluster = Cluster::new();
    let args = coordinated_args(&cluster, "nodeA");
    let refuse = |args: &[String], message: &str| {
        let output = cluster.launch(&as_strs(args), &[]);
        assert!(!output.status.success());
        assert!(stderr(&output).contains(message), "{}", stderr(&output));
        assert!(!cluster.path("netflow-db.log").exists());
        assert!(!cluster.remote().join("work").exists());
    };

    let mut one_output = args.clone();
    one_output.drain(12..14);
    refuse(&one_output, "got 2 --dataset and 1 --output");

    let mut duplicate_dataset = args.clone();
    duplicate_dataset[5] = FIRST.into();
    refuse(&duplicate_dataset, "share the shard name");

    let mut shared_output = args.clone();
    shared_output[13] = shared_output[11].clone();
    refuse(&shared_output, "share the output");

    let mut unsafe_id = args.clone();
    unsafe_id[5] = "has space".into();
    refuse(&unsafe_id, "coordinated dataset IDs may only use");

    let mut long_ids = args.clone();
    long_ids[3] = "a".repeat(120);
    long_ids[5] = "b".repeat(120);
    refuse(&long_ids, "too long for shard file names");

    let mut sidecar_output = args.clone();
    sidecar_output[13] = format!("{}-wal", sidecar_output[11]);
    refuse(&sidecar_output, "collide with a SQLite sidecar");

    fs::create_dir_all(cluster.path("first")).unwrap();
    for leftover in [
        "first/.netflow.sqlite.abc123.publish.tmp",
        "first/.netflow.sqlite.abc123.copying",
    ] {
        let leftover = cluster.path(leftover);
        fs::write(&leftover, "kept").unwrap();
        refuse(&args, "delete every .publish.tmp and .copying file");
        assert_eq!(fs::read_to_string(&leftover).unwrap(), "kept");
        fs::remove_file(&leftover).unwrap();
    }

    for sidecar in ["-journal", "-wal", "-shm"] {
        let orphan = cluster.path(&format!("first/netflow.sqlite{sidecar}"));
        fs::create_dir_all(cluster.path("first")).unwrap();
        fs::write(&orphan, "orphan").unwrap();
        refuse(&args, "without its database");
        assert_eq!(fs::read_to_string(&orphan).unwrap(), "orphan");
        fs::remove_file(&orphan).unwrap();
    }

    let mut inside_work_dir = args.clone();
    inside_work_dir[13] = cluster.path("work/second.sqlite").display().to_string();
    refuse(&inside_work_dir, "must not be inside the work dir");
    inside_work_dir[13] = cluster.path("work").display().to_string();
    refuse(&inside_work_dir, "must not be inside the work dir");

    let mut staging_output = args.clone();
    staging_output[13] = cluster
        .path("first/.netflow.sqlite.x")
        .display()
        .to_string();
    refuse(&staging_output, "collides with the staging names");

    fs::create_dir_all(cluster.path("second")).unwrap();
    fs::write(cluster.path("second/netflow.sqlite"), "existing").unwrap();
    refuse(&args, "output already exists");
}

#[test]
fn coordinated_work_dir_defaults_beside_the_first_output() {
    let cluster = Cluster::new();
    let mut args = coordinated_args(&cluster, "nodeA");
    args.truncate(14);
    cluster.launch_ok(&as_strs(&args));

    assert!(cluster.path("first/netflow.sqlite.shards/layout").is_file());
    assert!(!cluster.path("second/netflow.sqlite.shards").exists());
    assert!(cluster.path("first/netflow.sqlite").is_file());
    assert!(cluster.path("second/netflow.sqlite").is_file());
    assert!(!cluster.path("first/.netflow.sqlite.publish.tmp").exists());
}

#[test]
fn coordinated_publish_never_replaces_an_existing_file() {
    let cluster = Cluster::new();
    let args = coordinated_args(&cluster, "nodeA");
    let second = cluster.path("second/netflow.sqlite");
    fs::create_dir_all(cluster.path("second")).unwrap();
    let failed = cluster.launch(
        &as_strs(&args),
        &[("FAKE_VERIFY_CREATES", second.to_str().unwrap())],
    );

    assert!(!failed.status.success());
    let message = stderr(&failed);
    assert!(message.contains("could not publish"), "{message}");
    assert!(message.contains("already published"), "{message}");
    assert_eq!(fs::read_to_string(&second).unwrap(), "intruder\n");
    assert_eq!(
        fs::read_to_string(cluster.path("first/netflow.sqlite")).unwrap(),
        format!("{FIRST} 2025-06-01\n")
    );
    for (dataset, output) in [(FIRST, "first"), (SECOND, "second")] {
        let staged = fs::read_dir(cluster.path(output))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.to_str().unwrap().ends_with(".publish.tmp"))
            .collect::<Vec<_>>();
        assert_eq!(staged.len(), 1, "{staged:?}");
        assert_eq!(
            fs::read_to_string(&staged[0]).unwrap(),
            format!("{dataset} 2025-06-01\n")
        );
    }

    let refused = cluster.launch(&as_strs(&args), &[]);
    assert!(stderr(&refused).contains("output already exists"));
    fs::remove_file(&second).unwrap();
    fs::remove_file(cluster.path("first/netflow.sqlite")).unwrap();
    let refused = cluster.launch(&as_strs(&args), &[]);
    assert!(stderr(&refused).contains("delete every .publish.tmp and .copying file"));

    for output in ["first", "second"] {
        for entry in fs::read_dir(cluster.path(output)).unwrap() {
            let path = entry.unwrap().path();
            if path.to_str().unwrap().ends_with(".publish.tmp") {
                fs::remove_file(path).unwrap();
            }
        }
    }
    cluster.launch_ok(&as_strs(&args));
    for (dataset, output) in [(FIRST, "first"), (SECOND, "second")] {
        assert_eq!(
            fs::read_to_string(cluster.path(&format!("{output}/netflow.sqlite"))).unwrap(),
            format!("{dataset} 2025-06-01\n")
        );
    }
}

#[test]
fn coordinated_staging_does_not_replace_a_file_that_appears_during_the_run() {
    let cluster = Cluster::new();
    let args = coordinated_args(&cluster, "nodeA");
    let foreign = cluster.path("first/.netflow.sqlite.publish.tmp");
    fs::create_dir_all(cluster.path("first")).unwrap();
    let output = cluster.launch(
        &as_strs(&args),
        &[("FAKE_VERIFY_CREATES", foreign.to_str().unwrap())],
    );

    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fs::read_to_string(&foreign).unwrap(), "intruder\n");
    assert!(cluster.path("first/netflow.sqlite").is_file());
    assert!(cluster.path("second/netflow.sqlite").is_file());
}

#[test]
fn coordinated_snapshots_cannot_replace_another_product() {
    let cluster = Cluster::new();
    let mut args = coordinated_args(&cluster, "nodeA,nodeB");
    args[3] = "A".into();
    args[5] = "A.snapshot".into();
    cluster.launch_ok(&as_strs(&args));

    for (dataset, output) in [("A", "first"), ("A.snapshot", "second")] {
        assert_eq!(
            fs::read_to_string(cluster.path(&format!("{output}/netflow.sqlite"))).unwrap(),
            format!("{dataset} 2025-06-01\n{dataset} 2025-06-02\n")
        );
    }
    for day in ["2025-06-01", "2025-06-02"] {
        let work = cluster.remote().join("work");
        let shard = format!("A+A.snapshot.{day}_{day}");
        assert!(work.join(&shard).join("A.snapshot.sqlite").is_file());
        assert!(!work.join(format!("{shard}.snapshots/A.sqlite")).exists());
        assert!(
            !work
                .join(format!("{shard}.snapshots/A.snapshot.sqlite"))
                .exists()
        );
    }
}

#[test]
fn single_dataset_ids_are_not_length_limited() {
    let cluster = Cluster::new();
    let mut args = single_args(&cluster, "nodeA", "2025-06-01", "2025-06-01");
    args[3] = "x".repeat(201);
    cluster.launch_ok(&as_strs(&args));
    assert!(cluster.path("out.sqlite").is_file());
}

#[test]
fn coordinated_first_run_keeps_files_it_did_not_create() {
    let cluster = Cluster::new();
    let args = coordinated_args(&cluster, "nodeA");
    fs::create_dir_all(cluster.path("work")).unwrap();
    for foreign in [
        format!("work/{FIRST}.merged.sqlite"),
        format!("work/.{FIRST}.merged.sqlite.Abc123.merge.tmp"),
        format!("work/{FIRST}.2025-06-01_2025-06-01.sqlite"),
    ] {
        let foreign = cluster.path(&foreign);
        fs::write(&foreign, "foreign").unwrap();
        let refused = cluster.launch(&as_strs(&args), &[]);

        assert!(!refused.status.success());
        assert!(
            stderr(&refused).contains("is not empty"),
            "{}",
            stderr(&refused)
        );
        assert_eq!(fs::read_to_string(&foreign).unwrap(), "foreign");
        assert!(!cluster.path("work/layout").exists());
        assert!(!cluster.path("netflow-db.log").exists());
        fs::remove_file(&foreign).unwrap();
    }

    let shard = cluster.path(&format!("work/{FIRST}.2025-06-01_2025-06-01.sqlite"));
    fs::write(&shard, "foreign").unwrap();
    fs::set_permissions(cluster.path("work"), fs::Permissions::from_mode(0o300)).unwrap();
    let refused = cluster.launch(&as_strs(&args), &[]);
    fs::set_permissions(cluster.path("work"), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(!refused.status.success());
    assert!(
        stderr(&refused).contains("cannot list"),
        "{}",
        stderr(&refused)
    );
    assert_eq!(fs::read_to_string(&shard).unwrap(), "foreign");
    assert!(!cluster.path("work/layout").exists());
}

#[test]
fn leftovers_of_a_longer_output_name_do_not_block_the_run() {
    let cluster = Cluster::new();
    let args = coordinated_args(&cluster, "nodeA");
    fs::create_dir_all(cluster.path("first")).unwrap();
    let other = cluster.path("first/.netflow.sqlite.daily.Abc123.publish.tmp");
    fs::write(&other, "other").unwrap();
    cluster.launch_ok(&as_strs(&args));

    assert_eq!(fs::read_to_string(&other).unwrap(), "other");
    assert!(cluster.path("first/netflow.sqlite").is_file());
}
