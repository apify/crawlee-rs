//! CPU and memory measurements behind the `SystemInfo` event, ported from
//! `@crawlee/core/system-info`.
//!
//! - **Limits:** the tightest cgroup (v1 or v2) CPU quota and memory limit of the process and its
//!   ancestors, found through `/proc/self/cgroup` and `/proc/self/mountinfo`, and the CPUs a
//!   cpuset allows. Autoscaling then respects the limits of the container rather than of the
//!   host. Without a limit narrower than the machine, the machine's CPU usage and total memory.
//!
//! Memory used is the resident set size of this process plus all its descendants (such as
//! browsers).

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

/// One measurement, the payload of [`Event::SystemInfo`](crate::events::Event::SystemInfo).
#[derive(Clone, Debug, PartialEq)]
pub struct SystemInfo {
    pub created_at: DateTime<Utc>,
    /// CPU usage in percent of what the process may use (all cores, or the cgroup quota).
    pub cpu_current_usage: f64,
    /// Usage above [`Configuration::max_used_cpu_ratio`](crate::Configuration::max_used_cpu_ratio).
    pub is_cpu_overloaded: bool,
    /// Memory available to the process: the container limit, or the machine's memory.
    pub mem_total_bytes: Option<u64>,
    /// Resident memory of this process and its descendants.
    pub mem_current_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CgroupVersion {
    V1,
    V2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Controller {
    Memory,
    Cpu,
    /// cgroup v1 can mount it apart from `cpu`; v2 has no such controller.
    CpuAcct,
}

impl Controller {
    fn name(self) -> &'static str {
        match self {
            Controller::Memory => "memory",
            Controller::Cpu => "cpu",
            Controller::CpuAcct => "cpuacct",
        }
    }

    /// A file that exists only where the hierarchy carries the controller.
    fn probe_file(self, version: CgroupVersion) -> Option<&'static str> {
        match (self, version) {
            (Controller::Memory, CgroupVersion::V1) => Some("memory.usage_in_bytes"),
            (Controller::Memory, CgroupVersion::V2) => Some("memory.current"),
            (Controller::Cpu, CgroupVersion::V1) => Some("cpu.cfs_quota_us"),
            (Controller::Cpu, CgroupVersion::V2) => Some("cpu.max"),
            (Controller::CpuAcct, CgroupVersion::V1) => Some("cpuacct.usage"),
            (Controller::CpuAcct, CgroupVersion::V2) => None,
        }
    }
}

/// The cgroup directories holding the files of one controller for this process.
#[derive(Clone, Debug, PartialEq)]
struct CgroupController {
    version: CgroupVersion,
    /// The cgroup of the process first, then its ancestors up to the mount point. A limit on any
    /// of them applies.
    dirs: Vec<PathBuf>,
}

/// Locates the cgroup of this process and its ancestors from `/proc/self/cgroup` and
/// `/proc/self/mountinfo`, rather than assuming the process sits at the root of
/// `/sys/fs/cgroup`. `None` when no mounted hierarchy carries the controller, e.g. outside Linux.
fn locate_controller(controller: Controller) -> Option<CgroupController> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let mount_info = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    find_controller(controller, &cgroups, &mount_info)
}

fn find_controller(controller: Controller, cgroups: &str, mount_info: &str) -> Option<CgroupController> {
    let name = controller.name();
    // `<id>:<controllers>:<path>`; the unified (v2) hierarchy lists no controllers.
    let (mut own_v1, mut own_v2) = (None, None);
    for line in cgroups.lines() {
        let mut parts = line.splitn(3, ':');
        let (Some(id), Some(controllers), Some(path)) = (parts.next(), parts.next(), parts.next()) else {
            continue;
        };
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) || path.is_empty() {
            continue;
        }
        if controllers.is_empty() {
            own_v2 = Some(path);
        } else if controllers.split(',').any(|c| c == name) {
            own_v1 = Some(path);
        }
    }

    // `<id> <parent> <device> <root> <mount point> <options> [optional fields] - <type> <source> <super options>`
    let mounts: Vec<(CgroupVersion, String, String)> = mount_info
        .lines()
        .filter_map(|line| {
            let (fields, super_fields) = line.split_once(" - ")?;
            let fields: Vec<&str> = fields.split(' ').collect();
            let (root, point) = (unescape_mount_path(fields.get(3)?), unescape_mount_path(fields.get(4)?));
            let mut super_fields = super_fields.split(' ');
            let kind = super_fields.next()?;
            let options = super_fields.nth(1).unwrap_or("");
            match kind {
                "cgroup2" => Some((CgroupVersion::V2, root, point)),
                "cgroup" if options.split(',').any(|o| o == name) => Some((CgroupVersion::V1, root, point)),
                _ => None,
            }
        })
        .collect();

    // Hybrid systems mount the unified hierarchy too, but it might not carry the controller.
    for (version, own_path) in [(CgroupVersion::V2, own_v2), (CgroupVersion::V1, own_v1)] {
        let (Some(own_path), Some(probe_file)) = (own_path, controller.probe_file(version)) else {
            continue;
        };
        for (_, root, point) in mounts.iter().filter(|(v, _, _)| *v == version) {
            // A mount can expose just a subtree; paths in `/proc/self/cgroup` then start with its root.
            let Ok(relative) = Path::new(own_path).strip_prefix(root) else {
                continue;
            };
            let mut dirs = vec![PathBuf::from(point)];
            for part in relative.components() {
                let deeper = dirs[0].join(part);
                dirs.insert(0, deeper);
            }
            if dirs.iter().any(|dir| dir.join(probe_file).exists()) {
                return Some(CgroupController { version, dirs });
            }
        }
    }
    None
}

/// mountinfo escapes spaces, tabs, newlines and backslashes as octal, e.g. `\040`.
fn unescape_mount_path(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 4 <= bytes.len()
            && bytes[i + 1..i + 4].iter().all(|b| (b'0'..=b'7').contains(b))
            && let Ok(value) = u8::from_str_radix(&path[i + 1..i + 4], 8)
        {
            out.push(value);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Whether an environment variable is set, and not empty (JS tests it for truthiness).
fn env_is_set(name: &str) -> bool {
    std::env::var_os(name).is_some_and(|value| !value.is_empty())
}

fn is_lambda() -> bool {
    env_is_set("AWS_LAMBDA_FUNCTION_MEMORY_SIZE")
}

/// Whether the process runs in Docker or Kubernetes, detected like Crawlee for JS does.
pub(crate) fn is_containerized() -> bool {
    if is_lambda() {
        return false;
    }
    Path::new("/.dockerenv").exists()
        || std::fs::read_to_string("/proc/self/cgroup").is_ok_and(|content| content.contains("docker"))
        || env_is_set("KUBERNETES_SERVICE_HOST")
}

fn read_trimmed(path: &Path) -> std::io::Result<String> {
    Ok(std::fs::read_to_string(path)?.trim().to_owned())
}

fn parse<T: std::str::FromStr>(value: &str) -> std::io::Result<T>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|err: T::Err| std::io::Error::other(format!("{value:?}: {err}")))
}

/// The tightest memory limit on the cgroup chain; `None` when none is narrower than the machine
/// (`host_total`). A missing limit file or `max` means no limit on that level; a limit covering
/// the whole machine restricts nothing, which is also how cgroup v1 spells "unlimited".
fn cgroup_memory_limit(controller: &CgroupController, host_total: u64) -> Option<u64> {
    let file = match controller.version {
        CgroupVersion::V1 => "memory.limit_in_bytes",
        CgroupVersion::V2 => "memory.max",
    };
    controller
        .dirs
        .iter()
        .filter_map(|dir| read_trimmed(&dir.join(file)).ok()?.parse::<u64>().ok())
        .min()
        .filter(|&limit| limit < host_total)
}

/// The CPU quota of a cgroup as cores; `None` when unlimited.
fn cgroup_cpu_allowance(version: CgroupVersion, dir: &Path) -> std::io::Result<Option<f64>> {
    match version {
        CgroupVersion::V1 => {
            let quota: i64 = parse(&read_trimmed(&dir.join("cpu.cfs_quota_us"))?)?;
            if quota == -1 {
                return Ok(None);
            }
            let period: f64 = parse(&read_trimmed(&dir.join("cpu.cfs_period_us"))?)?;
            Ok(Some(quota as f64 / period))
        }
        CgroupVersion::V2 => {
            let max = read_trimmed(&dir.join("cpu.max"))?;
            let mut parts = max.split_whitespace();
            let quota = parts.next().unwrap_or("max");
            if quota == "max" {
                return Ok(None);
            }
            let quota: f64 = parse(quota)?;
            let period: f64 = parse(parts.next().unwrap_or("100000"))?;
            Ok(Some(quota / period))
        }
    }
}

/// CPU time used by a cgroup, in nanoseconds.
fn cgroup_cpu_usage(version: CgroupVersion, dir: &Path) -> std::io::Result<f64> {
    match version {
        CgroupVersion::V1 => parse(&read_trimmed(&dir.join("cpuacct.usage"))?),
        CgroupVersion::V2 => {
            let stat = std::fs::read_to_string(dir.join("cpu.stat"))?;
            let usec = stat
                .lines()
                .find_map(|line| line.strip_prefix("usage_usec "))
                .and_then(|value| value.trim().parse::<f64>().ok())
                .unwrap_or(0.0);
            Ok(usec * 1000.0)
        }
    }
}

/// The CPUs the process can run on, as narrowed by a cpuset (`Cpus_allowed_list` of
/// `/proc/self/status`); unlike the available parallelism, this ignores the CPU quota.
fn allowed_cpu_count(status: &str) -> Option<usize> {
    let list = status.lines().find_map(|line| line.strip_prefix("Cpus_allowed_list:"))?.trim();
    list.split(',')
        .map(|range| {
            let (first, last) = range.split_once('-').unwrap_or((range, range));
            Some(last.trim().parse::<usize>().ok()? + 1 - first.trim().parse::<usize>().ok()?)
        })
        .sum()
}

/// CPU time of the whole system (user through softirq), in nanoseconds, and the number of the
/// host's online cores (the `cpuN` lines, as `os.cpus()` counts them).
fn system_cpu_usage(clock_ticks_per_second: f64) -> std::io::Result<(f64, usize)> {
    parse_proc_stat(&std::fs::read_to_string("/proc/stat")?, clock_ticks_per_second)
}

fn parse_proc_stat(stat: &str, clock_ticks_per_second: f64) -> std::io::Result<(f64, usize)> {
    let line = stat
        .lines()
        .find(|line| line.starts_with("cpu "))
        .ok_or_else(|| std::io::Error::other("no cpu line in /proc/stat"))?;
    let ticks: f64 = line.split_whitespace().skip(1).take(7).filter_map(|v| v.parse::<f64>().ok()).sum();
    let cores = stat
        .lines()
        .filter(|line| line.strip_prefix("cpu").is_some_and(|rest| rest.starts_with(|c: char| c.is_ascii_digit())))
        .count();
    Ok((ticks * 1e9 / clock_ticks_per_second, cores.max(1)))
}

/// The container's CPU usage against its allowance. Its share of the host's time is scaled by the
/// host's cores, not by the parallelism available to the process, which the quota already limits.
fn container_cpu_ratio(container_delta: f64, system_delta: f64, host_cores: usize, allowance: f64) -> f64 {
    container_delta / system_delta * host_cores as f64 / allowance
}

fn clock_ticks_per_second() -> f64 {
    std::process::Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or(100.0)
}

#[derive(Default)]
struct CgroupCpuSample {
    container: f64,
    system: f64,
}

/// Takes [`SystemInfo`] measurements. CPU usage is measured between two calls, so the sampler
/// keeps the previous sample.
pub struct SystemInfoSampler {
    system: System,
    pid: Option<Pid>,
    containerized: bool,
    max_used_cpu_ratio: f64,
    clock_ticks_per_second: Option<f64>,
    previous_cgroup_sample: CgroupCpuSample,
    /// The cgroup the previous sample was taken from: the counters of different cgroups are not
    /// comparable.
    previous_sample_dir: Option<PathBuf>,
    /// The located controllers, looked up once.
    controllers: Vec<(Controller, Option<CgroupController>)>,
    warned: HashSet<&'static str>,
}

impl std::fmt::Debug for SystemInfoSampler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SystemInfoSampler").field("containerized", &self.containerized).finish_non_exhaustive()
    }
}

impl SystemInfoSampler {
    /// `containerized: None` detects it (from `/.dockerenv`, `/proc/self/cgroup` and `KUBERNETES_SERVICE_HOST`, as `isContainerized()` in JS).
    pub fn new(containerized: Option<bool>, max_used_cpu_ratio: f64) -> Self {
        SystemInfoSampler {
            system: System::new(),
            pid: sysinfo::get_current_pid().ok(),
            containerized: containerized.unwrap_or_else(is_containerized),
            max_used_cpu_ratio,
            clock_ticks_per_second: None,
            previous_cgroup_sample: CgroupCpuSample::default(),
            previous_sample_dir: None,
            controllers: Vec::new(),
            warned: HashSet::new(),
        }
    }

    fn warn_once(&mut self, key: &'static str, message: &str) {
        if self.warned.insert(key) {
            tracing::warn!("{message}");
        }
    }

    pub fn sample(&mut self) -> SystemInfo {
        let cpu_ratio = self.cpu_usage_ratio();
        let (mem_total_bytes, mem_current_bytes) = self.memory();
        SystemInfo {
            created_at: Utc::now(),
            cpu_current_usage: cpu_ratio * 100.0,
            is_cpu_overloaded: cpu_ratio > self.max_used_cpu_ratio,
            mem_total_bytes,
            mem_current_bytes,
        }
    }

    fn host_cpu_ratio(&mut self) -> f64 {
        self.system.refresh_cpu_usage();
        f64::from(self.system.global_cpu_usage()) / 100.0
    }

    fn controller(&mut self, controller: Controller) -> Option<CgroupController> {
        if let Some((_, found)) = self.controllers.iter().find(|(c, _)| *c == controller) {
            return found.clone();
        }
        let found = locate_controller(controller);
        self.controllers.push((controller, found.clone()));
        found
    }

    /// The CPU usage against the tightest cgroup limit of the process and its ancestors, or of
    /// the host when there is none.
    fn cpu_usage_ratio(&mut self) -> f64 {
        let Some(controller) = self.controller(Controller::Cpu) else {
            if self.containerized {
                self.warn_once(
                    "cpu-cgroup",
                    "Your environment is containerized, but your system does not support cgroups. If you're running \
                     containers with limited CPU, CPU autoscaling will not work properly.",
                );
            }
            return self.host_cpu_ratio();
        };
        match self.cgroup_cpu_ratio(&controller) {
            Ok(Some(ratio)) => ratio,
            // No limit narrower than the machine: the host's load is the one that matters.
            Ok(None) => self.host_cpu_ratio(),
            Err(err) => {
                self.warn_once(
                    "cpu-failed",
                    &format!("CPU snapshot failed, falling back to bare-metal metrics. Cause: {err}"),
                );
                self.host_cpu_ratio()
            }
        }
    }

    fn cgroup_cpu_ratio(&mut self, controller: &CgroupController) -> std::io::Result<Option<f64>> {
        let ticks = *self.clock_ticks_per_second.get_or_insert_with(clock_ticks_per_second);
        let (system, host_cores) = system_cpu_usage(ticks)?;
        // The tightest quota on the chain applies. The CPUs available to the process (a cpuset)
        // can narrow it further.
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        let mut allowance = allowed_cpu_count(&status).unwrap_or(host_cores) as f64;
        let mut limit_level = 0;
        for (level, dir) in controller.dirs.iter().enumerate() {
            if let Ok(Some(quota)) = cgroup_cpu_allowance(controller.version, dir)
                && quota < allowance
            {
                allowance = quota;
                limit_level = level;
            }
        }
        if allowance >= host_cores as f64 {
            return Ok(None);
        }
        // The usage is measured where the limit applies; cgroup v1 can mount cpuacct apart.
        let usage_dirs = match controller.version {
            CgroupVersion::V1 => self.controller(Controller::CpuAcct).map(|c| c.dirs),
            CgroupVersion::V2 => Some(controller.dirs.clone()),
        };
        let usage_dir = usage_dirs
            .and_then(|dirs| dirs.into_iter().nth(limit_level))
            .ok_or_else(|| std::io::Error::other("cgroup cpu usage not available"))?;
        let sample = CgroupCpuSample { container: cgroup_cpu_usage(controller.version, &usage_dir)?, system };
        if self.previous_sample_dir.as_ref() != Some(&usage_dir) {
            self.previous_cgroup_sample = CgroupCpuSample::default();
            self.previous_sample_dir = Some(usage_dir);
        }
        let container_delta = sample.container - self.previous_cgroup_sample.container;
        let system_delta = sample.system - self.previous_cgroup_sample.system;
        self.previous_cgroup_sample = sample;
        if system_delta <= 0.0 {
            return Ok(Some(0.0));
        }
        Ok(Some(container_cpu_ratio(container_delta, system_delta, host_cores, allowance)))
    }

    /// Resident memory of this process and all its descendants.
    fn process_tree_memory(&mut self) -> Option<u64> {
        let pid = self.pid?;
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            // On Linux, threads would be listed as child processes, each with the memory of the process.
            ProcessRefreshKind::nothing().with_memory().without_tasks(),
        );
        let processes = self.system.processes();
        let mut tree: HashSet<Pid> = HashSet::from([pid]);
        // Parents come before children only by chance, so repeat until no process joins the tree.
        loop {
            let before = tree.len();
            for (child, process) in processes {
                if process.parent().is_some_and(|parent| tree.contains(&parent)) {
                    tree.insert(*child);
                }
            }
            if tree.len() == before {
                break;
            }
        }
        Some(tree.iter().filter_map(|pid| processes.get(pid)).map(|process| process.memory()).sum())
    }

    fn memory(&mut self) -> (Option<u64>, Option<u64>) {
        let used = self.process_tree_memory();
        (self.total_memory(), used)
    }

    /// Memory available to the process: the Lambda limit, the tightest cgroup limit of the
    /// process and its ancestors, or the machine's memory.
    pub fn total_memory(&mut self) -> Option<u64> {
        self.system.refresh_memory();
        let host_total = self.system.total_memory();

        if is_lambda() {
            let total = std::env::var("AWS_LAMBDA_FUNCTION_MEMORY_SIZE")
                .ok()
                .and_then(|mb| mb.parse::<u64>().ok())
                .map(|mb| mb * 1_000_000);
            return total;
        }
        match self.controller(Controller::Memory) {
            Some(controller) => {
                if let Some(limit) = cgroup_memory_limit(&controller, host_total) {
                    return Some(limit);
                }
            }
            None if self.containerized => self.warn_once(
                "memory-cgroup",
                "Failed to read the cgroup memory limits, falling back to the host memory. If you're running \
                 containers with limited memory, memory auto-scaling will not work properly.\n\nCause: cgroup not \
                 available",
            ),
            None => {}
        }
        Some(host_total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each thread would count as a process of the same memory.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_memory_of_a_process_is_counted_once_whatever_its_threads() {
        let (release, threads) = (std::sync::Arc::new(std::sync::Barrier::new(9)), 8);
        let threads: Vec<_> = (0..threads)
            .map(|_| {
                let release = release.clone();
                std::thread::spawn(move || {
                    release.wait();
                })
            })
            .collect();
        let used = SystemInfoSampler::new(None, 1.0).process_tree_memory().unwrap();
        release.wait();
        threads.into_iter().for_each(|thread| thread.join().unwrap());
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let resident = status.lines().find_map(|line| line.strip_prefix("VmRSS:")).unwrap();
        let resident: u64 = resident.trim().trim_end_matches(" kB").parse().unwrap();
        assert!(used < resident * 1024 * 2, "{used} of {resident} kB");
    }

    /// Like `os.cpus().length` in JS, the container's share of the host is scaled by the host's
    /// cores, not by the (quota-limited) parallelism available to the process.
    #[test]
    fn proc_stat_gives_the_system_time_and_the_host_cores() {
        let stat = "cpu  100 0 100 800 0 0 0 7 0 0\ncpu0 50 0 50 400 0 0 0 0 0 0\n\
                    cpu1 50 0 50 400 0 0 0 0 0 0\nintr 1 2 3\nctxt 4\n";
        let (nanos, cores) = parse_proc_stat(stat, 100.0).unwrap();
        assert_eq!(nanos, 1000.0 * 1e7, "user through softirq, steal excluded");
        assert_eq!(cores, 2);
        // A container using one core of a 2-core host, with an allowance of 1 core, is at 100 %.
        assert_eq!(container_cpu_ratio(1.0, 2.0, cores, 1.0), 1.0);
    }

    /// Writes `files` (path, content) under `root`.
    fn write(root: &Path, files: &[(&str, &str)]) {
        for (path, content) in files {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
    }

    fn mount_line(root: &str, point: &Path, kind: &str, options: &str) -> String {
        format!("30 23 0:26 {root} {} rw,nosuid shared:4 - {kind} cgroup {options}\n", point.display())
    }

    /// The process cgroup and its ancestors, found through `/proc/self/cgroup` and mountinfo:
    /// the tightest limit on the chain applies.
    #[test]
    fn the_cgroup_chain_of_the_process_is_found() {
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("cg");
        write(
            &mount,
            &[
                ("memory.current", "1"),
                ("slice/memory.max", "4000"),
                ("slice/memory.current", "1"),
                ("slice/job/memory.max", "max"),
                ("slice/job/memory.current", "1"),
            ],
        );
        let mount_info = format!(
            "{}{}",
            mount_line("/", Path::new("/proc"), "proc", "rw"),
            mount_line("/", &mount, "cgroup2", "rw")
        );
        let found = find_controller(Controller::Memory, "0::/slice/job\n", &mount_info).unwrap();
        assert_eq!(found.version, CgroupVersion::V2);
        assert_eq!(found.dirs, [mount.join("slice/job"), mount.join("slice"), mount.clone()]);
        assert_eq!(cgroup_memory_limit(&found, 8000), Some(4000), "the ancestor's limit");
        assert_eq!(cgroup_memory_limit(&found, 3000), None, "a limit covering the machine restricts nothing");

        // A mount exposing only a subtree: the paths start with its root.
        let found = find_controller(
            Controller::Memory,
            "0::/slice/job\n",
            &mount_line("/slice", &mount.join("slice"), "cgroup2", "rw"),
        )
        .unwrap();
        assert_eq!(found.dirs, [mount.join("slice/job"), mount.join("slice")]);

        // No hierarchy carries the controller.
        assert_eq!(find_controller(Controller::Cpu, "0::/slice/job\n", &mount_info), None);
    }

    #[test]
    fn a_v1_controller_and_an_escaped_mount_point() {
        let dir = tempfile::tempdir().unwrap();
        let mount = dir.path().join("cpu acct");
        write(&mount, &[("docker/x/cpu.cfs_quota_us", "50000"), ("docker/x/cpu.cfs_period_us", "100000")]);
        let escaped = mount.display().to_string().replace(' ', "\\040");
        let mount_info = format!(
            "{}{}",
            mount_line("/", Path::new("/elsewhere"), "cgroup", "rw,memory"),
            mount_line("/", Path::new(&escaped), "cgroup", "rw,cpu,cpuacct")
        );
        let cgroups = "5:memory:/docker/x\n4:cpu,cpuacct:/docker/x\n0::/\n";
        let found = find_controller(Controller::Cpu, cgroups, &mount_info).unwrap();
        assert_eq!(found.version, CgroupVersion::V1);
        assert_eq!(found.dirs[0], mount.join("docker/x"));
        assert_eq!(cgroup_cpu_allowance(found.version, &found.dirs[0]).unwrap(), Some(0.5));
    }

    #[test]
    fn the_cpus_a_cpuset_allows_are_counted() {
        assert_eq!(allowed_cpu_count("Name:\tx\nCpus_allowed_list:\t0-3,8\n"), Some(5));
        assert_eq!(allowed_cpu_count("Cpus_allowed_list:\t2\n"), Some(1));
        assert_eq!(allowed_cpu_count("Name:\tx\n"), None);
    }

    #[test]
    fn samples_this_process() {
        let mut sampler = SystemInfoSampler::new(Some(false), 0.95);
        let first = sampler.sample();
        let second = sampler.sample();
        let used = second.mem_current_bytes.expect("the process memory is readable");
        assert!(used > 1 << 20, "a test process uses more than 1 MiB: {used}");
        assert!(second.mem_total_bytes.unwrap() > used);
        for info in [first, second] {
            assert!((0.0..=100.0).contains(&info.cpu_current_usage), "{info:?}");
        }
    }
}
