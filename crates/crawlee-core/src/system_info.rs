//! CPU and memory measurements behind the `SystemInfo` event, ported from
//! `@crawlee/core/system-info`.
//!
//! - **Limits from cgroups:** the CPU quota and the memory limit are read from the cgroup (v1 or
//!   v2) of the process and from its ancestors, located through `/proc/self/cgroup` and
//!   `/proc/self/mountinfo`. The tightest limit applies. Autoscaling then respects the limits of a
//!   container (or of a systemd slice) rather than those of the host.
//! - **Without cgroups:** the machine's CPU usage and total memory. In a container, this is
//!   warned about.
//!
//! Memory used is the resident set size of this process plus all its descendants (such as
//! browsers).

use std::collections::{HashMap, HashSet};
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
    /// Memory available to the process: the cgroup limit, or the machine's memory.
    pub mem_total_bytes: Option<u64>,
    /// Resident memory of this process and its descendants.
    pub mem_current_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CgroupVersion {
    V1,
    V2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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

/// The cgroup directories holding the files of one controller for the current process.
#[derive(Clone, Debug, PartialEq)]
struct CgroupController {
    version: CgroupVersion,
    /// The cgroup of the process first, then its ancestors up to the mount point. A limit on any
    /// of them applies.
    dirs: Vec<PathBuf>,
}

/// Locates the cgroup of the current process and its ancestors, instead of assuming that the
/// process sits at the root of `/sys/fs/cgroup` (`getCgroupController`). `None` when no mounted
/// hierarchy carries the controller, such as outside Linux.
fn cgroup_controller(controller: Controller) -> Option<CgroupController> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    locate_controller(controller, &cgroups, &mountinfo, Path::exists)
}

fn locate_controller(
    controller: Controller,
    cgroups: &str,
    mountinfo: &str,
    exists: impl Fn(&Path) -> bool,
) -> Option<CgroupController> {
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
        } else if controllers.split(',').any(|listed| listed == name) {
            own_v1 = Some(path);
        }
    }

    // `<id> <parent> <device> <root> <mount point> <options> [optional fields] - <type> <source> <super options>`
    let mounts: Vec<(CgroupVersion, String, String)> = mountinfo
        .lines()
        .filter_map(|line| {
            let (fields, super_fields) = line.split_once(" - ")?;
            let mut fields = fields.split(' ').skip(3);
            let (root, point) = (unescape_mount_path(fields.next()?), unescape_mount_path(fields.next()?));
            let mut super_fields = super_fields.split(' ');
            let kind = super_fields.next()?;
            let options = super_fields.nth(1).unwrap_or_default();
            match kind {
                "cgroup2" => Some((CgroupVersion::V2, root, point)),
                "cgroup" if options.split(',').any(|option| option == name) => Some((CgroupVersion::V1, root, point)),
                _ => None,
            }
        })
        .collect();

    // Hybrid systems mount the unified hierarchy too, but it might not carry the controller.
    for (version, own_path) in [(CgroupVersion::V2, own_v2), (CgroupVersion::V1, own_v1)] {
        let (Some(own_path), Some(probe_file)) = (own_path, controller.probe_file(version)) else {
            continue;
        };
        for (_, root, point) in mounts.iter().filter(|(mounted, ..)| *mounted == version) {
            // A mount can expose just a subtree; paths in `/proc/self/cgroup` then start with its root.
            let Ok(relative) = Path::new(own_path).strip_prefix(root) else {
                continue;
            };
            let mut dirs = vec![PathBuf::from(point)];
            for part in relative.components() {
                let deeper = dirs.last().expect("starts with the mount point").join(part);
                dirs.push(deeper);
            }
            dirs.reverse();
            if dirs.iter().any(|dir| exists(&dir.join(probe_file))) {
                return Some(CgroupController { version, dirs });
            }
        }
    }
    None
}

/// mountinfo escapes spaces, tabs, newlines and backslashes as octal, such as `\040`.
fn unescape_mount_path(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && let Some(octal) = bytes.get(i + 1..i + 4)
            && octal.iter().all(|b| (b'0'..=b'7').contains(b))
            && let Ok(byte) = u8::from_str_radix(std::str::from_utf8(octal).unwrap_or_default(), 8)
        {
            out.push(byte);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn is_lambda() -> bool {
    std::env::var_os("AWS_LAMBDA_FUNCTION_MEMORY_SIZE").is_some()
}

/// Whether the process runs in Docker or Kubernetes, detected like Crawlee for JS does.
pub fn is_containerized() -> bool {
    if is_lambda() {
        return false;
    }
    Path::new("/.dockerenv").exists()
        || std::fs::read_to_string("/proc/self/cgroup").is_ok_and(|content| content.contains("docker"))
        || std::env::var_os("KUBERNETES_SERVICE_HOST").is_some()
}

fn read_trimmed(path: &Path) -> std::io::Result<String> {
    Ok(std::fs::read_to_string(path)?.trim().to_owned())
}

/// The tightest memory limit on the cgroup chain. `None` when no level limits the memory to less
/// than the whole machine, which is also how cgroup v1 spells "unlimited".
fn cgroup_memory_limit(controller: &CgroupController, machine_bytes: u64) -> Option<u64> {
    let file = match controller.version {
        CgroupVersion::V1 => "memory.limit_in_bytes",
        CgroupVersion::V2 => "memory.max",
    };
    // A missing limit file, or `max`, means no limit on that level.
    let limit =
        controller.dirs.iter().filter_map(|dir| read_trimmed(&dir.join(file)).ok()?.parse::<u64>().ok()).min()?;
    (limit < machine_bytes).then_some(limit)
}

/// CPU quota of one cgroup as the number of cores it may use; `None` when unlimited.
fn cgroup_cpu_quota(version: CgroupVersion, dir: &Path) -> std::io::Result<Option<f64>> {
    match version {
        CgroupVersion::V1 => {
            let quota: i64 = read_trimmed(&dir.join("cpu.cfs_quota_us"))?.parse().map_err(std::io::Error::other)?;
            if quota == -1 {
                return Ok(None);
            }
            let period: f64 = read_trimmed(&dir.join("cpu.cfs_period_us"))?.parse().map_err(std::io::Error::other)?;
            Ok(Some(quota as f64 / period))
        }
        CgroupVersion::V2 => {
            let max = read_trimmed(&dir.join("cpu.max"))?;
            let mut parts = max.split_whitespace();
            let quota = parts.next().unwrap_or("max");
            if quota == "max" {
                return Ok(None);
            }
            let quota: f64 = quota.parse().map_err(std::io::Error::other)?;
            let period: f64 = parts.next().unwrap_or("100000").parse().map_err(std::io::Error::other)?;
            Ok(Some(quota / period))
        }
    }
}

/// The tightest CPU allowance on the cgroup chain, starting from the CPUs the process may run on,
/// and the level of the chain it comes from (0 for the process cgroup).
fn cgroup_cpu_limit(controller: &CgroupController, allowed_cpus: f64) -> std::io::Result<(f64, usize)> {
    let mut limit = (allowed_cpus, 0);
    for (level, dir) in controller.dirs.iter().enumerate() {
        // A level without a readable quota does not limit.
        let Ok(Some(allowance)) = cgroup_cpu_quota(controller.version, dir) else {
            continue;
        };
        if allowance < limit.0 {
            limit = (allowance, level);
        }
    }
    Ok(limit)
}

/// The number of CPUs in `Cpus_allowed_list` of `/proc/self/status`, as narrowed by a cpuset.
/// Unlike the available parallelism, it ignores the cgroup CPU quota.
fn allowed_cpu_count(status: &str) -> Option<usize> {
    let list = status.lines().find_map(|line| line.strip_prefix("Cpus_allowed_list:"))?.trim();
    let mut count = 0;
    for range in list.split(',') {
        let (first, last) = range.split_once('-').unwrap_or((range, range));
        let (first, last): (usize, usize) = (first.parse().ok()?, last.parse().ok()?);
        count += last.checked_sub(first)? + 1;
    }
    Some(count)
}

/// CPU time used by the cgroup, in nanoseconds.
fn cgroup_cpu_usage(version: CgroupVersion, dir: &Path) -> std::io::Result<f64> {
    match version {
        CgroupVersion::V1 => read_trimmed(&dir.join("cpuacct.usage"))?.parse().map_err(std::io::Error::other),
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
    /// The cgroup the container time was read from. Counters of different cgroups are not
    /// comparable, such as after the tightest quota moved to another level.
    dir: PathBuf,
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
    /// Located once, as in JS.
    controllers: HashMap<Controller, Option<CgroupController>>,
    warned: HashSet<&'static str>,
}

impl std::fmt::Debug for SystemInfoSampler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SystemInfoSampler").field("containerized", &self.containerized).finish_non_exhaustive()
    }
}

impl SystemInfoSampler {
    /// `containerized: None` detects it with [`is_containerized`].
    pub fn new(containerized: Option<bool>, max_used_cpu_ratio: f64) -> Self {
        SystemInfoSampler {
            system: System::new(),
            pid: sysinfo::get_current_pid().ok(),
            containerized: containerized.unwrap_or_else(is_containerized),
            max_used_cpu_ratio,
            clock_ticks_per_second: None,
            previous_cgroup_sample: CgroupCpuSample::default(),
            controllers: HashMap::new(),
            warned: HashSet::new(),
        }
    }

    fn controller(&mut self, controller: Controller) -> Option<CgroupController> {
        self.controllers.entry(controller).or_insert_with(|| cgroup_controller(controller)).clone()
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

    /// The usage against the tightest CPU limit on the cgroup chain of the process, or the host's
    /// usage when nothing narrower than the machine limits it (`getCurrentCpuTicksV2`).
    fn cpu_usage_ratio(&mut self) -> f64 {
        let Some(cgroup) = self.controller(Controller::Cpu) else {
            if self.containerized {
                self.warn_once(
                    "cpu-cgroup",
                    "Your environment is containerized, but your system does not support cgroups. If you're running \
                     containers with limited CPU, CPU autoscaling will not work properly.",
                );
            }
            return self.host_cpu_ratio();
        };
        match self.cgroup_cpu_ratio(&cgroup) {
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

    fn cgroup_cpu_ratio(&mut self, cgroup: &CgroupController) -> std::io::Result<Option<f64>> {
        let ticks = *self.clock_ticks_per_second.get_or_insert_with(clock_ticks_per_second);
        let (system, host_cores) = system_cpu_usage(ticks)?;
        let allowed_cpus = std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| allowed_cpu_count(&status))
            .unwrap_or(host_cores);
        let (allowance, level) = cgroup_cpu_limit(cgroup, allowed_cpus as f64)?;
        if allowance >= host_cores as f64 {
            return Ok(None);
        }

        // The usage is measured where the limit applies; cgroup v1 can mount cpuacct apart from cpu.
        let usage_dirs = match cgroup.version {
            CgroupVersion::V1 => self.controller(Controller::CpuAcct).map(|cpuacct| cpuacct.dirs),
            CgroupVersion::V2 => Some(cgroup.dirs.clone()),
        };
        let dir = usage_dirs
            .and_then(|dirs| dirs.into_iter().nth(level))
            .ok_or_else(|| std::io::Error::other("cgroup cpu usage not available"))?;
        let sample = CgroupCpuSample { container: cgroup_cpu_usage(cgroup.version, &dir)?, system, dir };
        if sample.dir != self.previous_cgroup_sample.dir {
            self.previous_cgroup_sample = CgroupCpuSample { dir: sample.dir.clone(), ..CgroupCpuSample::default() };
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
            ProcessRefreshKind::nothing().with_memory(),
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

    /// Memory available to the process: the Lambda or cgroup limit, or the machine's memory.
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
            Some(cgroup) => {
                if let Some(limit) = cgroup_memory_limit(&cgroup, host_total) {
                    return Some(limit);
                }
            }
            None if self.containerized => self.warn_once(
                "memory-cgroup",
                "Failed to read the cgroup memory limits, falling back to the host memory. If you're running \
                 containers with limited memory, memory autoscaling will not work properly. Cause: cgroup not \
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

    fn write(dir: &Path, file: &str, content: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join(file), content).unwrap();
    }

    /// The cgroup of the process and its ancestors up to the mount point, deepest first, found
    /// from `/proc/self/cgroup` and `/proc/self/mountinfo` (#4347 of Crawlee for JS).
    #[test]
    fn locates_the_cgroup_of_the_process_and_its_ancestors() {
        let mountinfo = "\
            25 30 0:23 / /sys/fs/my\\040cgroup rw,nosuid shared:9 - cgroup2 cgroup2 rw,nsdelegate\n\
            26 30 0:24 / /proc rw - proc proc rw\n";
        let cgroups = "0::/system.slice/app.service\n";
        let exists = |path: &Path| path == Path::new("/sys/fs/my cgroup/system.slice/memory.current");

        let found = locate_controller(Controller::Memory, cgroups, mountinfo, exists).unwrap();
        assert_eq!(found.version, CgroupVersion::V2);
        assert_eq!(
            found.dirs,
            ["/sys/fs/my cgroup/system.slice/app.service", "/sys/fs/my cgroup/system.slice", "/sys/fs/my cgroup"]
                .map(PathBuf::from)
        );
        assert!(locate_controller(Controller::Memory, cgroups, mountinfo, |_| false).is_none());
        // cpuacct exists in cgroup v1 only.
        assert!(locate_controller(Controller::CpuAcct, cgroups, mountinfo, |_| true).is_none());
    }

    /// A cgroup v1 controller of its own, mounted with only a subtree (as in a container).
    #[test]
    fn locates_a_cgroup_v1_controller_mounted_with_a_subtree() {
        let mountinfo = "\
            40 35 0:30 /docker/abc /sys/fs/cgroup/cpu,cpuacct ro - cgroup cgroup rw,cpu,cpuacct\n\
            41 35 0:31 /docker/abc /sys/fs/cgroup/memory ro - cgroup cgroup rw,memory\n";
        let cgroups = "5:memory:/docker/abc\n4:cpu,cpuacct:/docker/abc/inner\n1:name=systemd:/docker/abc\n";

        let cpu = locate_controller(Controller::Cpu, cgroups, mountinfo, |_| true).unwrap();
        assert_eq!(cpu.version, CgroupVersion::V1);
        assert_eq!(cpu.dirs, ["/sys/fs/cgroup/cpu,cpuacct/inner", "/sys/fs/cgroup/cpu,cpuacct"].map(PathBuf::from));
        let memory = locate_controller(Controller::Memory, cgroups, mountinfo, |_| true).unwrap();
        assert_eq!(memory.dirs, [PathBuf::from("/sys/fs/cgroup/memory")]);
        // A cgroup outside the mounted subtree is not found there.
        let outside = "5:memory:/other\n";
        assert!(locate_controller(Controller::Memory, outside, mountinfo, |_| true).is_none());
    }

    #[test]
    fn the_tightest_memory_limit_on_the_chain_applies() {
        let root = tempfile::tempdir().unwrap();
        let (leaf, parent, top) = (root.path().join("a/b"), root.path().join("a"), root.path().to_owned());
        write(&leaf, "memory.max", "max\n");
        write(&parent, "memory.max", "2147483648\n");
        write(&top, "memory.max", "4294967296\n");
        let controller = CgroupController { version: CgroupVersion::V2, dirs: vec![leaf.clone(), parent, top] };
        assert_eq!(cgroup_memory_limit(&controller, 16 << 30), Some(2 << 30));
        // A limit covering the whole machine restricts nothing.
        assert_eq!(cgroup_memory_limit(&controller, 1 << 30), None);

        // cgroup v1 spells "unlimited" as a huge number; a missing file is no limit either.
        write(&leaf, "memory.limit_in_bytes", "9223372036854771712\n");
        let v1 = CgroupController { version: CgroupVersion::V1, dirs: vec![leaf, root.path().join("missing")] };
        assert_eq!(cgroup_memory_limit(&v1, 16 << 30), None);
    }

    #[test]
    fn the_tightest_cpu_quota_on_the_chain_applies() {
        let root = tempfile::tempdir().unwrap();
        let (leaf, parent, top) = (root.path().join("a/b"), root.path().join("a"), root.path().to_owned());
        write(&leaf, "cpu.max", "max 100000\n");
        write(&parent, "cpu.max", "150000 100000\n");
        write(&top, "cpu.max", "300000 100000\n");
        let controller = CgroupController { version: CgroupVersion::V2, dirs: vec![leaf, parent, top] };
        assert_eq!(cgroup_cpu_limit(&controller, 8.0).unwrap(), (1.5, 1));
        // A cpuset narrower than every quota is the limit, measured on the process cgroup.
        assert_eq!(cgroup_cpu_limit(&controller, 1.0).unwrap(), (1.0, 0));
    }

    #[test]
    fn counts_the_cpus_the_process_may_run_on() {
        let status = "Name:\tcargo\nCpus_allowed:\tff\nCpus_allowed_list:\t0-3,8,10-11\nMems_allowed:\t1\n";
        assert_eq!(allowed_cpu_count(status), Some(7));
        assert_eq!(allowed_cpu_count("Name:\tcargo\n"), None);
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
