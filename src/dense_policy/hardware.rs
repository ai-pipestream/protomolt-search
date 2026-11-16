//! The hardware a policy's speed evidence was measured on: the one host
//! profile every shard shares. The shard count is not part of it, so a
//! homogeneous replica keeps the policy while a mixed fleet never does.

use prost::Message;

use crate::pb::DenseHostProfile;

/// The SIMD features the dense kernels dispatch on, detected at runtime.
fn simd_features() -> Vec<String> {
    let mut features: Vec<&str> = Vec::new();
    #[cfg(target_arch = "x86_64")]
    {
        let detected = [
            ("avx2", std::arch::is_x86_feature_detected!("avx2")),
            ("fma", std::arch::is_x86_feature_detected!("fma")),
            ("avx512f", std::arch::is_x86_feature_detected!("avx512f")),
            ("avx512bw", std::arch::is_x86_feature_detected!("avx512bw")),
            (
                "avx512vbmi",
                std::arch::is_x86_feature_detected!("avx512vbmi"),
            ),
            (
                "avx512vnni",
                std::arch::is_x86_feature_detected!("avx512vnni"),
            ),
        ];
        features.extend(detected.iter().filter(|(_, on)| *on).map(|(name, _)| *name));
    }
    #[cfg(all(target_arch = "aarch64", target_os = "linux"))]
    {
        let detected = [
            ("neon", std::arch::is_aarch64_feature_detected!("neon")),
            (
                "dotprod",
                std::arch::is_aarch64_feature_detected!("dotprod"),
            ),
            ("i8mm", std::arch::is_aarch64_feature_detected!("i8mm")),
            ("fp16", std::arch::is_aarch64_feature_detected!("fp16")),
            ("sve", std::arch::is_aarch64_feature_detected!("sve")),
        ];
        features.extend(detected.iter().filter(|(_, on)| *on).map(|(name, _)| *name));
    }
    #[cfg(all(target_arch = "aarch64", not(target_os = "linux")))]
    {
        features.push("neon");
    }
    features.sort_unstable();
    features.into_iter().map(str::to_string).collect()
}

/// The processor identity `/proc/cpuinfo` reports for its first core: the
/// model name where there is one, and on aarch64 the implementer, part and
/// variant, which distinguish cores that share no model name. Reading stops
/// at the first core's blank line, so a many-core host's tens of kilobytes
/// are never held.
pub fn cpu_identity(lines: impl IntoIterator<Item = String>) -> Option<String> {
    const KEYS: [&str; 4] = ["model name", "CPU implementer", "CPU part", "CPU variant"];
    let mut found: [Option<String>; 4] = Default::default();
    for line in lines {
        if line.trim().is_empty() && found.iter().any(Option::is_some) {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if let Some(slot) = KEYS.iter().position(|key| name.trim() == *key) {
                found[slot].get_or_insert_with(|| value.trim().to_string());
            }
        }
    }
    match found {
        [_, Some(implementer), Some(part), Some(variant)] => Some(format!(
            "aarch64 implementer {implementer} part {part} variant {variant}"
        )),
        [Some(model), ..] => Some(model),
        _ => None,
    }
}

fn cpu_model() -> String {
    use std::io::BufRead;
    std::fs::File::open("/proc/cpuinfo")
        .ok()
        .and_then(|file| cpu_identity(std::io::BufReader::new(file).lines().map_while(Result::ok)))
        .unwrap_or_else(|| std::env::consts::ARCH.to_string())
}

/// This process's host, detected once: every dense preflight reports it.
pub fn local_host_profile() -> DenseHostProfile {
    static PROFILE: std::sync::OnceLock<DenseHostProfile> = std::sync::OnceLock::new();
    PROFILE
        .get_or_init(|| DenseHostProfile {
            cpu_model: cpu_model(),
            simd_features: simd_features(),
            logical_cores: std::thread::available_parallelism()
                .map_or(1, |cores| u32::try_from(cores.get()).unwrap_or(u32::MAX)),
        })
        .clone()
}

/// The one profile every shard reports, or why the fleet has none: a shard
/// that reports no profile (a relay hiding mixed children among them) or two
/// different profiles cannot bind speed evidence.
pub fn shared_host(hosts: &[Option<DenseHostProfile>]) -> Result<DenseHostProfile, String> {
    let mut shared: Option<&DenseHostProfile> = None;
    for (shard, host) in hosts.iter().enumerate() {
        let host = host
            .as_ref()
            .ok_or_else(|| format!("shard {shard} reports no host profile"))?;
        match shared {
            Some(first) if first != host => {
                return Err(format!(
                    "shard {shard} runs on {:?}, unlike shard 0 on {:?}; a fleet of mixed \
                     hardware has no single speed profile",
                    host.cpu_model, first.cpu_model
                ))
            }
            Some(_) => {}
            None => shared = Some(host),
        }
    }
    shared
        .cloned()
        .ok_or_else(|| "the fleet has no shards to profile".to_string())
}

/// SHA-256 over one host profile's encoding.
pub fn host_fingerprint(host: &DenseHostProfile) -> String {
    crate::sha256::hex_digest(&host.encode_to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_homogeneous_fleet_fingerprints_its_one_profile_whatever_its_size() {
        let a = local_host_profile();
        assert!(a.logical_cores >= 1 && !a.cpu_model.is_empty());
        let one = shared_host(&[Some(a.clone())]).unwrap();
        let three = shared_host(&[Some(a.clone()), Some(a.clone()), Some(a.clone())]).unwrap();
        assert_eq!(host_fingerprint(&one), host_fingerprint(&three));
        let mut b = a.clone();
        b.logical_cores += 1;
        assert_ne!(host_fingerprint(&a), host_fingerprint(&b));
        assert!(shared_host(&[Some(a.clone()), Some(b)]).is_err());
        assert!(shared_host(&[Some(a), None]).is_err());
        assert!(shared_host(&[]).is_err());
    }

    #[test]
    fn arm_cores_are_named_by_implementer_part_and_variant() {
        let neoverse = "processor\t: 0\nBogoMIPS\t: 50.00\nCPU implementer\t: 0x41\n\
                        CPU architecture: 8\nCPU variant\t: 0x3\nCPU part\t: 0xd0c\n";
        let lines = |text: &str| text.lines().map(str::to_string).collect::<Vec<_>>();
        assert_eq!(
            cpu_identity(lines(neoverse)).unwrap(),
            "aarch64 implementer 0x41 part 0xd0c variant 0x3"
        );
        let x86 = "processor\t: 0\nmodel name\t: Example CPU @ 3.0GHz\n\nmodel name\t: Other\n";
        assert_eq!(cpu_identity(lines(x86)).unwrap(), "Example CPU @ 3.0GHz");
        assert_eq!(cpu_identity(lines("processor\t: 0\n")), None);
    }
}
