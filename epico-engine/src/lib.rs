//! Shared Wasmtime engine settings, AOT provenance, component validation, and
//! runtime topology schema shared by `epico-cli` and `epico-core/master`.

pub mod spec;
pub mod validator;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use wasmtime::{Config, Engine, InstanceAllocationStrategy, OptLevel, PoolingAllocationConfig};

pub const CONTRACT_VERSION: u32 = 2;
pub const WASMTIME_VERSION: &str = "26.0.1";

/// Compile-relevant subset of [`EngineSettings`] hashed into `.cwasm.meta.json`.
///
/// Runtime pooling allocator limits (`pool_component_instances`,
/// `pool_core_instances`) do NOT alter Cranelift codegen and are deliberately
/// excluded so changing `intents.budget.max_instances` or multi-host filtering
/// never causes a spurious AOT rejection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompileProfile {
    pub contract_version: u32,
    pub wasmtime_version: String,
    pub target_arch: String,
    pub target_os: String,
    pub detected_cpu_features: Vec<String>,
    pub component_model: bool,
    pub epoch_interruption: bool,
    pub cranelift_opt_level: String,
    pub memory_init_cow: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineSettings {
    pub contract_version: u32,
    pub wasmtime_version: String,
    pub target_arch: String,
    pub target_os: String,
    pub detected_cpu_features: Vec<String>,
    pub component_model: bool,
    pub epoch_interruption: bool,
    pub cold_start_opt: bool,
    pub cranelift_opt_level: String,
    pub parallel_compilation: bool,
    pub memory_init_cow: bool,
    pub allocation_strategy: String,
    pub pool_component_instances: Option<u32>,
    pub pool_core_instances: Option<u32>,
}

impl EngineSettings {
    pub fn new(cold_start_opt: bool, total_max_replicas: usize) -> Self {
        let component_slots = if cold_start_opt {
            Some((((total_max_replicas as f64) * 1.2).ceil() as u32).max(100))
        } else {
            None
        };
        Self {
            contract_version: CONTRACT_VERSION,
            wasmtime_version: WASMTIME_VERSION.to_owned(),
            target_arch: std::env::consts::ARCH.to_owned(),
            target_os: std::env::consts::OS.to_owned(),
            detected_cpu_features: detected_cpu_features(),
            component_model: true,
            epoch_interruption: true,
            cold_start_opt,
            cranelift_opt_level: if cold_start_opt { "speed" } else { "none" }.to_owned(),
            parallel_compilation: cold_start_opt,
            memory_init_cow: cold_start_opt,
            allocation_strategy: if cold_start_opt { "pooling" } else { "on-demand" }.to_owned(),
            pool_component_instances: component_slots,
            pool_core_instances: component_slots.map(|slots| slots.saturating_mul(4)),
        }
    }

    pub fn compile_profile(&self) -> CompileProfile {
        CompileProfile {
            contract_version: self.contract_version,
            wasmtime_version: self.wasmtime_version.clone(),
            target_arch: self.target_arch.clone(),
            target_os: self.target_os.clone(),
            detected_cpu_features: self.detected_cpu_features.clone(),
            component_model: self.component_model,
            epoch_interruption: self.epoch_interruption,
            cranelift_opt_level: self.cranelift_opt_level.clone(),
            memory_init_cow: self.memory_init_cow,
        }
    }

    pub fn build_engine(&self) -> Result<Engine> {
        self.validate_supported()?;
        let mut config = Config::new();
        config.wasm_component_model(self.component_model);
        config.epoch_interruption(self.epoch_interruption);
        let opt_level = match self.cranelift_opt_level.as_str() {
            "speed" => OptLevel::Speed,
            "none" => OptLevel::None,
            "speed_and_size" => OptLevel::SpeedAndSize,
            other => bail!("unsupported cranelift_opt_level {other:?}"),
        };
        config.cranelift_opt_level(opt_level);
        config.parallel_compilation(self.parallel_compilation);
        config.memory_init_cow(self.memory_init_cow);

        match self.allocation_strategy.as_str() {
            "pooling" => {
                let component_slots = self
                    .pool_component_instances
                    .context("pooling profile has no component-instance capacity")?;
                let core_slots = self
                    .pool_core_instances
                    .context("pooling profile has no core-instance capacity")?;
                let mut pool = PoolingAllocationConfig::default();
                pool.total_core_instances(core_slots);
                pool.total_memories(core_slots);
                pool.total_tables(core_slots);
                pool.table_elements(10_000);
                pool.total_component_instances(component_slots);
                config.allocation_strategy(InstanceAllocationStrategy::Pooling(pool));
            }
            "on-demand" => {}
            other => bail!("unsupported allocation_strategy {other:?}"),
        }
        Engine::new(&config).context("failed to construct shared Wasmtime engine profile")
    }

    fn validate_supported(&self) -> Result<()> {
        if self.contract_version != CONTRACT_VERSION {
            bail!(
                "unsupported engine-settings contract version {}",
                self.contract_version
            );
        }
        if self.wasmtime_version != WASMTIME_VERSION {
            bail!(
                "engine settings name Wasmtime {}, but this build uses {}",
                self.wasmtime_version,
                WASMTIME_VERSION
            );
        }
        if self.target_arch != std::env::consts::ARCH || self.target_os != std::env::consts::OS {
            bail!(
                "engine target {}/{} does not match host {}/{}",
                self.target_arch,
                self.target_os,
                std::env::consts::ARCH,
                std::env::consts::OS
            );
        }
        Ok(())
    }
}

/// Compute component-instance pool slots needed for a pipeline, accounting for
/// base stages, `intents.budget.max_instances`, and worst-case fusion headroom
/// (3 slots per fused replica for composed components, 2 for host-chained).
pub fn compute_pool_slots(
    stage_max_sum: usize,
    fused_pair_maxes: impl IntoIterator<Item = usize>,
    budget_max_instances: Option<usize>,
    composed_slots_per_pair: usize,
) -> usize {
    let base_max = stage_max_sum.max(budget_max_instances.unwrap_or(0));
    let fusion_headroom: usize = fused_pair_maxes
        .into_iter()
        .map(|m| m.saturating_mul(composed_slots_per_pair.max(2)))
        .sum();
    base_max.saturating_add(fusion_headroom)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactMetadata {
    pub contract_version: u32,
    pub profile: CompileProfile,
    pub source_sha256: String,
    pub fingerprint: String,
}

impl ArtifactMetadata {
    pub fn new(settings: EngineSettings, source_component: &[u8]) -> Self {
        let profile = settings.compile_profile();
        let source_sha256 = sha256_hex(source_component);
        let fingerprint = fingerprint_for(&profile, &source_sha256);
        Self {
            contract_version: CONTRACT_VERSION,
            profile,
            source_sha256,
            fingerprint,
        }
    }

    pub fn validate(&self, expected: &EngineSettings, source_component: &[u8]) -> Result<()> {
        if self.contract_version != CONTRACT_VERSION {
            bail!(
                "unsupported AOT metadata contract version {}",
                self.contract_version
            );
        }
        let expected_profile = expected.compile_profile();
        if self.profile != expected_profile {
            bail!(
                "AOT compile profile does not match the running agent (artifact fingerprint {})",
                self.fingerprint
            );
        }
        let actual_source = sha256_hex(source_component);
        if self.source_sha256 != actual_source {
            bail!(
                "AOT source component hash does not match the current wasm (metadata {}, actual {})",
                self.source_sha256,
                actual_source
            );
        }
        let actual_fingerprint = fingerprint_for(&self.profile, &self.source_sha256);
        if self.fingerprint != actual_fingerprint {
            bail!("AOT metadata fingerprint is corrupt or was modified");
        }
        Ok(())
    }
}

pub fn metadata_path(cwasm_path: &std::path::Path) -> std::path::PathBuf {
    let mut file_name = cwasm_path
        .file_name()
        .unwrap_or_default()
        .to_os_string();
    file_name.push(".meta.json");
    cwasm_path.with_file_name(file_name)
}

fn fingerprint_for(profile: &CompileProfile, source_sha256: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(serde_json::to_vec(profile).expect("CompileProfile is serializable"));
    hasher.update([0]);
    hasher.update(source_sha256.as_bytes());
    sha256_digest_hex(hasher.finalize().as_slice())
}

/// Stable content hash used by artifact metadata and run provenance.
pub fn sha256_hex(bytes: &[u8]) -> String {
    sha256_digest_hex(Sha256::digest(bytes).as_slice())
}

fn sha256_digest_hex(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn detected_cpu_features() -> Vec<String> {
    let mut features = Vec::new();
    #[cfg(target_arch = "x86_64")]
    {
        for (name, present) in [
            ("sse2", std::arch::is_x86_feature_detected!("sse2")),
            ("sse3", std::arch::is_x86_feature_detected!("sse3")),
            ("ssse3", std::arch::is_x86_feature_detected!("ssse3")),
            ("sse4.1", std::arch::is_x86_feature_detected!("sse4.1")),
            ("sse4.2", std::arch::is_x86_feature_detected!("sse4.2")),
            ("popcnt", std::arch::is_x86_feature_detected!("popcnt")),
            ("avx", std::arch::is_x86_feature_detected!("avx")),
            ("avx2", std::arch::is_x86_feature_detected!("avx2")),
            ("fma", std::arch::is_x86_feature_detected!("fma")),
            ("bmi1", std::arch::is_x86_feature_detected!("bmi1")),
            ("bmi2", std::arch::is_x86_feature_detected!("bmi2")),
        ] {
            if present {
                features.push(name.to_owned());
            }
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        for (name, present) in [
            ("aes", std::arch::is_aarch64_feature_detected!("aes")),
            ("crc", std::arch::is_aarch64_feature_detected!("crc")),
            ("sha2", std::arch::is_aarch64_feature_detected!("sha2")),
            ("neon", std::arch::is_aarch64_feature_detected!("neon")),
            ("lse", std::arch::is_aarch64_feature_detected!("lse")),
        ] {
            if present {
                features.push(name.to_owned());
            }
        }
    }
    features
}
