---
affected_paths: []
author_agent: qwen4-author-acp
hypothesis_id: 01a28cc7-dc7a-71e5-9384-1cb180e6200f
id: 01a28cc7-dc7a-71e5-9384-1cb294b05446
preregistration:
  fidelity_rules:
  - positive controls, negative invariances, and reality anchors pass
  max_infra_error_trials: 0
  min_negative_invariances: 1
  min_positive_controls: 1
  mode: model_calibration
  model_id: 01a2a200-0000-7102-a03a-00d061050b0a
  runner_template_digest: null
  spec_sha256: sha256:d6aea70a35700dd1e2112a06b88312cfb235edc5849d5ba9d1c2b3b4cf8b5693
  steward_anchor_tree_sha256: sha256:99531490b852093f985e0f4b19f01bb9a8e1c59f738cab0e0860b5e52d254090
  target_revision_seq: 1
  trial_timeout_seconds: 120
promoted_regression: false
runner: cloud-hypervisor
runner_config:
  entrypoint: harness/run.sh
  kind: cloud-hypervisor
  nested_virt: false
  network_topology: isolated
  power_cut_enabled: false
  vm_count: 1
subject:
  model_id: 01a2a200-0000-7102-a03a-00d061050b0a
  subject_kind: world_model
  target_revision_seq: 1
tags:
- world-model
- calibration
- pgdog-replication-maintenance-model
tier: fast
type: experiment
---

Runs positive controls, negative invariances, and reality-anchor calibration checks for the autonomous World Model.