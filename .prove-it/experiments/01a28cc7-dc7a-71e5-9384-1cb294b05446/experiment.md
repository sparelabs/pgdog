---
id: 01a28cc7-dc7a-71e5-9384-1cb294b05446
type: experiment
hypothesis_id: 01a28cc7-dc7a-71e5-9384-1cb180e6200f
author_agent: qwen4-author-acp
tier: fast
promoted_regression: false
tags:
- world-model
- calibration
- pgdog-replication-maintenance-model
affected_paths: []
runner: cloud-hypervisor
preregistration:
  mode: model_calibration
  model_id: 01a2a200-0000-7102-a03a-00d061050b0a
  target_revision_seq: 1
  steward_anchor_tree_sha256: sha256:99531490b852093f985e0f4b19f01bb9a8e1c59f738cab0e0860b5e52d254090
  min_positive_controls: 1
  min_negative_invariances: 1
  max_infra_error_trials: 0
  trial_timeout_seconds: 300
  fidelity_rules:
  - positive controls, negative invariances, and reality anchors pass
  runner_template_digest: null
  spec_sha256: sha256:1d6231cfc3b32fc8e4ce5b108c5fae0092cf7b1bd71128b78bedb7332700a8bb
runner_config:
  kind: cloud-hypervisor
  entrypoint: harness/run.sh
  vm_count: 1
  nested_virt: false
  network_topology: isolated
  power_cut_enabled: false
subject:
  subject_kind: world_model
  model_id: 01a2a200-0000-7102-a03a-00d061050b0a
  target_revision_seq: 1
---

Runs positive controls, negative invariances, and reality-anchor calibration checks for the autonomous World Model.