# docs/

Start with the [team handbook](TEAM_HANDBOOK.md) for the hardware demonstration and rehearsal assignments. The table below records the documentation planned for the original design.

| File | Phase | Owner | Purpose |
|---|---|---|---|
| `block0_contract.md` | 1 | Ali | Frozen mock-server interface: 5 endpoints + `/health`, exact JSON per endpoint, auth behaviour. Gina codes Blocks 1–3 against this, so it must not change silently. |
| `command_contract.md` | 6 | Shaoqin | Frozen push interface: the command and result JSON, the safety gate (whitelist, clamp, `DRY_RUN=1`, audit, lab sign-off), what each adapter does, mock-server and bridge additions. |
| `setup.md` | 0 | Ali | Clone / venv / pytest / mock-server steps written for the next person; verified by a cold run. |
| `build_guide/` | all | Shaoqin | The original team build guide, with one Markdown chapter per person and `build.py` for PDF export. |
| `standards_mapping.md` | 4b | Shaoqin + Gina | Our 7 schema fields ↔ IEEE 2030.5 resources ↔ SunSpec model 103 points, with section citations. This document is what backs the "aligned with" claim. |
| `team1_contract.md` | 6b | Shaoqin + Matthew | Team 1 publishes to the same broker under `gateway/site/...` with the same schema and `data_source: "modbus_gateway"`. Both leads sign by commit. |
| `soak_test_runbook.md` | 8 | Shaoqin | Start commands, the pass/fail checklist, and the four failure-drill scripts. |
| `demo_runbook.md` | 10 | Ali | Pre-flight, the 8-minute script, and the fallback if the live demo dies. |
| `grafana_dashboard.json` | 7 | Mahedi | Exported dashboard, so it survives any one laptop. |
| `evidence/` | all | everyone | Screenshots, logs and test output captured **as they happen**. The binder's results chapter is assembled from this, not written from memory. |
