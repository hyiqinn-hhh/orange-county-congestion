# PeMS project — resume record

Status: paused at the user's request on November 22, 2026. Do not restart paid or trial-consuming compute until the user asks to continue.

All four compute instances were verified TERMINATED (stopped) at pause. The Dataproc cluster stop operation completed. Cloud Run has manual instance count zero. Stored disks/data/images remain and may use trial credit.

## Preserved work

- Source checkout: this repository checkout. This is a clean checkout of `hyiqinn-hhh/orange-county-congestion` with the cloud implementation and query evidence.
- Full audited bronze history uploaded to private bucket `gs://finalproject-515523-pems/bronze/pems`; metadata is in `bronze/metadata`. The cloud Spark configuration selects all 1,042 available weekdays in 2022–2025, with 1,043 expected weekdays.
- Named bronze/silver/gold responsibilities in `docs/cloud_pipeline.md` and `docs/data_model.md`.
- Five runnable analytical queries in `sql/analysis`, CLI command `oc-congestion queries`, actual CSV results, plans and verification in `examples/final/queries`. All five checks passed against full-history baseline outputs. 32 existing tests passed before pause. The baseline remains local-run evidence, not completed cloud-run evidence.
- Distributed Dataproc cluster: `pems-history`, region `us-central1`, zone `us-central1-a`; one e2-standard-4 master and two e2-standard-2 workers. `examples/cloud/yarn-status.txt` shows both worker hosts with active containers and CPU utilization.
- Historical job `d21b8774a41245a2bc48d1dc271a51c4`, application `application_1795389504425_0001`, was RUNNING and intentionally CANCELLED for pause. It has NOT completed cloud validation. No verified gold pointer was published. Restart the batch with a new run prefix; it has no whole-job resume checkpoint.
- Cloud Run dashboard built and deployed at `https://pems-dashboard-1084079561709.us-central1.run.app`; public access approved by the user. It is manually scaled to ZERO while paused. The app is not ready to serve verified cloud history until `gold/current.json` exists.
- Streaming VM `pems-live` is stopped. Its persistent disk holds the closure checkpoint, transactional sink and source snapshots. A successful cloud cycle fetched 440 real current closure records at 23:30 UTC on November 22 and processed them through Spark. The five-minute systemd timer is configured; stopping the VM suspends it. A timer stops the VM after the final deadline (December 12 06:30 UTC).
- New PeMS arrival processing is implemented in `pems_stream.py` and `cloud/live_tick.py`. A historical-file replay locally processed 1,061 station-days and 357 episodes, then restarted with the same checkpoint without changing the result. No new PeMS source file was uploaded to the cloud incoming prefix; `pems_source_files=0` is accurately recorded.

## Access and trial constraints

Project `finalproject-515523`, project number `1084079561709`, uses the browser account `y57724012@gmail.com`; local gcloud sign-in for this account is complete. Always pass explicit project/account arguments, because the global default project remains unrelated.

The user permits using free-trial credit but forbids actual charges. The console showed a non-upgraded free trial with $205.24 remaining and 37 days left at the beginning of work. Recheck billing state and remaining credit before resuming; never upgrade the account. The linked billing account is `01347D-B4CAFD-0BE5E5`. Stopped disks, stored data and images still consume trial credit.

The user explicitly approved Google Cloud SDK permissions, a temporary SSH key expiring in two hours, and public dashboard access. The temporary key is outside deliverables in `work/pems-ssh`; it must never enter a repo or ZIP. It expires; obtaining new access later may require approval. The pre-existing local Google Compute key requires a passphrase; it was not changed. Build uses a dedicated `pems-builder` identity, with image repository-scoped write access, source bucket read access and log-write access. Runtime identity is `pems-runtime`.

## Resume sequence

1. Confirm cloud computers are stopped, and inspect the saved pause state in `examples/cloud`. Dataproc has an automatic maximum lifetime ending November 23 01:15 UTC and a 20-minute idle deletion limit; it may be automatically deleted before resumption. Durable data remains in Cloud Storage. Recreate it from `cloud/create_cluster.sh` if absent.
2. Recheck trial billing, available credit, project/account and quota. Do not upgrade billing.
3. Review deployment scripts and package the current source into an immutable code object before starting the full-history job. The cloud bucket's current `code/project.zip` predates the last documentation and source-revision guard changes. The VM's installed `live_tick.py` includes the source-revision guard; local output checkout is authoritative.
4. Run the complete historical pipeline with a NEW `--run` prefix and preserve job/executor evidence. Diagnose slow stages through the YARN-advertised Spark driver UI, not a hardcoded port 4040. Complete the independent DuckDB verification, query suite and full cohort comparison. Publish `gold/current.json` only after success.
5. Validate the station-metadata CSV fingerprint before reusing the existing returned Atlas query snapshot. The cloud job currently compares the existing snapshot; it does not make a fresh Atlas request. Decide whether to integrate authenticated Atlas loading/querying in the cloud, or retain and clearly explain the verified snapshot serving design. No MongoDB URI is in the environment or repo.
6. Start `pems-live`, verify a fresh scheduled cycle and checkpoint restart. The systemd service must quote the entire `PYSPARK_SUBMIT_ARGS` value. `cloud/vm_startup.sh` includes that setting and the setuptools compatibility dependency. Its metadata startup script on the VM predates only the setuptools addition; Debian's Python 3.11 closure stream already ran successfully.
7. PeMS Clearinghouse explicitly restricts automated website retrieval. A supported automated PeMS acquisition method has not been established. Do not claim automatic latest-PeMS download: current implementation polls for authorized operator-supplied files at `bronze/incoming/raw/` and processes them through Spark. The public closure feed is the implemented true live source. If testing an archived PeMS file in the cloud, label it a replay.
8. Return Cloud Run to `--scaling=auto` with min instances zero and max one, verify the actual dashboard in a browser, and check cloud freshness/eligibility reporting. A final browser inspection has not occurred.
9. Synchronize README/source documentation to the verified deployed state; keep the project cohesive. Preserve the original user instruction to avoid revision-history narration such as “I corrected the original version.” Finish remaining steps 1–4 before expanding to slides or the recording.

## Files and evidence

- `cloud/`: historical driver, initialization, cluster/submission scripts, live VM setup, scheduled processor, container/build configuration and Spark evidence helper.
- `examples/cloud/`: job/build/service records, worker allocation evidence, live fetch/status, local PeMS restart verification and pause-state records.
- `examples/final/queries/`: five actual query outputs, execution plans, hashes, timings and checks.
- `work/`: scratch runtime, logs and intermediate state. It contains access material; never package this directory.

No cloud historical success or full completion should be claimed at this checkpoint.
