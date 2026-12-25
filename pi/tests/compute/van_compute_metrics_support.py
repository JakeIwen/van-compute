"""Job-record builders shared by the compute metrics tests."""

import json


class MetricsHarness:
    NOW = 1_784_681_600.0

    @staticmethod
    def write_json(path, payload):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload), encoding="utf-8")

    def write_completed_metric_job(
        self,
        root,
        job_id,
        *,
        placement,
        analysis_seconds,
        cpu_seconds,
        peak_rss_bytes,
        finished_at="2026-07-22T01:59:00+00:00",
        task="can-capture-summary",
        arguments=None,
        source_digest=None,
        input_digest=None,
        input_value=None,
        include_source=True,
        datasets=None,
        state="done",
        exit_code=0,
        telemetry=True,
        analysis_telemetry=True,
    ):
        source_digest = source_digest or "a" * 64
        input_digest = input_digest or "b" * 64
        job = root / state / job_id
        manifest = {
            "schema_version": 1,
            "id": job_id,
            "task": task,
            "state": state,
            "worker": "vanpi-local.00" if placement == "pi-local" else "m4mac.00",
            "placement": placement,
            "exit_code": exit_code,
            "submitted_at": "2026-07-22T01:58:00+00:00",
            "started_at": "2026-07-22T01:58:30+00:00",
            "finished_at": finished_at,
            "arguments": list(["--snapshot"] if arguments is None else arguments),
            "sources": (
                [
                    {
                        "path": "tools/private-analysis.py",
                        "size": 123,
                        "sha256": source_digest,
                    }
                ]
                if include_source
                else []
            ),
            "inputs": [
                {
                    "index": 0,
                    "name": "private-capture-name.log",
                    "size": 456,
                    "sha256": input_digest,
                    "value": input_value,
                }
            ],
            "results": [],
        }
        if datasets is not None:
            manifest["execution"] = {"datasets": list(datasets)}
        self.write_json(job / "manifest.json", manifest)
        execution = {"placement": placement}
        if analysis_telemetry:
            execution.update(
                {
                    "timing": {"analysis_seconds": analysis_seconds},
                    "duration_seconds": analysis_seconds,
                }
            )
        if telemetry:
            execution["resource_usage"] = {
                "cpu_seconds": cpu_seconds,
                "peak_rss_bytes": peak_rss_bytes,
            }
        self.write_json(job / "result" / "execution.json", execution)
