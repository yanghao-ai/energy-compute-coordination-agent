import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import textwrap
import unittest


def load(filename):
    spec = importlib.util.spec_from_file_location("gpu_scrape_test", Path(__file__).resolve().parents[1] / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


scrape = load("energyops-enable-gpu-scrape.py")
TARGET = {"namespace": "inference", "name": "my-model", "uid": "uid"}
CONFIG = "global:\n  scrape_interval: 5s\nscrape_configs:\n  - job_name: queue\n    static_configs: []\n"


def kept(rule, *labels):
    return bool(re.fullmatch(rule["regex"], ";".join(labels)))


class GPUScrapeTests(unittest.TestCase):
    def test_jobs_keep_only_the_configured_target(self):
        gpu = scrape.scoped_job(TARGET, "engine", "http://10.0.0.1:9400/metrics")
        self.assertEqual(gpu["static_configs"], [{"targets": ["10.0.0.1:9400"]}])
        rule = gpu["metric_relabel_configs"][0]
        self.assertTrue(kept(rule, "DCGM_FI_DEV_GPU_UTIL", "inference", "my-model-7d9f-abc", "engine"))
        self.assertFalse(kept(rule, "DCGM_FI_DEV_GPU_UTIL", "inference", "other-model-7d9f-abc", "engine"))
        self.assertFalse(kept(rule, "DCGM_FI_DEV_GPU_UTIL", "default", "my-model-7d9f-abc", "engine"))
        identity = scrape.scoped_job(TARGET, "engine", None, identity=True)
        self.assertEqual(identity["static_configs"][0]["targets"], ["energyops-gpu-identity.inference.svc:8080"])
        by_metric, by_object = identity["metric_relabel_configs"]
        self.assertTrue(kept(by_metric, "kube_pod_info", "inference"))
        self.assertTrue(kept(by_object, "", "", "my-model"))
        self.assertFalse(kept(by_object, "", "", "other-model"))

    def test_names_with_a_regular_expression_meaning_are_refused(self):
        for changed in ({"name": "my.model"}, {"name": ".+"}, {"namespace": "a|b"}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, "names"):
                scrape.scoped_job({**TARGET, **changed}, "engine", "http://10.0.0.1:9400/metrics")

    def test_kubeconfig_is_relative_to_the_project_file(self):
        project = Path("/srv/my-project/project.json")
        self.assertEqual(scrape.kubeconfig_path(project, "local/kubeconfig"), "/srv/my-project/local/kubeconfig")
        self.assertEqual(scrape.kubeconfig_path(project, "/etc/kubeconfig"), "/etc/kubeconfig")

    def test_only_a_prometheus_in_the_target_namespace_is_accepted(self):
        self.assertEqual(scrape.metrics_service("http://keda-metrics.inference.svc:9090", "inference"),
                         "keda-metrics")
        for address in ("http://prometheus.monitoring.svc:9090", "https://keda-metrics.inference.svc:9090",
                        "http://10.0.0.1:9090", "http://keda-metrics:9090"):
            with self.subTest(address=address), self.assertRaises(ValueError):
                scrape.metrics_service(address, "inference")

    def test_power_changes_only_the_job_this_tool_added(self):
        url = "http://10.0.0.1:9400/metrics"
        added = scrape.append_job(CONFIG, scrape.scoped_job(TARGET, "engine", url))
        self.assertTrue(added.startswith(CONFIG))
        with self.assertRaisesRegex(ValueError, "already exists"):
            scrape.append_job(added, scrape.scoped_job(TARGET, "engine", url))
        powered, job = scrape.enable_power(added, TARGET, "engine", url)
        self.assertIn("DCGM_FI_DEV_POWER_USAGE", json.dumps(job))
        self.assertEqual(scrape.enable_power(powered, TARGET, "engine", url)[0], powered)
        with self.assertRaisesRegex(ValueError, "exactly the existing"):
            scrape.enable_power(CONFIG, TARGET, "engine", url)
        with self.assertRaisesRegex(ValueError, "exactly the existing"):
            scrape.enable_power(added, {**TARGET, "name": "other"}, "engine", url)

    @unittest.skipUnless(os.environ.get("PROMTOOL"), "requires promtool")
    def test_prometheus_accepts_the_deployed_configuration_with_every_added_job(self):
        manifest = (scrape.ROOT / "deploy/energyops/fixed-load-keda-metrics.yaml").read_text()
        config = textwrap.dedent(manifest.split("prometheus.yml: |\n", 1)[1].split("---\n", 1)[0])
        url = "http://10.0.0.1:9400/metrics"
        for job in (scrape.scoped_job(TARGET, "engine", url),
                    scrape.scoped_job(TARGET, "engine", None, identity=True)):
            config = scrape.append_job(config, job)
        config, _ = scrape.enable_power(config, TARGET, "engine", url)
        result = subprocess.run([os.environ["PROMTOOL"], "check", "config", "/dev/stdin"],
                                input=config, text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
