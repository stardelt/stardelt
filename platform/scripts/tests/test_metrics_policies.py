"""The two metrics endpoints a scraper may read (stardelt-platform#1128, operator#607).

Two things have to be true at once, or the endpoints stay dark:

  * the chart values turn the endpoint on (OpenFGA's metrics server is off by
    default; Lakekeeper's metrics server is always on, but the chart only adds the
    `metrics` Service port when `catalog.prometheus.setScrapeAnnotations` is set);
  * the ingress policy admits the scraper and nothing else, so "the catalog
    answers 5xx" is observable without opening the ports to every pod.

Standard library + PyYAML only.
"""

import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]

SCRAPER = {"app.kubernetes.io/name": "prometheus"}

# The named cross-namespace callers besides the scraper: the public demo's Spark
# sandbox driver (stardelt/stardelt#314) in the fixed namespace `stardelt-demo-spark`
# (manifests/spark-demo-sandbox.yaml; local mode, so there are no executors), and —
# since stardelt/stardelt#1112 slice 2 — the group drivers and StreamApp drivers in
# the compute namespace `stardelt-compute`, admitted on the catalog port only.
DEMO_SANDBOX = {
    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "stardelt-demo-spark"}},
    "podSelector": {"matchLabels": {"app.kubernetes.io/name": "spark-demo"}},
}
COMPUTE_CONNECT = {
    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "stardelt-compute"}},
    "podSelector": {"matchExpressions": [
        {"key": "sparkoperator.k8s.io/connect-name", "operator": "Exists"}]},
}
COMPUTE_STREAM = {
    "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "stardelt-compute"}},
    "podSelector": {"matchLabels": {"stardelt.io/component": "stream"}},
}


def load_values(name):
    with open(ROOT / "helm-values" / name, encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def load_policy(name):
    with open(ROOT / "manifests" / name, encoding="utf-8") as handle:
        documents = [d for d in yaml.safe_load_all(handle) if d]
    policies = [d for d in documents if d.get("kind") == "NetworkPolicy"]
    if len(policies) != 1:
        raise AssertionError("%s: expected one NetworkPolicy, found %d"
                             % (name, len(policies)))
    return policies[0]


class ValuesTest(unittest.TestCase):
    def test_the_values_turn_the_two_endpoints_on(self):
        openfga = load_values("openfga.yaml")
        self.assertIs(openfga["telemetry"]["metrics"]["enabled"], True)

        lakekeeper = load_values("lakekeeper.yaml")
        self.assertIs(lakekeeper["catalog"]["prometheus"]["setScrapeAnnotations"], True)


class PolicyTest(unittest.TestCase):
    def assert_only_a_scraper(self, name, port):
        policy = load_policy(name)
        rules = policy["spec"]["ingress"]

        scrape = [rule for rule in rules
                  if rule.get("ports") == [{"protocol": "TCP", "port": port}]]
        self.assertEqual(len(scrape), 1,
                         "%s: expected exactly one rule on port %d, found %d"
                         % (name, port, len(scrape)))
        self.assertEqual(scrape[0]["from"],
                         [{"namespaceSelector": {}, "podSelector": {"matchLabels": SCRAPER}}],
                         "%s: port %d must be open to exactly the scraper label" % (name, port))

        for rule in rules:
            if rule is scrape[0]:
                continue
            for peer in rule.get("from") or []:
                if peer in (DEMO_SANDBOX, COMPUTE_CONNECT, COMPUTE_STREAM):
                    continue
                self.assertNotIn("namespaceSelector", peer,
                                 "%s: a caller rule must stay same-namespace, or be one of "
                                 "the named cross-namespace peers" % name)

    def test_the_catalog_policy_admits_the_compute_drivers_on_8181(self):
        policy = load_policy("lakekeeper-network-policy.yaml")
        catalog = [rule for rule in policy["spec"]["ingress"]
                   if rule.get("ports") == [{"protocol": "TCP", "port": 8181}]]
        self.assertEqual(len(catalog), 1,
                         "expected exactly one rule on port 8181, found %d" % len(catalog))
        for peer in (COMPUTE_CONNECT, COMPUTE_STREAM):
            self.assertIn(peer, catalog[0]["from"],
                          "stardelt/stardelt#1112 slice 2 admits the drivers from "
                          "stardelt-compute on the catalog port; without this peer the "
                          "moved drivers cannot reach the catalog: %r" % (peer,))

    def test_the_catalog_policy_admits_the_demo_sandbox_driver_on_8181(self):
        policy = load_policy("lakekeeper-network-policy.yaml")
        catalog = [rule for rule in policy["spec"]["ingress"]
                   if rule.get("ports") == [{"protocol": "TCP", "port": 8181}]]
        self.assertEqual(len(catalog), 1,
                         "expected exactly one rule on port 8181, found %d" % len(catalog))
        self.assertIn(DEMO_SANDBOX, catalog[0]["from"],
                      "the demo sandbox's driver is the catalog client of a visitor's session; "
                      "without this peer every catalog load is refused")

    def test_the_policies_admit_only_a_prometheus_scraper(self):
        self.assert_only_a_scraper("lakekeeper-network-policy.yaml", 9000)
        self.assert_only_a_scraper("openfga-network-policy.yaml", 2112)


class ServiceTest(unittest.TestCase):
    def test_reloader_publishes_metrics_on_a_service(self):
        self.assertEqual(
            load_values("reloader.yaml")["reloader"]["service"],
            {"port": 9090,
             "annotations": {"prometheus.io/scrape": "true",
                             "prometheus.io/port": "9090",
                             "prometheus.io/path": "/metrics"}})

    def test_the_spark_operator_metrics_service_selects_the_controller(self):
        with open(ROOT / "manifests" / "spark-operator-metrics.yaml", encoding="utf-8") as handle:
            documents = [d for d in yaml.safe_load_all(handle) if d]
        services = [d for d in documents if d.get("kind") == "Service"]
        self.assertEqual(len(services), 1,
                         "spark-operator-metrics.yaml: expected one Service, found %d"
                         % len(services))
        service = services[0]
        self.assertEqual(service["spec"]["ports"],
                         [{"name": "metrics", "port": 8080, "targetPort": 8080}])
        self.assertEqual(service["spec"]["selector"],
                         {"app.kubernetes.io/name": "spark-operator",
                          "app.kubernetes.io/component": "controller"})
        self.assertEqual(service["metadata"]["annotations"]["prometheus.io/port"], "8080")


if __name__ == "__main__":
    unittest.main()
