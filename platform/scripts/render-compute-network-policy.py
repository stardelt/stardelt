#!/usr/bin/env python3
"""Render the compute-default NetworkPolicy for `make install-spark`.

Reads the `default/kubernetes` Endpoints JSON on stdin and replaces the ClusterIP and
apiserver-endpoint placeholders in the manifest with the cluster's own addresses.
"""

import argparse
import json
import sys

CLUSTER_IP_PLACEHOLDER = "__KUBERNETES_SERVICE_CLUSTER_IP__"
API_ENDPOINT_RULES_PLACEHOLDER = "__KUBERNETES_API_ENDPOINT_RULES__"


def endpoint_entries(document):
    entries = []
    for subset in document.get("subsets") or []:
        ports = subset.get("ports") or []
        https = [p for p in ports if p.get("name") == "https"]
        chosen = https[0] if https else (ports[0] if ports else None)
        port = chosen.get("port") if chosen else None
        if port is None:
            continue
        for address in subset.get("addresses") or []:
            ip = address.get("ip")
            if not ip:
                continue
            if (ip, port) not in entries:
                entries.append((ip, port))
    return entries


def render_block(ip, port):
    return (
        "    - to:\n"
        f"        - ipBlock: {{ cidr: {ip}/32 }}\n"
        "      ports:\n"
        "        - protocol: TCP\n"
        f"          port: {port}\n"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster-ip", required=True)
    parser.add_argument("manifest")
    args = parser.parse_args()

    try:
        endpoints = json.load(sys.stdin)
    except json.JSONDecodeError as error:
        print(f"render-compute-network-policy: invalid Endpoints JSON: {error}", file=sys.stderr)
        return 1
    entries = endpoint_entries(endpoints)
    if not entries:
        print(
            "the kubernetes Endpoints has no apiserver address",
            file=sys.stderr,
        )
        return 2

    manifest = open(args.manifest, encoding="utf-8").read()
    manifest = manifest.replace(CLUSTER_IP_PLACEHOLDER, args.cluster_ip)
    output = []
    replaced = False
    for line in manifest.splitlines(keepends=True):
        if API_ENDPOINT_RULES_PLACEHOLDER in line:
            for ip, port in entries:
                output.append(render_block(ip, port))
            replaced = True
        else:
            output.append(line)
    if not replaced:
        print(
            f"render-compute-network-policy: {args.manifest} has no {API_ENDPOINT_RULES_PLACEHOLDER} line",
            file=sys.stderr,
        )
        return 1
    sys.stdout.write("".join(output))
    return 0


if __name__ == "__main__":
    sys.exit(main())
