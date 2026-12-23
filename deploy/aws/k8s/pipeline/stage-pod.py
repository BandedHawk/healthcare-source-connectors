#!/usr/bin/env python3
"""Makes a pod of a stage's own, from its Deployment (kubectl get deploy <name> -o json, on standard input): the same
image, service account, Secrets, settings and node rules, so it has the stage's rights and no more. For lockbox.sh.

  stage-pod.py admin <name> <memory> <admin argument>...
      a Pod that runs one operator command and ends, for a stage whose workers are stopped (a restore:
      HIPAA-OPERATIONS.md §7). Under the hipaa profile the CLI refuses what needs a second person's approval, so this
      waives cli-four-eyes for that one command, with a reason, which is audited: a drill on synthetic data. A
      customer asks through the control API.
  stage-pod.py control <name> <memory>
      a Deployment of one pod in control mode, as the stage's README has it, with the ConfigMap <name> at /control, and
      the Secrets <name>-tls at /run/control and <name>-clients at /run/control-clients.

SDH_ONEOFF_JAVA, if set, is more JVM options for an admin pod (the sandbox's check runs it under the hipaa profile).
Prints JSON for kubectl apply. Run with python3 -I.
"""
import json
import os
import sys

WAIVER = "Restore drill by one operator on synthetic data"


def main():
    kind, name, memory, arguments = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
    deployment = json.load(sys.stdin)
    spec = deployment["spec"]["template"]["spec"]
    container = spec["containers"][0]
    # The workers' rule against sharing a node with another of theirs isn't this pod's.
    spec.get("affinity", {}).pop("podAntiAffinity", None)
    for key in ("topologySpreadConstraints", "terminationGracePeriodSeconds"):
        spec.pop(key, None)
    for key in ("ports", "readinessProbe", "livenessProbe", "startupProbe", "lifecycle", "command", "args"):
        container.pop(key, None)
    container["resources"] = {"requests": {"cpu": "250m", "memory": memory}, "limits": {"memory": memory}}
    metadata = {"name": name, "namespace": deployment["metadata"]["namespace"], "labels": {"app": name}}
    if kind == "admin":
        spec["restartPolicy"] = "Never"
        container["command"] = ["java", "@/app/jvm.options", "@/app/container.options",
                                *os.environ.get("SDH_ONEOFF_JAVA", "").split(),
                                f"-Dsdh.compliance.waive.cli-four-eyes={WAIVER}", "-jar", "/app/app.jar", "admin",
                                *arguments]
        made = {"apiVersion": "v1", "kind": "Pod", "metadata": metadata, "spec": spec}
    elif kind == "control":
        container["args"] = ["control"]
        for each in container.get("env", []):
            if each["name"] == "SPRING_CONFIG_ADDITIONAL_LOCATION":
                each["value"] = "file:/config/,file:/control/"
        container["readinessProbe"] = {"httpGet": {"path": "/readyz", "port": 8081}, "periodSeconds": 5}
        for mount, path, source in (
                ("control", "/control", {"configMap": {"name": name}}),
                ("control-tls", "/run/control", {"secret": {"secretName": name + "-tls", "defaultMode": 0o440}}),
                ("control-clients", "/run/control-clients",
                 {"secret": {"secretName": name + "-clients", "defaultMode": 0o440}})):
            spec["volumes"].append({"name": mount, **source})
            container["volumeMounts"].append({"name": mount, "mountPath": path, "readOnly": True})
        made = {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": metadata,
                "spec": {"replicas": 1, "strategy": {"type": "Recreate"}, "selector": {"matchLabels": {"app": name}},
                         "template": {"metadata": {"labels": {"app": name}}, "spec": spec}}}
    else:
        sys.exit("stage-pod.py: admin or control")
    json.dump(made, sys.stdout)


if __name__ == "__main__":
    main()
