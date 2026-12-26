#!/usr/bin/env python3
# Copyright Broadcom, Inc. All Rights Reserved.
# SPDX-License-Identifier: APACHE-2.0

"""
Copy what a Kubernetes cluster needs to use the Ceph cluster that Rook manages in another Kubernetes cluster:
the addresses of the monitors, the credentials of the CSI drivers and the StorageClasses.

"provider" is the cluster that runs Ceph, "consumer" the one that uses it. Each run compares everything and only
writes what differs. A failure to read never counts as "there is nothing", so it never deletes anything.
"""

import argparse
import base64
import json
import logging
import os
import re
import subprocess
import sys

import yaml

MANAGED_LABEL = "ceph-consumer.rook.io/managed"
DEFAULT_CLASS_ANNOTATION = "storageclass.kubernetes.io/is-default-class"
# kubectl keeps a copy of the whole object here, including the credentials
LAST_APPLIED_ANNOTATION = "kubectl.kubernetes.io/last-applied-configuration"

MON_ENDPOINTS = "rook-ceph-mon-endpoints"
MON_SECRET = "rook-ceph-mon"
CSI_SECRETS = {
    "rbd": ["rook-csi-rbd-node", "rook-csi-rbd-provisioner"],
    "cephfs": ["rook-csi-cephfs-node", "rook-csi-cephfs-provisioner"],
}
# Labels that tools use to track their own objects
TOOL_LABELS = re.compile(r"^(app\.kubernetes\.io|helm\.sh|([^/]*\.)?fluxcd\.io|argocd\.argoproj\.io)/")

KUBECTL_TIMEOUT = 30
# With the paths, kubectl does not have to discover the API first, which takes longer than everything else
API = {
    "CephCluster": ("apis/ceph.rook.io/v1", "cephclusters"),
    "ConfigMap": ("api/v1", "configmaps"),
    "Secret": ("api/v1", "secrets"),
    "StorageClass": ("apis/storage.k8s.io/v1", "storageclasses"),
}

logger = logging.getLogger("ceph-consumer")


class SyncError(Exception):
    """The synchronization, or a part of it, cannot continue"""


def b64(value):
    return base64.b64encode(value.encode()).decode()


class Kube:
    """The few operations needed, through kubectl"""

    def __init__(self, name, kubeconfig=None):
        self.name = name
        self.base = ["kubectl"]
        if kubeconfig:
            self.base += ["--kubeconfig", kubeconfig]

    def run(self, *args, manifest=None):
        data = json.dumps(manifest) if manifest is not None else None
        # Not --request-timeout: with it, kubectl ignores the ServiceAccount of the pod
        try:
            result = subprocess.run(self.base + list(args), input=data, capture_output=True, text=True, timeout=KUBECTL_TIMEOUT)
        except subprocess.TimeoutExpired as e:
            raise SyncError(f"{self.name} cluster: kubectl {args[0]} did not finish in {KUBECTL_TIMEOUT} seconds") from e
        if result.returncode != 0:
            raise SyncError(f"{self.name} cluster: kubectl {args[0]} failed: {result.stderr.strip()}")
        return result.stdout

    @staticmethod
    def path(kind, namespace=None, name=None):
        group, plural = API[kind]
        parts = [group, f"namespaces/{namespace}" if namespace else "", plural, name or ""]
        return "/" + "/".join(part for part in parts if part)

    def get(self, kind, name, namespace=None):
        """Return the object, or None if it does not exist. Every other problem is an error"""
        try:
            return json.loads(self.run("get", "--raw", self.path(kind, namespace, name)))
        except SyncError as e:
            if "Error from server (NotFound)" in str(e):
                return None
            raise

    def list(self, kind, namespace=None):
        items = json.loads(self.run("get", "--raw", self.path(kind, namespace)))["items"]
        # The server leaves these out in a list
        return [{"kind": kind, "apiVersion": API[kind][0].split("/", 1)[1], **item} for item in items]

    def create(self, manifest):
        path = self.path(manifest["kind"], manifest["metadata"].get("namespace"))
        self.run("create", "--raw", path, "--filename=-", manifest=manifest)

    def replace(self, manifest):
        # The resourceVersion in the manifest makes this fail when somebody else changed the object meanwhile
        path = self.path(manifest["kind"], manifest["metadata"].get("namespace"), manifest["metadata"]["name"])
        self.run("replace", "--raw", path, "--filename=-", manifest=manifest)

    def delete(self, kind, name):
        self.run("delete", "--raw", self.path(kind, name=name))


class Sync:
    def __init__(self, config, provider, consumer):
        self.provider = provider
        self.consumer = consumer
        self.provider_ns = config["provider"]["namespace"]
        self.healthchecker_secret = config["provider"]["healthcheckerSecret"]
        self.consumer_ns = config["consumer"]["namespace"]
        self.manager = config["consumer"]["managedBy"]
        self.classes = config["storageClassSync"]
        self.driver_prefix = self.classes["driverNamePrefix"]
        self.include = self.compile("includePatterns")
        self.exclude = self.compile("excludePatterns")
        self.errors = 0

    def compile(self, name):
        try:
            return [re.compile(pattern) for pattern in self.classes[name]]
        except re.error as e:
            raise SyncError(f"storageClassSync.{name}: {e.pattern!r} is not a regular expression: {e}") from e

    def labels(self):
        return {"app.kubernetes.io/managed-by": self.manager, MANAGED_LABEL: "true"}

    # Writing to the consumer

    def write(self, desired, exact=True):
        """Create the object, or update it if it differs. Other fields, such as those that Rook sets, stay"""
        kind, name = desired["kind"], desired["metadata"]["name"]
        current = self.consumer.get(kind, name, desired["metadata"].get("namespace"))
        if current is None:
            self.consumer.create(desired)
            logger.info("Created %s %s", kind, name)
            return

        updated = json.loads(json.dumps(current))
        for key, value in desired.items():
            if key == "data" and not exact:
                updated["data"] = {**(current.get("data") or {}), **value}
            elif key != "metadata":
                updated[key] = value
        metadata = updated["metadata"]
        # Rook may label its own objects, but the StorageClasses belong to this program alone
        kept = {} if kind == "StorageClass" else metadata.get("labels") or {}
        metadata["labels"] = {**kept, **desired["metadata"]["labels"]}
        annotations = metadata.get("annotations") or {}
        annotations.pop(LAST_APPLIED_ANNOTATION, None)
        for key, value in desired["metadata"].get("annotations", {}).items():
            if value is None:
                annotations.pop(key, None)
            else:
                annotations[key] = value
        if annotations or "annotations" in metadata:
            metadata["annotations"] = annotations

        if updated == current:
            logger.debug("%s %s is up to date", kind, name)
            return
        self.consumer.replace(updated)
        logger.info("Updated %s %s", kind, name)

    # Connection to Ceph

    def read_provider(self):
        """Read everything about the connection first, so that a failure does not leave half of it written"""
        clusters = self.provider.list("CephCluster", self.provider_ns)
        fsids = [c.get("status", {}).get("ceph", {}).get("fsid") for c in clusters]
        if len(fsids) != 1 or not fsids[0]:
            raise SyncError(f"provider cluster: expected one CephCluster with an ID in {self.provider_ns}, got {fsids}")

        endpoints = self.provider.get("ConfigMap", MON_ENDPOINTS, self.provider_ns)
        if not endpoints or not endpoints.get("data", {}).get("data"):
            raise SyncError(f"provider cluster: ConfigMap {MON_ENDPOINTS} is missing or empty")

        secrets = {}
        for driver, names in CSI_SECRETS.items():
            for name in names:
                secret = self.provider.get("Secret", name, self.provider_ns)
                if secret:
                    secrets[name] = secret
                else:
                    logger.warning("Secret %s does not exist in the provider cluster. Is %s in use?", name, driver)

        checker = self.provider.get("Secret", self.healthchecker_secret, self.provider_ns)
        data = (checker or {}).get("data", {})
        if not data.get("userID") or not data.get("userKey"):
            raise SyncError(f"provider cluster: Secret {self.healthchecker_secret} is missing, or has no userID and userKey")
        user = base64.b64decode(data["userID"]).decode()
        user = user if user.startswith("client.") else f"client.{user}"
        if user == "client.admin":
            raise SyncError(f"provider cluster: Secret {self.healthchecker_secret} holds the administrator of Ceph")
        return fsids[0], endpoints["data"], secrets, user, data["userKey"]

    def check_target(self, fsid):
        """Never overwrite the credentials of a Ceph cluster that runs in the consumer cluster itself"""
        secret = self.consumer.get("Secret", MON_SECRET, self.consumer_ns)
        if not secret or (secret["metadata"].get("labels") or {}).get(MANAGED_LABEL) == "true":
            return
        current = base64.b64decode(secret.get("data", {}).get("fsid", "")).decode()
        if current != fsid:
            raise SyncError(f"consumer cluster: Secret {MON_SECRET} belongs to another Ceph cluster ({current or 'no ID'})")

    def sync_connection(self):
        fsid, endpoints, secrets, user, key = self.read_provider()
        self.check_target(fsid)
        logger.debug("Ceph cluster %s, monitors %s", fsid, endpoints["data"])

        self.write(self.secret(MON_SECRET, {
            "fsid": b64(fsid),
            "cluster-name": b64(self.consumer_ns),
            "ceph-username": b64(user),
            "ceph-secret": key,
            # Rook needs these keys. The values tell it that they are not known, as in its own import script
            "mon-secret": b64("mon-secret"),
            "admin-secret": b64("admin-secret"),
        }))
        for name, secret in secrets.items():
            self.write(self.secret(name, secret["data"]))
        self.write_endpoints(endpoints)

    def secret(self, name, data):
        return {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": name, "namespace": self.consumer_ns, "labels": self.labels()},
            "type": "kubernetes.io/rook",
            "data": data,
        }

    def write_endpoints(self, endpoints):
        data = {"data": endpoints["data"], "maxMonId": endpoints.get("maxMonId", "0")}
        current = self.consumer.get("ConfigMap", MON_ENDPOINTS, self.consumer_ns)
        if current:
            # Rook writes this ConfigMap too, and lists the same monitors in any order
            if set(current.get("data", {}).get("data", "").split(",")) == set(data["data"].split(",")):
                data = {}
        else:
            data["mapping"] = "{}"
        self.write({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {"name": MON_ENDPOINTS, "namespace": self.consumer_ns, "labels": self.labels()},
            "data": data,
        }, exact=False)

    # StorageClasses

    def driver(self, storage_class):
        match = re.search(r"\.(rbd|cephfs)\.csi\.ceph\.com$", storage_class["provisioner"])
        return match.group(1) if match else None

    def wanted(self, storage_class):
        name = storage_class["metadata"]["name"]
        labels = storage_class["metadata"].get("labels") or {}
        if not self.classes[self.driver(storage_class)]["enabled"]:
            return False
        if labels.get(self.classes["excludeLabel"]) == "true":
            return False
        if any(p.match(name) for p in self.exclude):
            return False
        if self.include and not any(p.match(name) for p in self.include):
            return False
        cluster_id = storage_class.get("parameters", {}).get("clusterID")
        if cluster_id != self.provider_ns:
            logger.warning("Skipping StorageClass %s: it uses a RADOS namespace or a subvolume group (clusterID %s)",
                           name, cluster_id)
            return False
        return True

    def convert(self, source):
        name = source["metadata"]["name"]
        annotations = source["metadata"].get("annotations") or {}
        default = self.classes["defaultStorageClass"]
        is_default = name == default if default else annotations.get(DEFAULT_CLASS_ANNOTATION) == "true"
        labels = {k: v for k, v in (source["metadata"].get("labels") or {}).items() if not TOOL_LABELS.match(k)}
        parameters = {
            k: self.consumer_ns if k == "clusterID" or k.endswith("-secret-namespace") else v
            for k, v in source.get("parameters", {}).items()
        }
        result = {k: v for k, v in source.items() if k not in ("metadata", "provisioner", "parameters")}
        result.update({
            "metadata": {
                "name": name,
                "labels": {**labels, **self.labels()},
                "annotations": {DEFAULT_CLASS_ANNOTATION: "true" if is_default else None},
            },
            "provisioner": f"{self.driver_prefix}.{self.driver(source)}.csi.ceph.com",
            "parameters": parameters,
        })
        return result

    def sync_storage_classes(self):
        # Both lists have to be complete before anything is deleted
        source = [c for c in self.provider.list("StorageClass") if self.driver(c)]
        existing = {c["metadata"]["name"]: c for c in self.consumer.list("StorageClass")}
        wanted = {c["metadata"]["name"]: self.convert(c) for c in source if self.wanted(c)}

        default = self.classes["defaultStorageClass"]
        if default and default not in wanted:
            logger.warning("The default StorageClass %s is not among the synchronized ones", default)

        for name, storage_class in wanted.items():
            current = existing.get(name)
            if current and not self.is_managed(current):
                logger.warning("Skipping StorageClass %s: the consumer cluster has its own with this name", name)
                continue
            if not current:
                annotations = storage_class["metadata"]["annotations"]
                storage_class["metadata"]["annotations"] = {k: v for k, v in annotations.items() if v is not None}
            try:
                self.write(storage_class)
            except SyncError as e:
                # Most fields of a StorageClass are immutable. The old one stays, and still works
                self.errors += 1
                logger.error("StorageClass %s is not updated: %s", name, e)

        for name, current in existing.items():
            if self.is_managed(current) and name not in wanted:
                self.consumer.delete("StorageClass", name)
                logger.info("Deleted StorageClass %s, which is not wanted any more", name)

    @staticmethod
    def is_managed(storage_class):
        return (storage_class["metadata"].get("labels") or {}).get(MANAGED_LABEL) == "true"

    def run(self):
        steps = [self.sync_connection]
        if self.classes["enabled"]:
            steps.append(self.sync_storage_classes)
        for step in steps:
            try:
                step()
            except SyncError as e:
                self.errors += 1
                logger.error("%s", e)
        if self.errors:
            logger.error("Finished with %d error(s)", self.errors)
        else:
            logger.info("Everything is synchronized")
        return not self.errors


def main():
    parser = argparse.ArgumentParser(description="Use the Ceph cluster of another Kubernetes cluster")
    parser.add_argument("--config", required=True, help="Configuration file")
    parser.add_argument("--provider-kubeconfig", required=True, help="kubeconfig of the cluster that runs Ceph")
    args = parser.parse_args()

    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")
    try:
        with open(args.config, encoding="utf-8") as f:
            config = yaml.safe_load(f)
        ok = Sync(config, Kube("provider", args.provider_kubeconfig), Kube("consumer")).run()
    except (SyncError, OSError) as e:
        logger.error("%s", e)
        ok = False
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
