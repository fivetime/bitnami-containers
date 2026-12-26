# Copyright Broadcom, Inc. All Rights Reserved.
# SPDX-License-Identifier: APACHE-2.0

# Synchronizes the connection to a Rook-Ceph cluster from another Kubernetes cluster. Used by the ceph-consumer chart

FROM python:3.12-alpine

ARG KUBECTL_VERSION=v1.36.3
ARG TARGETARCH=amd64

RUN apk add --no-cache ca-certificates \
    && wget -qO /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
    && wget -qO /tmp/kubectl.sha256 "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256" \
    && echo "$(cat /tmp/kubectl.sha256)  /usr/local/bin/kubectl" | sha256sum -c - \
    && chmod +x /usr/local/bin/kubectl \
    && rm /tmp/kubectl.sha256 \
    && pip install --no-cache-dir pyyaml==6.0.3

COPY scripts/sync.py /app/sync.py

WORKDIR /app
USER 65532:65532
ENTRYPOINT ["python3", "/app/sync.py"]
