#!/usr/bin/env python3
"""Stops the leading pod again and again, in turns gently and by force. Runs in the
cluster, needs the right to delete these pods. Only the standard library.
usage: chaos.py <minutes between two stops> <service of the pods> <pod> <pod> ..."""
import json, os, ssl, sys, time, urllib.request

MINUTES, SERVICE, PODS = float(sys.argv[1]), sys.argv[2], sys.argv[3:]
ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount/"
space = open(ACCOUNT + "namespace").read()
trust = ssl.create_default_context(cafile=ACCOUNT + "ca.crt")


def leader():
    for p in PODS:
        try:
            r = urllib.request.Request(f"http://{p}.{SERVICE}:6333/metrics", headers={"api-key": os.environ.get("GRAURI_API_KEY", "")})
            if "grauri_leader 1" in urllib.request.urlopen(r, timeout=3).read().decode():
                return p
        except OSError:
            pass


n = 0
while True:
    time.sleep(MINUTES * 60)
    pod = leader()
    if not pod:
        print("no leader found", flush=True)
        continue
    n += 1
    grace = 0 if n % 2 else 30
    url = f"https://kubernetes.default.svc/api/v1/namespaces/{space}/pods/{pod}?gracePeriodSeconds={grace}"
    r = urllib.request.Request(url, method="DELETE", headers={"authorization": "Bearer " + open(ACCOUNT + "token").read()})
    try:
        urllib.request.urlopen(r, timeout=20, context=trust).read()
        print(json.dumps({"stopped": n, "pod": pod, "gently": grace > 0, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}), flush=True)
    except OSError as e:
        print(f"{pod}: {e}", flush=True)
