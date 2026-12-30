#!/usr/bin/env python3
"""Stops the leading pod again and again, in turns in three ways:
  gentle  the pod is deleted and has time to stop
  forced  the pod is deleted at once; Kubernetes still sends the signal to stop
  killed  the process dies without a warning, if killer.py runs in the pods
Which way is next depends only on the time, so a restart of this script changes nothing.
`back` is the time in seconds until the stopped pod can answer again. Runs in the cluster,
needs the right to delete these pods. Only the standard library.
usage: chaos.py <minutes between two stops> <service of the pods> <port of killer.py, 0: none>
                <end, seconds since 1970, 0: never> <pod> <pod> ..."""
import http.client, json, os, ssl, sys, time, urllib.request

MINUTES, SERVICE, KILLER, END, PODS = float(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5:]
KINDS = ["gentle", "forced", "killed"] if KILLER else ["gentle", "forced"]
BROKEN = (OSError, http.client.HTTPException)
ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount/"
KEY = {"api-key": os.environ.get("GRAURI_API_KEY", "")}
space = open(ACCOUNT + "namespace").read()
trust = ssl.create_default_context(cafile=ACCOUNT + "ca.crt")


def leader():
    for p in PODS:
        try:
            r = urllib.request.Request(f"http://{p}.{SERVICE}:6333/metrics", headers=KEY)
            if "grauri_leader 1" in urllib.request.urlopen(r, timeout=3).read().decode():
                return p
        except BROKEN:
            pass


def stop(pod, kind):
    if kind == "killed":
        r = urllib.request.Request(f"http://{pod}.{SERVICE}:{KILLER}/", b"", KEY, method="POST")
        return urllib.request.urlopen(r, timeout=20).read()
    grace = 0 if kind == "forced" else 30
    url = f"https://kubernetes.default.svc/api/v1/namespaces/{space}/pods/{pod}?gracePeriodSeconds={grace}"
    r = urllib.request.Request(url, method="DELETE", headers={"authorization": "Bearer " + open(ACCOUNT + "token").read()})
    urllib.request.urlopen(r, timeout=20, context=trust).read()


def ready(pod):
    try:
        return urllib.request.urlopen(f"http://{pod}.{SERVICE}:6333/readyz", timeout=1).status == 200
    except BROKEN:
        return False


def back(pod, since, most):
    """Seconds until the pod was away and then ready again; None if that was not seen."""
    away = False
    while time.time() - since < most:
        if ready(pod):
            if away:
                return round(time.time() - since, 1)
        else:
            away = True
        time.sleep(0.1)


n = 0
while True:
    turn = int(time.time() / (MINUTES * 60)) + 1
    time.sleep(max(0, turn * MINUTES * 60 - time.time()))
    if END and time.time() > END:
        print("no more stops", flush=True)
        while True:
            time.sleep(3600)
    pod = leader()
    if not pod:
        print("no leader found", flush=True)
        continue
    kind = KINDS[turn % len(KINDS)]
    n += 1
    since = time.time()
    line = {"stopped": n, "pod": pod, "kind": kind, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(since))}
    try:
        stop(pod, kind)
    except BROKEN as e:
        line["error"] = str(e)
    line["back"] = back(pod, since, MINUTES * 40)
    print(json.dumps(line), flush=True)
