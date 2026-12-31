#!/bin/bash
# The complete test run before a release. Every test writes its whole output to a file of its own,
# and only exit codes decide.
#
# usage: tests/run.sh [--allow <test>[,<test> ...]] [--list] [<test> ...]
#
# Without names every test runs, with names only these. --list prints the names and what they need.
# A test that lacks what it needs does not run, and that fails the run unless --allow names the test.
# The table at the end has the exit code and the seconds of every test. The run ends with 1 if a
# test failed or did not run, otherwise with 0.
#
#   GRAURI_BIN         the program to test
#   TORTURE_BIN        the program of src/bin/torture.rs (default: torture beside GRAURI_BIN)
#   OLD_BIN            an older program, for the tests of upgrades
#   QDRANT_URL         a Qdrant server for the comparisons, like http://127.0.0.1:6333, with gRPC on
#                      the next port. Its collections are deleted
#   QDRANT_TOKENS_URL  a second Qdrant server, with tokens turned on and the API key QDRANT_TOKENS_KEY
#   S3_URL             an empty bucket on an S3 server, like https://address/bucket, with S3_KEY and
#                      S3_SECRET, and with S3_CA, the certificate of the authority of that server
#   NFS_DIR            a directory on NFS, like /mnt/node2 after tests/nfs/setup.sh
#   MODELS_DIR         model files, with MODEL_NAME and MODEL_REFERENCE for tests/compat/models.py and
#                      ZOO_REFERENCES, the folder with the files of tests/compat/zoo-reference.py
#   GRAURI_COMMIT      the commit of the sources, as in the build (default: what git says)
#   PYTHON             a Python with the packages of tests/requirements.txt (default: python3)
#   RESULTS            the folder for the outputs (default: a new one in the temporary folder)

# Some tests start many servers and keep many connections.
ulimit -n 65536 2> /dev/null || ulimit -n "$(ulimit -Hn)"
self=$(cd "$(dirname "$0")" && pwd)/$(basename "$0")

if [ "$1" = --beside ]; then # --beside <port> <command ...>: the command runs beside a new, empty server
  port=$2; shift 2
  answers() { (exec 3<> "/dev/tcp/127.0.0.1/$port") 2> /dev/null; }
  # A server that is there already would be tested instead of the program.
  if answers; then echo "port $port is in use"; exit 1; fi
  data=$(mktemp -d) && said=$(mktemp) || exit 2
  trap 'echo "output of the server:"; cat "$said"; rm -rf "$data" "$said"' EXIT
  GRAURI_DATA=$data GRAURI_ADDRESS=127.0.0.1:$port GRAURI_GRPC_ADDRESS=127.0.0.1:$((port + 1)) "$GRAURI_BIN" > "$said" 2>&1 &
  server=$!
  for _ in $(seq 150); do
    if answers || ! kill -0 "$server" 2> /dev/null; then break; fi
    sleep 0.2
  done
  if answers; then "$@"; e=$?; else echo "the server did not start"; e=1; fi
  # The server must still be there, and stop without a fault.
  kill "$server" || e=1
  wait "$server"; s=$?
  [ $s = 0 ] || { echo "the server ended with $s"; e=1; }
  # A panic in one task does not end the server.
  ! grep -q "panicked at" "$said" || { echo "the server had a panic"; e=1; }
  exit $e
fi

if [ "$1" = --tokens ]; then # --tokens <command ...>: the command and its server use the key of the second Qdrant server
  shift
  export GRAURI_TOKENS=true GRAURI_API_KEY=$QDRANT_TOKENS_KEY TOKEN_KEY=$QDRANT_TOKENS_KEY
  exec "$@"
fi

if [ "$1" = --rust ]; then # --rust <file that gets this output>: all Rust tests, and every file ran
  CARGO_TERM_COLOR=never cargo test --release --no-fail-fast; e=$?
  for f in tests/*.rs; do
    grep -qF "Running $f (" "$2" || { echo "did not run: $f"; e=1; }
  done
  awk '/^ +Running /{ f = $2 }
       /^test result:/{ if (f ~ /^tests\// && $0 ~ /\. 0 passed;/) { print "no test ran in " f; bad = 1 }; f = "" }
       END { exit bad }' "$2" || e=1
  exit $e
fi

usage() { sed -n '2,/^$/s/^# \{0,1\}//p' "$self"; exit "$1"; }
allow=" " list= chosen=()
while [ $# -gt 0 ]; do
  case $1 in
    --allow) [ -n "$2" ] || usage 2; allow="$allow${2//,/ } "; shift 2;;
    --list) list=1; shift;;
    -h|--help) usage 0;;
    -*) usage 2;;
    *) chosen+=("$1"); shift;;
  esac
done

# Paths are given from the folder of the caller, and the tests run in the repository.
here() { case $1 in ''|/*) echo "$1";; *) echo "$PWD/$1";; esac; }
GRAURI_BIN=$(here "$GRAURI_BIN"); OLD_BIN=$(here "$OLD_BIN"); NFS_DIR=$(here "$NFS_DIR")
TORTURE_BIN=$(here "${TORTURE_BIN:-${GRAURI_BIN:+$(dirname "$GRAURI_BIN")/torture}}")
MODELS_DIR=$(here "$MODELS_DIR"); MODEL_REFERENCE=$(here "$MODEL_REFERENCE"); ZOO_REFERENCES=$(here "$ZOO_REFERENCES")
[ -z "$S3_CA" ] || S3_CA=$(here "$S3_CA")
PYTHON=${PYTHON:-python3}
case $PYTHON in */*) PYTHON=$(here "$PYTHON");; esac
if [ -z "$list" ]; then
  RESULTS=$(here "${RESULTS:-$(mktemp -d "${TMPDIR:-/tmp}/grauri-tests-XXXXXX")}")
  mkdir -p "$RESULTS" || exit 2
  work=$(mktemp -d "${TMPDIR:-/tmp}/grauri-run-XXXXXX") || exit 2
  trap 'rm -rf "$work"' EXIT
  # The Rust tests and other work build programs again during the run, so copies are tested.
  copy() { if [ -f "$1" ] && [ -x "$1" ]; then cp "$1" "$work/$2" && echo "$work/$2"; else echo "$1"; fi; }
  GRAURI_BIN=$(copy "$GRAURI_BIN" grauri); OLD_BIN=$(copy "$OLD_BIN" older); TORTURE_BIN=$(copy "$TORTURE_BIN" torture)
fi
cd "$(dirname "$self")/.." || exit 2
# With these settings a test would do something else, or only a part of its work.
for v in $(compgen -e); do
  case $v in
    GRAURI_BIN|GRAURI_COMMIT) ;;
    GRAURI_*|BACKUP_TEST_DIR|CELLS|FAILOVER_TLS|GRPC|LARGE|LOG|METRICS|NET|ON_DISK|ONLY|PARTS|PORT|QUANTIZED|ROOT|SEED) unset "$v";;
  esac
done
# Local servers are asked directly, and a test that is stopped has written all it printed.
export GRAURI_BIN QDRANT_TOKENS_KEY PYTHONUNBUFFERED=1 NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,$NO_PROXY}"
export no_proxy=$NO_PROXY
read -r _ _ _ _ own _ < /proc/$$/stat
# A signal, also the one of a terminal that is gone, ends the test that runs. The others count as not run.
stop=; trap 'stop=1' INT TERM HUP
# A wrong setting ends the program after its first line, which has the version and the commit.
line=
if [ -z "$list" ] && [ -f "$GRAURI_BIN" ] && [ -x "$GRAURI_BIN" ]; then line=$(GRAURI_TOKENS=wrong timeout 10 "$GRAURI_BIN" 2> /dev/null | head -n 1); fi

on_nfs() { [ "$(stat -f -c %T "$1" 2> /dev/null)" = nfs ]; }

sources() { # the commit of the sources, found like in build.rs
  local now
  read -r now _ <<< "$GRAURI_COMMIT"
  if [ -z "$now" ] && [ -e .git ]; then
    now=$(git -c safe.directory='*' rev-parse HEAD 2> /dev/null)
    [ -z "$(git -c safe.directory='*' status --porcelain -- src web proto tests build.rs Cargo.toml Cargo.lock 2> /dev/null)" ] || now=$now-dirty
  fi
  echo "${now:-unknown}"
}

left() { # the programs of an earlier test or run that are still there in this network
  local p
  for p in $(find /proc/[0-9]*/exe -maxdepth 0 -lname '*/grauri-run-*' 2> /dev/null); do
    [ "$(readlink "${p%exe}ns/net")" != "$(readlink /proc/self/ns/net)" ] || echo "${p//[!0-9]/}"
  done
}

lacks() { # says what is missing of the need $1
  case $1 in
    bin) [ -f "$GRAURI_BIN" ] && [ -x "$GRAURI_BIN" ] || echo "GRAURI_BIN is not a program";;
    commit) local now; now=$(sources)
      case $now in
        unknown|*-dirty) echo "the sources are at commit $now";;
        "${line##* }") ;;
        *) echo "GRAURI_BIN says \"$line\", the sources are at commit $now";;
      esac;;
    old) [ -f "$OLD_BIN" ] && [ -x "$OLD_BIN" ] || echo "OLD_BIN is not a program";;
    torture) [ -f "$TORTURE_BIN" ] && [ -x "$TORTURE_BIN" ] || echo "TORTURE_BIN is not a program";;
    qdrant) [ -n "$QDRANT_URL" ] || echo "QDRANT_URL is not set";;
    tokens) [ -n "$QDRANT_TOKENS_URL" ] && [ -n "$QDRANT_TOKENS_KEY" ] || echo "QDRANT_TOKENS_URL and QDRANT_TOKENS_KEY are not set";;
    s3) [ -n "$S3_URL" ] && [ -n "$S3_KEY" ] && [ -n "$S3_SECRET" ] || echo "S3_URL, S3_KEY and S3_SECRET are not set";;
    ca) [ -f "$S3_CA" ] || echo "S3_CA is not a file";;
    nfs) on_nfs "$NFS_DIR" || echo "NFS_DIR is not a directory on NFS";;
    nodes) on_nfs /mnt/node1 && on_nfs /mnt/node2 || echo "/mnt/node1 and /mnt/node2 of tests/nfs/setup.sh are not there";;
    model) [ -d "$MODELS_DIR" ] && [ -n "$MODEL_NAME" ] && [ -f "$MODEL_REFERENCE" ] || echo "MODELS_DIR, MODEL_NAME and MODEL_REFERENCE are not set";;
    zoo) [ -d "$MODELS_DIR" ] && [ -d "$ZOO_REFERENCES" ] || echo "MODELS_DIR and ZOO_REFERENCES are not set";;
    root) [ "$(id -u)" = 0 ] || echo "it needs root";;
    cargo-*) cargo "${1#cargo-}" --version > /dev/null 2>&1 || echo "cargo ${1#cargo-} is not installed";;
    py:*) $PYTHON -c "import ${1#py:}" > /dev/null 2>&1 || echo "$PYTHON cannot import ${1#py:}";;
    *) command -v "$1" > /dev/null || echo "$1 is not installed";;
  esac
}

named() { # is the test $2, or the test of which it is one of three runs, in the list $1?
  case " $1 " in *" $2 "*|*" ${2%-[123]} "*) return 0;; esac
  return 1
}

all=" " part=0 rows=() failed=() missing=()
row() { rows+=("$(printf '%-20s %4s %8s' "$1" "$2" "$3")${4:+  $4}"); }

t() { # t <name> <needs> <seconds after which it is stopped> <command ...>
  local name=$1 needs=$2 limit=$3 need why= start seconds e job group gone note=
  shift 3
  all="$all$name "
  [ ${#chosen[@]} = 0 ] || named "${chosen[*]}" "$name" || return 0
  part=$((part + 1))
  if [ -n "$list" ]; then printf '%-20s %s\n' "$name" "$needs"; return 0; fi
  rm -f "$RESULTS/$name.txt"
  for need in $needs; do why=${why:-$(lacks "$need")}; done
  [ -z "$stop" ] || why="the run was interrupted"
  if [ -n "$why" ] && named "$allow" "$name" && [ -z "$stop" ]; then row "$name" - - "not run, and allowed: $why"; return 0; fi
  # Its server would be tested instead of the program. One that was just killed needs a moment to end.
  [ -n "$why" ] || for _ in 1 2 3 4 5; do gone=$(left); [ -n "$gone" ] || break; sleep 1; done
  [ -z "$gone" ] || why="a program of an earlier test is still there, process ${gone//$'\n'/ }"
  if [ -n "$why" ]; then row "$name" - - "not run: $why"; missing+=("$name"); return 0; fi
  echo "$(date +%H:%M:%S) $name"
  rm -f "$work/group"; start=$SECONDS
  # The test notes its process group first.
  timeout -k 10 "$limit" bash -c 'read -r _ _ _ _ group _ < /proc/$$/stat; echo "$group" > "$0"; exec "$@"' "$work/group" "$@" \
    > "$RESULTS/$name.txt" 2>&1 < /dev/null &
  job=$!
  # A signal ends the waiting before the test is over.
  while wait "$job"; e=$?; kill -0 "$job" 2> /dev/null; do kill "$job"; note="interrupted"; done
  seconds=$((SECONDS - start))
  # What a test leaves behind must not disturb the next one.
  group=$(cat "$work/group" 2> /dev/null)
  case $group in ''|*[!0-9]*|"$own") ;; *) kill -KILL -- "-$group" 2> /dev/null;; esac
  [ $e = 0 ] || failed+=("$name")
  [ $e = 0 ] || [ $seconds -lt "$limit" ] || note="stopped after $limit seconds"
  row "$name" $e $seconds "$note"
}

thrice() { # the same test three times: every run must pass
  local name=$1 i
  shift
  for i in 1 2 3; do t "$name-$i" "$@"; done
}

py() { echo "$PYTHON tests/$1"; }
beside=(bash "$self" --beside 7333); G=http://127.0.0.1:7333

# The Rust tests test the sources and the others the program, so both must be from one commit.
t program "bin commit" 60 echo "$line"
t fmt "cargo-fmt" 600 cargo fmt --check
t clippy "cargo-clippy" 7200 cargo clippy --all-targets -- -D warnings
t licences "cargo" 300 $PYTHON licenses.py --check
t rust "cargo" 21600 bash "$self" --rust "$RESULTS/rust.txt"

t names "bin py:qdrant_client" 600 $(py compat/names.py) "$GRAURI_BIN" "$work/names"
t attacks "bin" 600 $(py compat/attacks.py) "$GRAURI_BIN"
t accounts "bin py:qdrant_client" 600 $(py compat/accounts.py) "$GRAURI_BIN"
t company "bin py:cryptography" 600 $(py compat/company.py) "$GRAURI_BIN"
t secure "bin openssl py:qdrant_client" 600 $(py compat/secure.py) "$GRAURI_BIN"
t snapshots "bin py:qdrant_client py:requests" 600 "${beside[@]}" $(py compat/snapshots.py) $G
t stored "bin py:qdrant_client py:numpy" 900 $(py compat/stored.py) "$GRAURI_BIN"
t documents "bin py:qdrant_client" 560 $(py compat/documents.py) "$GRAURI_BIN"
t explain "bin py:numpy" 560 $(py compat/explain.py) "$GRAURI_BIN"
t slow-clients "bin py:qdrant_client" 560 $(py compat/slow_clients.py) "$GRAURI_BIN"
t codes "bin py:qdrant_client py:numpy" 1200 $(py compat/codes.py) "$GRAURI_BIN"
thrice stranger "bin py:qdrant_client" 100 $(py compat/stranger.py) "$GRAURI_BIN"
t cells-faults "bin" 900 $(py cells/faults.py) "$GRAURI_BIN" 240
t crowd "bin" 600 $(py compat/crowd.py) local "$GRAURI_BIN" 4
t cells-life "bin openssl" 1500 $(py cells/life.py) "$GRAURI_BIN"
t frameworks "bin py:langchain_qdrant py:llama_index py:haystack_integrations py:mem0" 600 \
  env HAYSTACK_TELEMETRY_ENABLED=False MEM0_TELEMETRY=False "${beside[@]}" $(py integrations/frameworks.py) $G

t payloads "bin root py:qdrant_client py:requests" 560 $(py compat/payloads.py) "$GRAURI_BIN"
t full-leader "bin root" 110 $(py compat/full.py) "$GRAURI_BIN" leader
t full-pair "bin root" 110 $(py compat/full.py) "$GRAURI_BIN" pair
thrice overwrite "bin root" 400 $(py compat/overwrite.py) "$GRAURI_BIN"
t leaving "bin py:numpy" 900 $(py compat/leaving.py) "$GRAURI_BIN"
t memory "bin root py:numpy" 1800 $(py compat/memory.py) "$GRAURI_BIN"
t group "bin root ip" 900 env GRAURI_FLUSH_BYTES=300000 GRAURI_GROUP_FILE_BYTES=100000 NET=96 $(py group/faults.py) "$GRAURI_BIN" 480
t group-hang "bin nodes root ip iptables" 300 env HANG_DIR=/mnt/node1 HANG_NODE=node1 NET=97 $(py group/faults.py) "$GRAURI_BIN" 60 hang

t versions "bin old" 560 $(py compat/versions.py) "$OLD_BIN" "$GRAURI_BIN"
t regress "bin old py:qdrant_client" 1800 $(py compat/regress.py) "$OLD_BIN" "$GRAURI_BIN"

t compare "bin qdrant py:qdrant_client" 600 "${beside[@]}" $(py compat/compare.py) "$QDRANT_URL" $G
t compare-grpc "bin qdrant py:qdrant_client" 600 env GRPC=1 "${beside[@]}" $(py compat/compare.py) "$QDRANT_URL" $G
t compare-quantized "bin qdrant py:qdrant_client" 600 env QUANTIZED=1 "${beside[@]}" $(py compat/compare.py) "$QDRANT_URL" $G
t compare-on-disk "bin qdrant py:qdrant_client" 600 env ON_DISK=1 "${beside[@]}" $(py compat/compare.py) "$QDRANT_URL" $G
t features "bin qdrant py:qdrant_client" 600 "${beside[@]}" $(py compat/features.py) "$QDRANT_URL" $G
t features-grpc "bin qdrant py:qdrant_client" 600 env GRPC=1 "${beside[@]}" $(py compat/features.py) "$QDRANT_URL" $G
t moving "bin qdrant py:qdrant_client" 600 "${beside[@]}" $(py compat/moving.py) "$QDRANT_URL" $G "$GRAURI_BIN"
t tokens "bin tokens py:qdrant_client" 600 bash "$self" --tokens "${beside[@]}" $(py compat/tokens.py) "$QDRANT_TOKENS_URL" $G

s3=("$S3_URL" "$S3_KEY" "$S3_SECRET" "$S3_CA")
t backup "bin s3 ca py:qdrant_client py:boto3 py:requests" 330 $(py compat/backup.py) "$GRAURI_BIN" "${s3[@]}"
t restore "bin s3 root py:boto3 py:requests" 1800 $(py compat/restore.py) "$GRAURI_BIN" "${s3[@]}"
t restore-older "bin s3 old py:boto3 py:requests" 600 env ONLY=versions $(py compat/restore.py) "$GRAURI_BIN" "${s3[@]}" "$OLD_BIN"
t cells-life-backup "bin s3" 900 env PORT=8700 S3="$S3_URL" $(py cells/life.py) "$GRAURI_BIN" backup moment moving away refused

t models "bin model py:qdrant_client py:numpy" 600 $(py compat/models.py) "$GRAURI_BIN" "$MODELS_DIR" "$MODEL_NAME" "$MODEL_REFERENCE"
t zoo "bin zoo py:qdrant_client py:numpy" 1800 $(py compat/zoo.py) "$GRAURI_BIN" "$MODELS_DIR" "$ZOO_REFERENCES"/*.json

t nfs-points "torture nodes root" 180 $(py nfs/torture.py) "$TORTURE_BIN" points 90 6
t nfs-kill "torture nodes root" 150 $(py nfs/torture.py) "$TORTURE_BIN" kill 60 6
t nfs-takeover "torture nodes root iptables" 150 $(py nfs/torture.py) "$TORTURE_BIN" takeover 60 6
t nfs-failover "bin nodes root iptables" 260 $(py nfs/failover.py) "$GRAURI_BIN" 160 cut freeze kill stop hang
t nfs-crash "bin nfs py:qdrant_client" 90 bash -c 'd=$(mktemp -d "$1/crash-XXXXXX") && shift && "$@" "$d" 50 && rm -rf "$d"' \
  crash "$NFS_DIR" $(py compat/crash.py) "$GRAURI_BIN"

# A test that nobody added above would be forgotten. These are left out on purpose: they measure
# speed, run for hours, need Kubernetes or other programs, or belong to another test.
apart=(compat/{chaos,common,ha_load,killer,million,ready,scale,soak,speed,zoo-reference}.py integrations/{dify,open_webui,n8n/embeddings}.py)
[ ${#chosen[@]} != 0 ] || for f in tests/*/*.py tests/*/*/*.py; do
  named "${apart[*]}" "${f#tests/}" || grep -qF "(py ${f#tests/})" "$self" || { row "$f" - - "not run: tests/run.sh does not know it"; missing+=("$f"); }
done
# A name that no test has would otherwise look like a test that passed.
for name in "${chosen[@]}" $allow; do
  case $all in
    *" $name "*|*" $name-1 "*) ;;
    *) row "$name" - - "not run: no test has this name"; missing+=("$name");;
  esac
done
[ -z "$list" ] || exit 0
echo
printf '%-20s %4s %8s\n' test exit seconds
printf '%s\n' "${rows[@]}"
echo
echo "outputs: $RESULTS"
[ -z "$line" ] || echo "program: $line"
[ ${#chosen[@]} = 0 ] || echo "only a part: $part of $(wc -w <<< "$all") tests were chosen"
[ ${#failed[@]} = 0 ] || echo "failed: ${failed[*]}"
[ ${#missing[@]} = 0 ] || echo "not run: ${missing[*]}"
[ ${#failed[@]} = 0 ] && [ ${#missing[@]} = 0 ] || exit 1
