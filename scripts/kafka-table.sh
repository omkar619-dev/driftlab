#!/usr/bin/env bash
# kafka-table.sh runs one Kafka client through the five faults of README.md's
# table, each run through the runner, bin/driftlab-run, and prints every run's
# verdict and numbers. It takes a name for the client, the settings to run it
# with, and the driver's command:
#
#	scripts/kafka-table.sh java defaults docker run --rm -i --network host driftlab-java:4.4.0
#
# Build the driver first: the script builds only the checker, the runner and
# the image the cut runs nft from. Run it on the machine that hosts the Kafka
# brokers, because the runner puts the faults in place through docker.
#
# No verdict is expected: the verdicts are what the table is made of. It exits
# 0 when every run got one, clean or failed, and 1 when any run is no
# evidence, because it is invalid or broke.
#
# RUNS sets how many times each fault runs (3), and SCENARIOS picks other
# scenarios than the table's. The settings check is one: with the leader's
# acknowledgement alone, a leader crash must lose acknowledged messages, or a
# clean table would prove nothing (DESIGN.md, Java and Python):
#
#	RUNS=5 SCENARIOS=leader-kill-live scripts/kafka-table.sh java acks-one docker run --rm -i --network host driftlab-java:4.4.0
#
# Each run's history, verdict and log land in a new directory of
# runs/kafka-table/, named after the client, the settings and the time, so no
# run overwrites the evidence of an earlier one.
set -u
cd "$(dirname "$0")/.." || exit 1

if [ $# -lt 3 ]; then
	echo "usage: [RUNS=n] [SCENARIOS=\"a b\"] scripts/kafka-table.sh client settings driver-command..." >&2
	exit 2
fi
client=$1
settings=$2
shift 2

runs=${RUNS:-3}
if ! [[ $runs =~ ^[1-9][0-9]*$ ]]; then
	echo "RUNS must be a whole number above 0, not \"$runs\"" >&2
	exit 2
fi
read -r -a scenarios <<<"${SCENARIOS:-leader-kill-live leader-kill-steady followers-pause follower-pause follower-cut}"

out=runs/kafka-table/$client-$settings-$(date +%Y%m%d-%H%M%S)
mkdir -p "$out"

echo "building from commit $(git rev-parse --short HEAD)"
go build -o bin/driftlab ./cmd/driftlab || exit 1
go build -C runner -o ../bin/driftlab-run . || exit 1
docker build -q -t driftlab-nft deploy/nft >/dev/null || exit 1
docker compose -f deploy/kafka.yaml up -d || exit 1
sleep 20 # give brokers that compose just started time to elect a controller

# driftlab check's exit code is a position in this list.
verdicts=(clean failed invalid "couldn't run")

echo "$client with $settings, RUNS=$runs: ${scenarios[*]}"
total=0
clean=0
failed=0
printf '%-4s %-20s %-10s %-12s %-10s %-10s %-10s %-10s %s\n' run scenario got unknown take wait recovery lag anomalies
for run in $(seq "$runs"); do
	for scenario in "${scenarios[@]}"; do
		total=$((total + 1))
		name=$scenario-$run
		# The runner's flags come before --, and the driver's command after.
		if bin/driftlab-run -scenario "$scenario" -settings "$settings" -- "$@" >"$out/$name.jsonl" 2>"$out/$name.log"; then
			bin/driftlab check "$out/$name.jsonl" >"$out/$name.txt"
			got=${verdicts[$?]}
		else
			got="run error"
		fi
		case $got in
		clean) clean=$((clean + 1)) ;;
		failed) failed=$((failed + 1)) ;;
		esac

		# How many publishes ended unknown, out of all of them, from the
		# verdict line, such as "1712/3200".
		unknown=$(head -1 "$out/$name.txt" 2>/dev/null | awk '{print $3 "/" $5}')

		# The longest the client took to take a value, from the runner's pipe
		# check: seconds here mean its send call stopped the writer.
		take=$(sed -n 's/^pipe check: .* and \(.*\) at the slowest.*/\1/p' "$out/$name.log")

		# Keep the duration from "wait producer: the longest wait from a publish
		# to its ack was 15.453s (value 548)" and from "lag consumer: the
		# longest wait from an ack to its delivery was 13.801s (value 3)", and
		# the middle of "recovery consumer: caught up 13.006s after the faults
		# ended".
		line=$(grep -m1 '^wait' "$out/$name.txt" 2>/dev/null)
		waited=${line#*was }
		waited=${waited%% *}
		line=$(grep -m1 '^recovery' "$out/$name.txt" 2>/dev/null)
		recovery=${line#*: }
		recovery=${recovery% after the faults ended}
		recovery=${recovery#caught up }
		recovery=${recovery% caught up} # "never caught up" becomes "never"
		line=$(grep -m1 '^lag' "$out/$name.txt" 2>/dev/null)
		lag=${line#*was }
		lag=${lag%% *}

		# The anomaly kinds the checker reported, each with how many there
		# were, such as "inconsistent-offsets:2 lost-write:2".
		kinds=$(grep -v -E '^(verdict|invalid|wait|recovery|lag)' "$out/$name.txt" 2>/dev/null | cut -d' ' -f1 | sort | uniq -c | awk '{printf "%s:%s ", $2, $1}')

		printf '%-4s %-20s %-10s %-12s %-10s %-10s %-10s %-10s %s\n' "$run" "$scenario" "$got" "${unknown:--}" "${take:--}" "${waited:--}" "${recovery:--}" "${lag:--}" "${kinds:--}"
	done
done

echo "$total runs: $clean clean, $failed failed, $((total - clean - failed)) with no verdict; see $out/"
[ $((clean + failed)) -eq "$total" ]
