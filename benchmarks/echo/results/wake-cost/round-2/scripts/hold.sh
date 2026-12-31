#!/usr/bin/env bash
# hold.sh COMMAND...: one hold on hana: holds /tmp/base-benchmark-host.lock only while
# measuring, stops service-a and service-b meanwhile and restarts them however it
# exits, then runs COMMAND once. Every wait has a deadline.
set -Eeuo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE"
mkdir -p results
echo $$ >run.pid
event() { echo "$* $(date '+%F %T')" | tee -a results/events.log; }
stopped=0
restart() {
	trap '' HUP INT QUIT TERM
	set +e
	if [ $stopped = 1 ]; then
		sudo -n systemctl start service-a.service service-b.service
		sleep 5
		for unit in service-a.service service-b.service; do
			# A unit that failed to start is reset before it is started again.
			if [ "$(systemctl is-active $unit)" = failed ]; then sudo -n systemctl reset-failed $unit; fi
			systemctl is-active --quiet $unit || timeout 120 sudo -n systemctl start $unit
		done
	fi
	event "service-a: $(systemctl is-active service-a.service) service-b: $(systemctl is-active service-b.service)"
	rm -f "$HERE/run.pid"
}
trap 'status=$?; event "exit $status at line $LINENO: $BASH_COMMAND"; restart' EXIT
for signal in HUP INT QUIT TERM; do trap "event 'signal $signal'; exit 130" $signal; done
sha256sum -c --quiet bins.sha256
# (No priority gate: other agents' holds go first through the lock queue.)
exec 9>/tmp/base-benchmark-host.lock
event "waiting for the lock"
flock -w 14400 9
# The hold, from here until the services are back, stays within 40 minutes: 150 s are kept for restarting them.
hold_end=$((SECONDS + 2400 - 150))
event "lock held, load $(cut -d' ' -f1-3 /proc/loadavg)"
# Stop the services only once both have been active for 60 s, so a unit the last holder just restarted
# is not killed while starting; give up waiting after 5 minutes.
settled() {
	local unit since now
	now=$(python3 -c 'import time; print(int(time.monotonic() * 1e6))')
	for unit in service-a.service service-b.service; do
		systemctl is-active --quiet $unit || return 1
		since=$(systemctl show -p ActiveEnterTimestampMonotonic --value $unit)
		[ $((now - since)) -ge 60000000 ] || return 1
	done
}
deadline=$((SECONDS + 300))
until settled; do
	if [ $SECONDS -ge $deadline ]; then
		# Measure nothing: release the lock with the services as they are.
		event "services not settled after 5 minutes, measuring nothing; service-a: $(systemctl is-active service-a.service || true) service-b: $(systemctl is-active service-b.service || true)"
		exit 75
	fi
	sleep 5
done
event "services settled, service-a: $(systemctl is-active service-a.service) service-b: $(systemctl is-active service-b.service)"
sudo -n systemctl stop service-a.service service-b.service
stopped=1
event "service-a: $(systemctl is-active service-a.service || true) service-b: $(systemctl is-active service-b.service || true)"
sleep 20
remaining=$((hold_end - SECONDS))
event "measuring for at most $remaining s: $*"
HOLD_LEFT=$remaining timeout $remaining "$@" 9>&- >>results/progress.log 2>>results/errors.log
event "measured"
