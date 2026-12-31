#!/bin/bash
# chain.sh: hold wake-2a (measure-a.sh), then, 90 s after it releases the lock so that waiting holders go first, hold
# wake-2b (measure-b.sh). Each is its own hold under hold.sh, at most 45 minutes.
cd "$(dirname "$0")"
./hold.sh python3 -I nothp.py ./measure-a.sh
echo "hold a exit $? $(date '+%F %T')" >> chain.log
sleep 90
./hold.sh python3 -I nothp.py ./measure-b.sh
echo "hold b exit $? $(date '+%F %T')" >> chain.log
