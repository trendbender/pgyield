#!/bin/sh
# Example deploy job. Put your real steps here: migrate, restart, smoke test.
# The queue starts it only when no heavy or light job is running; resumable ones have stopped at a checkpoint.
# Arguments of the job (pgyield add deploy --args '{"version": "1.2.3"}') arrive as JSON in PGYIELD_ARGS.
set -eu
echo "deploying: $PGYIELD_ARGS"
sleep 3
echo "deploy finished"
