#!/bin/sh
set -eu

cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="pipecat-echo-$$"
trap 'docker compose down --volumes --rmi local' EXIT
docker compose up --build --exit-code-from tests --attach tests || {
    status=$?
    docker compose logs --tail 25 ast20 ast21 ast22 ast23 ast24
    exit "$status"
}
