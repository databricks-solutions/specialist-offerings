#!/usr/bin/env bash
# Azure Event Hubs for the ETF surveillance reference build (idempotent). Telemetry goes to Lakebase, so there is no telemetry hub.
# Usage: OWNER=<your email> LOC=<azure region> [RG=...] [NS=...] [REMOVE_AFTER=YYYY-MM-DD] ./create_infra.sh
set -euo pipefail
RG=${RG:-rg-etf-surveillance}; NS=${NS:-ehns-etf-surveillance}; LOC=${LOC:?set LOC to the Azure region of the workspace}
TAGS="Owner=${OWNER:?set OWNER to your email} RemoveAfter=${REMOVE_AFTER:-none} purpose=etf-surveillance"
az group create -n $RG -l $LOC --tags $TAGS -o none
az eventhubs namespace create -g $RG -n $NS -l $LOC --sku Standard --capacity 2 --tags $TAGS -o none
for hub in etf-prices:8 etf-facts:4 etf-alerts:4; do
  az eventhubs eventhub create -g $RG --namespace-name $NS -n ${hub%%:*} --partition-count ${hub##*:} --retention-time-in-hours 168 --cleanup-policy Delete -o none
done
az eventhubs namespace authorization-rule create -g $RG --namespace-name $NS -n etf-pipeline --rights Listen Send -o none
az eventhubs namespace authorization-rule create -g $RG --namespace-name $NS -n etf-producer --rights Send -o none
az eventhubs eventhub list -g $RG --namespace-name $NS --query "[].{hub:name,partitions:partitionCount}" -o table
