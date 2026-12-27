#!/usr/bin/env bash
set -euo pipefail
# Use a disposable agent. Never echo secrets or enable shell tracing.
export AZURE_CONFIG_DIR="$(mktemp -d)"
trap 'rm -rf "$AZURE_CONFIG_DIR"' EXIT
az login --service-principal --username "$ARM_CLIENT_ID" --password "$ARM_CLIENT_SECRET" --tenant "$ARM_TENANT_ID" --output none
az account set --subscription "$ARM_SUBSCRIPTION_ID"
export DATABRICKS_HOST="$(python3 -c 'import json,os;print(json.load(open(os.environ["ARM_PARAMETERS"]))["parameters"]["workspaceUrl"]["value"])')"
export DATABRICKS_AUTH_TYPE=azure-cli
TARGET="$(python3 -c 'import json,os;print(json.load(open(os.environ["ARM_PARAMETERS"]))["parameters"]["notebookPath"]["value"].rsplit("/",1)[0])')"
databricks workspace mkdirs "$TARGET"
databricks workspace import-dir notebooks "$TARGET" --overwrite
az deployment group validate --resource-group "$AZURE_RESOURCE_GROUP" --template-file deployment/arm-template.json --parameters "@$ARM_PARAMETERS" --output none
az deployment group create --resource-group "$AZURE_RESOURCE_GROUP" --mode Incremental --template-file deployment/arm-template.json --parameters "@$ARM_PARAMETERS" --output none
# Identity, network, source grants, SHIR registration and SQL DDL are prerequisites/manual approvals.
# Run ADF PL_Main in sandbox after verifying access; don't run against production automatically.
