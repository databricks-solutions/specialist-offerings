"""Model Serving endpoint for the ETF model @champion. action=up creates/updates it (CPU Small, inference table on,
--scale_to_zero: true between sessions, false for latency-sensitive runs); action=down deletes it (endpoints have
no 'stop'). Prints a JSON summary."""
import json
import argparse

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import (AiGatewayConfig, AiGatewayInferenceTableConfig, EndpointCoreConfigInput,
                                            ServedEntityInput)
from mlflow import MlflowClient
import mlflow

ap = argparse.ArgumentParser()
ap.add_argument("--action", choices=["up", "down"], default="up")
ap.add_argument("--scale_to_zero", default="true")
ap.add_argument("--endpoint", required=True)
ap.add_argument("--model_name", required=True)
ap.add_argument("--catalog", required=True)
ap.add_argument("--schema", required=True)
a = ap.parse_args()

w = WorkspaceClient()
existing = {e.name for e in w.serving_endpoints.list()}


def down():
    if a.endpoint in existing:
        w.serving_endpoints.delete(a.endpoint)
        print(f"deleted {a.endpoint}")
    else:
        print(f"{a.endpoint} does not exist")


def up():
    mlflow.set_registry_uri("databricks-uc")
    ver = MlflowClient().get_model_version_by_alias(a.model_name, "champion").version
    entity = ServedEntityInput(entity_name=a.model_name, entity_version=str(ver), workload_size="Small",
                               scale_to_zero_enabled=a.scale_to_zero.lower() == "true", name="champion")
    if a.endpoint in existing:
        w.serving_endpoints.update_config_and_wait(a.endpoint, served_entities=[entity])
        print(f"updated {a.endpoint} -> {a.model_name} v{ver}")
    else:
        w.serving_endpoints.create_and_wait(
            name=a.endpoint, config=EndpointCoreConfigInput(name=a.endpoint, served_entities=[entity]),
            ai_gateway=AiGatewayConfig(inference_table_config=AiGatewayInferenceTableConfig(
                catalog_name=a.catalog, schema_name=a.schema, table_name_prefix="etf_scoring", enabled=True)))
        print(f"created {a.endpoint} -> {a.model_name} v{ver}")
    st = w.serving_endpoints.get(a.endpoint).state
    print(json.dumps({"task": "endpoint", "endpoint": a.endpoint, "model": a.model_name, "version": ver,
                      "scale_to_zero": a.scale_to_zero.lower() == "true", "ready": str(st.ready), "config_update": str(st.config_update)}))


(down if a.action == "down" else up)()
