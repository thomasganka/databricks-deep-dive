"""Core assets and sensors."""

import dagster as dg

from databricks_deep_dive.assets import (
    customer_360_view,
    enriched_customer_profiles,
    hubspot_data,
    legacy_customer_data,
    legacy_transaction_data,
    marketing_attribution,
    order_fulfillment_status,
    raw_crm_events,
    raw_erp_events,
    salesforce_data,
)
from databricks_deep_dive.sensors import (
    KafkaResource,
    kafka_sensor_factory,
)

kafka_sensor_erp = kafka_sensor_factory(
    replica_id=0,
    target_asset_key=dg.AssetKey("raw_erp_events"),
)

kafka_sensor_crm = kafka_sensor_factory(
    replica_id=1,
    target_asset_key=dg.AssetKey("raw_crm_events"),
)

kafka_processor_job = dg.define_asset_job(
    name="kafka_processor_job",
    selection=[raw_erp_events, raw_crm_events],
)


@dg.definitions
def core_defs():
    return dg.Definitions(
        assets=[
            raw_erp_events, raw_crm_events,
            salesforce_data, hubspot_data,
            legacy_customer_data, legacy_transaction_data,
            enriched_customer_profiles, order_fulfillment_status,
            customer_360_view, marketing_attribution,
        ],
        sensors=[kafka_sensor_erp, kafka_sensor_crm],
        jobs=[kafka_processor_job],
        resources={
            "kafka_resource": KafkaResource(
                bootstrap_servers="localhost:9092",
                group_id="dagster-consumer-group",
                topics=["erp-events", "crm-events"],
            ),
        },
    )
