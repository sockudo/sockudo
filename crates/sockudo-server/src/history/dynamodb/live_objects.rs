use super::DynamoDbHistoryStore;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    ScalarAttributeType, TableStatus, TimeToLiveSpecification, TimeToLiveStatus,
};
use sockudo_core::error::{Error, Result};
use sockudo_core::live_object_store::LiveObjectStore;

// DynamoDB's 400 KiB limit includes attribute names, the channel hash and TTL.
const MAX_DOCUMENT_BYTES: usize = 399 * 1024;

// SDK errors can include the request body or credentials.
fn failure(operation: &'static str) -> Error {
    tracing::error!(operation, "dynamodb live object storage operation failed");
    Error::Internal(format!("DynamoDB LiveObjects {operation} failed"))
}

impl DynamoDbHistoryStore {
    async fn object_table(&self) -> Result<&str> {
        let table = self.live_objects_table.as_str();
        self.live_objects_ready
            .get_or_try_init(|| self.ensure_object_table(table))
            .await?;
        Ok(table)
    }

    async fn ensure_object_table(&self, table: &str) -> Result<()> {
        if table.len() <= "_live_objects".len()
            || table.len() > 255
            || !table
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
        {
            return Err(Error::Configuration(
                "Invalid DynamoDB LiveObjects table prefix".into(),
            ));
        }
        match self.client.describe_table().table_name(table).send().await {
            Ok(response) => {
                if response.table().and_then(|t| t.table_status()) != Some(&TableStatus::Active) {
                    self.wait_for_active(table).await?;
                }
            }
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|e| e.is_resource_not_found_exception()) =>
            {
                let key = AttributeDefinition::builder()
                    .attribute_name("object_key")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .map_err(|_| failure("define partition key"))?;
                let schema = KeySchemaElement::builder()
                    .attribute_name("object_key")
                    .key_type(KeyType::Hash)
                    .build()
                    .map_err(|_| failure("define schema"))?;
                let created = self
                    .client
                    .create_table()
                    .table_name(table)
                    .billing_mode(BillingMode::PayPerRequest)
                    .attribute_definitions(key)
                    .key_schema(schema)
                    .send()
                    .await;
                // Another node may have just started provisioning this table.
                if let Err(error) = created
                    && !error
                        .as_service_error()
                        .is_some_and(|e| e.is_resource_in_use_exception())
                {
                    return Err(failure("create table"));
                }
                self.wait_for_active(table).await?;
            }
            Err(error) => {
                tracing::error!(
                    status_code = error
                        .raw_response()
                        .map(|response| response.status().as_u16()),
                    "dynamodb live object table lookup failed"
                );
                return Err(Error::Internal(
                    "DynamoDB LiveObjects table lookup failed".into(),
                ));
            }
        }

        // DynamoDB TTL garbage collection is asynchronous. All reads and
        // conditional writes also enforce the deadline themselves.
        let ttl = self
            .client
            .describe_time_to_live()
            .table_name(table)
            .send()
            .await;
        if let Ok(response) = ttl
            && let Some(description) = response.time_to_live_description()
            && matches!(
                description.time_to_live_status(),
                Some(TimeToLiveStatus::Enabled | TimeToLiveStatus::Enabling)
            )
        {
            if description.attribute_name() != Some("expires_at") {
                return Err(Error::Configuration(
                    "DynamoDB LiveObjects requires TTL attribute expires_at".into(),
                ));
            }
            return Ok(());
        }
        let spec = TimeToLiveSpecification::builder()
            .enabled(true)
            .attribute_name("expires_at")
            .build()
            .map_err(|_| failure("define ttl"))?;
        if let Err(error) = self
            .client
            .update_time_to_live()
            .table_name(table)
            .time_to_live_specification(spec)
            .send()
            .await
        {
            tracing::warn!(
                status_code = error
                    .raw_response()
                    .map(|response| response.status().as_u16()),
                "dynamodb live object ttl cleanup unavailable, logical expiry remains active"
            );
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl LiveObjectStore for DynamoDbHistoryStore {
    fn max_document_bytes(&self) -> usize {
        MAX_DOCUMENT_BYTES
    }

    async fn read(&self, key: &str) -> Result<Option<String>> {
        let response = self
            .client
            .get_item()
            .table_name(self.object_table().await?)
            .key("object_key", Self::attr_string(key))
            .consistent_read(true)
            .send()
            .await
            .map_err(|_| failure("read"))?;
        let Some(mut item) = response.item else {
            return Ok(None);
        };
        let expiry = Self::item_attr_i64(&item, "expires_at")?;
        if expiry <= sockudo_core::history::now_ms() / 1000 {
            return Ok(None);
        }
        match item.remove("document") {
            Some(AttributeValue::S(document)) => Ok(Some(document)),
            _ => Err(failure("decode document")),
        }
    }

    async fn compare_exchange(
        &self,
        key: &str,
        expected: Option<&str>,
        value: &str,
        ttl_seconds: u64,
    ) -> Result<bool> {
        if value.len() > MAX_DOCUMENT_BYTES {
            return Err(Error::Channel(
                "DynamoDB LiveObjects document exceeds 399 KiB".into(),
            ));
        }
        let table = self.object_table().await?;
        let now = sockudo_core::history::now_ms() / 1000;
        let expiry = now
            .checked_add_unsigned(ttl_seconds)
            .ok_or_else(|| Error::Configuration("Invalid DynamoDB LiveObjects TTL".into()))?;
        let put = self
            .client
            .put_item()
            .table_name(table)
            .item("object_key", Self::attr_string(key))
            .item("document", Self::attr_string(value))
            .item("expires_at", Self::attr_number(expiry))
            .expression_attribute_values(":now", Self::attr_number(now));
        let put = match expected {
            Some(expected) => put
                .condition_expression("#doc = :expected AND expires_at > :now")
                .expression_attribute_names("#doc", "document")
                .expression_attribute_values(":expected", Self::attr_string(expected)),
            None => {
                put.condition_expression("attribute_not_exists(object_key) OR expires_at <= :now")
            }
        };
        match put.send().await {
            Ok(_) => Ok(true),
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|e| e.is_conditional_check_failed_exception()) =>
            {
                Ok(false)
            }
            Err(error) => {
                tracing::error!(
                    status_code = error
                        .raw_response()
                        .map(|response| response.status().as_u16()),
                    "dynamodb live object conditional write failed"
                );
                Err(Error::Internal(
                    "DynamoDB LiveObjects conditional write failed".into(),
                ))
            }
        }
    }
}
