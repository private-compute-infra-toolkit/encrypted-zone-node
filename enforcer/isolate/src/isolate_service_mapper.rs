// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use anyhow::{ensure, Context, Result};
use common_proto::enforcer::v2::IsolateType;
use isolate_info::{BinaryServicesIndex, IsolateServiceIndex, IsolateServiceInfo};
use manifest_proto::enforcer::v1::ez_backend_dependency::RouteType;
use std::borrow::Cow;
use std::collections::{hash_map::Entry, HashMap};
use std::sync::{Arc, OnceLock};
use tokio::sync::RwLock;

/// Mapper which maps [IsolateServiceInfo] to [IsolateServiceIndex]. Clients are
/// encouraged to clone [IsolateServiceMapper].
/// TODO(b/443747091): move all to ConcurrentMap
#[derive(Debug, Default, Clone)]
pub struct IsolateServiceMapper {
    isolate_service_info_index: Arc<RwLock<HashMap<IsolateServiceInfo, IsolateServiceIndex>>>,
    binary_services_index_info: Arc<RwLock<HashMap<BinaryServicesIndex, Vec<IsolateServiceInfo>>>>,
    // Manifest v2 only.
    node_operator_domain: Arc<OnceLock<String>>,
}

impl IsolateServiceMapper {
    /// Create a new [BinaryServicesIndex] based on the provided [IsolateServiceIndex] list.
    /// If the [IsolateServiceIndex] already exists, returns the already associated [BinaryServicesIndex].
    /// Also adds new mapping of [BinaryServicesIndex] to Vec<[IsolateServiceIndex]>
    pub async fn new_binary_index(
        &self,
        isolate_service_infos: Vec<IsolateServiceInfo>,
        is_ratified_binary: bool,
        publisher_id: String,
        isolate_name: String,
    ) -> Result<BinaryServicesIndex> {
        // Write lock acquired, all reads and writes are blocked now
        let mut isolate_service_info_index = self.isolate_service_info_index.write().await;
        let mut binary_services_index_info = self.binary_services_index_info.write().await;
        let new_binary_services_index = BinaryServicesIndex::new(is_ratified_binary);

        for isolate_service_info in isolate_service_infos.iter() {
            if let Entry::Vacant(entry) =
                isolate_service_info_index.entry(isolate_service_info.clone())
            {
                let new_index = IsolateServiceIndex::new(
                    Some(new_binary_services_index),
                    &isolate_service_info.operator_domain,
                    false,
                )
                .context(format!(
                    "Failed to create Isolate Service Index for {}",
                    isolate_service_info
                ))?;
                entry.insert(new_index);
            } else {
                // The service info already exists in the map.
                anyhow::bail!("Service {} already present in the map", isolate_service_info);
            }
        }
        let isolate_type = IsolateType { publisher_id, isolate_name };
        isolate_info::register_isolate_type(new_binary_services_index, isolate_type);

        binary_services_index_info.insert(new_binary_services_index, isolate_service_infos);
        Ok(new_binary_services_index)
    }

    /// Manifest v1 only.
    fn find_fallback_match(
        index: &HashMap<IsolateServiceInfo, IsolateServiceIndex>,
        isolate_service_info: &IsolateServiceInfo,
    ) -> Option<IsolateServiceIndex> {
        // TODO(b/439073817): Remove this fallback logic once all services are updated to include
        // isolate_name and publisher_id. For now we match on service_name and
        // operator_domain.
        if isolate_service_info.isolate_name.is_empty()
            && isolate_service_info.publisher_id.is_empty()
        {
            for (key, idx) in index.iter() {
                if key.service_name == isolate_service_info.service_name
                    && key.operator_domain == isolate_service_info.operator_domain
                {
                    return Some(*idx);
                }
            }
            // TODO(b/573055689): Populate and validate operator_domain on inbound EzToEzApi.
            if !isolate_service_info.service_name.is_empty()
                && isolate_service_info.operator_domain.is_empty()
            {
                for (key, idx) in index.iter() {
                    if key.service_name == isolate_service_info.service_name
                        && idx.get_binary_services_index().is_some()
                    {
                        return Some(*idx);
                    }
                }
            }
        }
        None
    }

    /// Retrieves the [IsolateServiceIndex] for a given [IsolateServiceInfo].
    ///
    /// In Manifest v2, the address must match a registered service. For Isolate addresses, the
    /// node's operator domain is used if `operator_domain` is empty.
    pub async fn get_service_index(
        &self,
        isolate_service_info: &IsolateServiceInfo,
    ) -> Option<IsolateServiceIndex> {
        let guard = self.isolate_service_info_index.read().await;
        let Some(node_operator_domain) = self.node_operator_domain() else {
            // Manifest v1 case.
            if let Some(index) = guard.get(isolate_service_info) {
                return Some(*index);
            }
            return Self::find_fallback_match(&guard, isolate_service_info);
        };
        // EZ to external case.
        if isolate_service_info.isolate_name.is_empty()
            && isolate_service_info.publisher_id.is_empty()
        {
            return guard.get(isolate_service_info).copied();
        }
        guard
            .get(
                with_effective_operator_domain(isolate_service_info, node_operator_domain).as_ref(),
            )
            .copied()
    }

    /// Retrieves the [BinaryServicesIndex] for a given [IsolateServiceInfo].
    pub async fn get_binary_index(
        &self,
        isolate_service_info: &IsolateServiceInfo,
    ) -> Option<BinaryServicesIndex> {
        match self.get_service_index(isolate_service_info).await {
            Some(isolate_service_index) => isolate_service_index.get_binary_services_index(),
            None => None,
        }
    }

    /// Retrieves the [IsolateServiceInfo] list for a given [BinaryServicesIndex].
    pub async fn get_isolate_service_infos(
        &self,
        binary_services_index: &BinaryServicesIndex,
    ) -> Option<Vec<IsolateServiceInfo>> {
        self.binary_services_index_info.read().await.get(binary_services_index).cloned()
    }

    /// Retrieves all registered [BinaryServicesIndex] keys representing local isolate types.
    pub async fn get_registered_binary_indices(&self) -> Vec<BinaryServicesIndex> {
        self.binary_services_index_info.read().await.keys().cloned().collect()
    }

    /// Adds a service that is a backend dependency (external, remote, or internal).
    ///
    /// This is used for services that are not part of a locally managed binary but are
    /// destinations for requests. It creates an appropriate index for routing.
    /// Returns an error if the service is already registered.
    pub async fn add_backend_dependency_service(
        &self,
        isolate_service_info: &IsolateServiceInfo,
        route_type: RouteType,
    ) -> Result<IsolateServiceIndex> {
        // Acquire a write lock to safely modify the index.
        let mut isolate_service_info_index = self.isolate_service_info_index.write().await;

        if let Some(node_operator_domain) = self.node_operator_domain() {
            return Self::add_backend_dependency_service_v2(
                &mut isolate_service_info_index,
                node_operator_domain,
                isolate_service_info,
                route_type,
            );
        }

        if let Some(index) = isolate_service_info_index.get(isolate_service_info) {
            return Ok(*index);
        }
        if let Some(index) =
            Self::find_fallback_match(&isolate_service_info_index, isolate_service_info)
        {
            return Ok(index);
        }

        let is_force_external = route_type == RouteType::External;

        let new_index = IsolateServiceIndex::new(
            None,
            &isolate_service_info.operator_domain,
            is_force_external,
        )
        .context(format!("Failed to create Isolate Service Index for {}", isolate_service_info))?;
        isolate_service_info_index.insert(isolate_service_info.clone(), new_index);
        Ok(new_index)
    }

    /// Manifest v2 only.
    fn add_backend_dependency_service_v2(
        isolate_service_info_index: &mut HashMap<IsolateServiceInfo, IsolateServiceIndex>,
        node_operator_domain: &str,
        isolate_service_info: &IsolateServiceInfo,
        route_type: RouteType,
    ) -> Result<IsolateServiceIndex> {
        ensure!(
            route_type != RouteType::Unspecified,
            "route_type must be specified in dependency {isolate_service_info}"
        );
        let is_external = route_type == RouteType::External;
        let isolate_service_info = if is_external {
            ensure!(
                !isolate_service_info.operator_domain.is_empty(),
                "operator_domain cannot be empty in ROUTE_TYPE_EXTERNAL dependency \
                 {isolate_service_info}"
            );
            ensure!(
                isolate_service_info.isolate_name.is_empty()
                    && isolate_service_info.publisher_id.is_empty(),
                "isolate_name and publisher_id must be empty in ROUTE_TYPE_EXTERNAL dependency \
                 {isolate_service_info}"
            );
            Cow::Borrowed(isolate_service_info)
        } else {
            ensure!(
                !isolate_service_info.isolate_name.is_empty()
                    && !isolate_service_info.publisher_id.is_empty(),
                "isolate_name and publisher_id cannot be empty in dependency \
                 {isolate_service_info} unless route_type is ROUTE_TYPE_EXTERNAL"
            );
            with_effective_operator_domain(isolate_service_info, node_operator_domain)
        };

        // IsolateServiceIndex::new generates random IDs, so reuse the existing index if this
        // service is already in the map instead of overwriting its entry.
        if let Some(&index) = isolate_service_info_index.get(isolate_service_info.as_ref()) {
            return Ok(index);
        }
        let new_index =
            IsolateServiceIndex::new(None, &isolate_service_info.operator_domain, is_external)?;
        isolate_service_info_index.insert(isolate_service_info.into_owned(), new_index);
        Ok(new_index)
    }

    /// Manifest v2 only. Enables v2 routing under `operator_domain`. Must be called before any
    /// service is registered.
    pub fn set_node_operator_domain(&self, operator_domain: String) -> Result<()> {
        self.node_operator_domain
            .set(operator_domain)
            .map_err(|_| anyhow::anyhow!("Node operator domain is already set"))
    }

    /// Returns the node's operator domain in Manifest v2, or `None` in Manifest v1.
    pub fn node_operator_domain(&self) -> Option<&str> {
        self.node_operator_domain.get().map(String::as_str)
    }

    /// Returns the node's operator domain if `operator_domain` is empty in Manifest v2, and
    /// `operator_domain` otherwise.
    pub fn effective_operator_domain<'a>(&'a self, operator_domain: &'a str) -> &'a str {
        match self.node_operator_domain() {
            Some(node_operator_domain) if operator_domain.is_empty() => node_operator_domain,
            _ => operator_domain,
        }
    }
}

fn with_effective_operator_domain<'a>(
    isolate_service_info: &'a IsolateServiceInfo,
    node_operator_domain: &str,
) -> Cow<'a, IsolateServiceInfo> {
    if isolate_service_info.operator_domain.is_empty() {
        Cow::Owned(IsolateServiceInfo {
            operator_domain: node_operator_domain.to_string(),
            ..isolate_service_info.clone()
        })
    } else {
        Cow::Borrowed(isolate_service_info)
    }
}
