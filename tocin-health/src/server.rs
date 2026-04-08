//! Contains all healthcheck based server utilities.

use crate::pb::health_server::{Health, HealthServer};
use crate::pb::{HealthCheckRequest, HealthCheckResponse};
use crate::ServingStatus;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use futures_core::Stream;
use parking_lot::RwLock;
use tocin::{server::NamedService, Request, Response, Status};

/// Creates a `HealthReporter` and a linked `HealthServer` pair. Together,
/// these types can be used to serve the gRPC Health Checking service.
///
/// A `HealthReporter` is used to update the state of gRPC services.
///
/// A `HealthServer` is a Tocin gRPC server for the `grpc.health.v1.Health`,
/// which can be added to a Tocin runtime using `serve` on the server.
pub fn health_reporter() -> (HealthReporter, HealthServer<impl Health>) {
    let reporter = HealthReporter::new();
    let service = HealthService::new(reporter.statuses.clone());
    let server = HealthServer::new(service);

    (reporter, server)
}

/// A sender/receiver pair for a single service's status.
/// Uses flume for async-compatible change notification on the monoio runtime.
struct StatusEntry {
    current: ServingStatus,
    /// Senders for active watchers of this service
    watchers: Vec<flume::Sender<ServingStatus>>,
}

impl StatusEntry {
    fn new(status: ServingStatus) -> Self {
        Self {
            current: status,
            watchers: Vec::new(),
        }
    }

    fn set(&mut self, status: ServingStatus) {
        self.current = status;
        // Notify all watchers, removing any that have been dropped
        self.watchers.retain(|tx| tx.send(status).is_ok());
    }

    fn subscribe(&mut self) -> (ServingStatus, flume::Receiver<ServingStatus>) {
        let (tx, rx) = flume::unbounded();
        self.watchers.push(tx);
        (self.current, rx)
    }
}

/// A handle providing methods to update the health status of gRPC services. A
/// `HealthReporter` is connected to a `HealthServer` which serves the statuses
/// over the `grpc.health.v1.Health` service.
#[derive(Clone, Debug)]
pub struct HealthReporter {
    statuses: Arc<RwLock<HashMap<String, StatusEntry>>>,
}

impl fmt::Debug for StatusEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatusEntry")
            .field("current", &self.current)
            .field("watchers", &self.watchers.len())
            .finish()
    }
}

impl HealthReporter {
    /// Create a new HealthReporter with an initial service (named ""), corresponding to overall server health
    pub fn new() -> Self {
        // According to the gRPC Health Check specification, the empty service "" corresponds to the overall server health
        let mut statuses = HashMap::new();
        statuses.insert("".to_string(), StatusEntry::new(ServingStatus::Serving));

        HealthReporter {
            statuses: Arc::new(RwLock::new(statuses)),
        }
    }

    /// Sets the status of the service implemented by `S` to `Serving`. This notifies any watchers
    /// if there is a change in status.
    pub fn set_serving<S>(&self)
    where
        S: NamedService,
    {
        let service_name = <S as NamedService>::NAME;
        self.set_service_status(service_name, ServingStatus::Serving);
    }

    /// Sets the status of the service implemented by `S` to `NotServing`. This notifies any watchers
    /// if there is a change in status.
    pub fn set_not_serving<S>(&self)
    where
        S: NamedService,
    {
        let service_name = <S as NamedService>::NAME;
        self.set_service_status(service_name, ServingStatus::NotServing);
    }

    /// Sets the status of the service with `service_name` to `status`. This notifies any watchers
    /// if there is a change in status.
    pub fn set_service_status<S>(&self, service_name: S, status: ServingStatus)
    where
        S: AsRef<str>,
    {
        let service_name = service_name.as_ref();
        let mut writer = self.statuses.write();
        match writer.get_mut(service_name) {
            Some(entry) => {
                entry.set(status);
            }
            None => {
                writer.insert(service_name.to_string(), StatusEntry::new(status));
            }
        };
    }

    /// Clear the status of the given service.
    pub fn clear_service_status(&mut self, service_name: &str) {
        let mut writer = self.statuses.write();
        let _ = writer.remove(service_name);
        // Dropping the StatusEntry will drop all flume senders,
        // causing watcher streams to end
    }
}

impl Default for HealthReporter {
    fn default() -> Self {
        Self::new()
    }
}

/// A service providing implementations of gRPC health checking protocol.
#[derive(Debug)]
pub struct HealthService {
    statuses: Arc<RwLock<HashMap<String, StatusEntry>>>,
}

impl HealthService {
    fn new(services: Arc<RwLock<HashMap<String, StatusEntry>>>) -> Self {
        HealthService { statuses: services }
    }

    /// Create a HealthService, carrying across the statuses from an existing HealthReporter
    pub fn from_health_reporter(health_reporter: HealthReporter) -> Self {
        Self::new(health_reporter.statuses)
    }

    fn service_health(&self, service_name: &str) -> Option<ServingStatus> {
        let reader = self.statuses.read();
        reader.get(service_name).map(|entry| entry.current)
    }
}

#[tocin::async_trait(?Send)]
impl Health for HealthService {
    async fn check<'arena>(
        &self,
        _arena: &'arena defiant::Arena,
        request: Request<HealthCheckRequest<'arena>>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let service_name = request.get_ref().service;
        let Some(status) = self.service_health(service_name) else {
            return Err(Status::not_found("service not registered"));
        };

        Ok(Response::new(HealthCheckResponse::new(status)))
    }

    type WatchStream = WatchStream;

    async fn watch<'arena>(
        &self,
        _arena: &'arena defiant::Arena,
        request: Request<HealthCheckRequest<'arena>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let service_name = request.get_ref().service;
        let mut writer = self.statuses.write();
        let entry = writer
            .get_mut(service_name)
            .ok_or_else(|| Status::not_found("service not registered"))?;
        let (current, rx) = entry.subscribe();

        Ok(Response::new(WatchStream::new(current, rx)))
    }
}

/// A watch stream for the health service.
///
/// First yields the current status, then yields new values as the status changes.
pub struct WatchStream {
    /// The initial status to yield first
    initial: Option<ServingStatus>,
    /// Receiver for subsequent status changes
    rx: flume::Receiver<ServingStatus>,
}

impl WatchStream {
    fn new(current: ServingStatus, rx: flume::Receiver<ServingStatus>) -> Self {
        Self {
            initial: Some(current),
            rx,
        }
    }
}

impl Stream for WatchStream {
    type Item = Result<HealthCheckResponse, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        // First yield the initial value
        if let Some(status) = self.initial.take() {
            return std::task::Poll::Ready(Some(Ok(HealthCheckResponse::new(status))));
        }

        // Then poll the flume receiver for changes
        let recv_stream = self.rx.stream();
        let pinned = std::pin::pin!(recv_stream);
        pinned
            .poll_next(cx)
            .map(|opt| opt.map(|status| Ok(HealthCheckResponse::new(status))))
    }
}

impl fmt::Debug for WatchStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WatchStream").finish()
    }
}

impl HealthCheckResponse {
    fn new(status: ServingStatus) -> Self {
        let status = crate::pb::health_check_response::ServingStatus::from(status) as i32;
        Self { status }
    }
}

#[cfg(test)]
mod tests {
    use crate::pb::health_server::Health;
    use crate::pb::HealthCheckRequest;
    use crate::server::{HealthReporter, HealthService};
    use crate::ServingStatus;
    use futures_util::StreamExt;
    use tocin::{Code, Request, Status};

    fn assert_serving_status(wire: i32, expected: ServingStatus) {
        let expected = crate::pb::health_check_response::ServingStatus::from(expected) as i32;
        assert_eq!(wire, expected);
    }

    fn assert_grpc_status(wire: Option<Status>, expected: Code) {
        let wire = wire.expect("status is not None").code();
        assert_eq!(wire, expected);
    }

    fn make_test_service() -> (HealthReporter, HealthService) {
        let health_reporter = HealthReporter::new();

        // insert test value
        {
            let mut statuses = health_reporter.statuses.write();
            statuses.insert(
                "TestService".to_string(),
                super::StatusEntry::new(ServingStatus::Unknown),
            );
        }

        let health_service = HealthService::new(health_reporter.statuses.clone());
        (health_reporter, health_service)
    }

    #[monoio::test_all]
    async fn test_service_check() {
        let arena = defiant::Arena::new();
        let (reporter, service) = make_test_service();

        // Overall server health
        let resp = service
            .check(
                &arena,
                Request::new(HealthCheckRequest { service: "" }),
            )
            .await;
        assert!(resp.is_ok());
        let resp = resp.unwrap().into_inner();
        assert_serving_status(resp.status, ServingStatus::Serving);

        // Unregistered service
        let resp = service
            .check(
                &arena,
                Request::new(HealthCheckRequest {
                    service: "Unregistered",
                }),
            )
            .await;
        assert!(resp.is_err());
        assert_grpc_status(resp.err(), Code::NotFound);

        // Registered service - initial state
        let resp = service
            .check(
                &arena,
                Request::new(HealthCheckRequest {
                    service: "TestService",
                }),
            )
            .await;
        assert!(resp.is_ok());
        let resp = resp.unwrap().into_inner();
        assert_serving_status(resp.status, ServingStatus::Unknown);

        // Registered service - updated state
        reporter.set_service_status("TestService", ServingStatus::Serving);
        let resp = service
            .check(
                &arena,
                Request::new(HealthCheckRequest {
                    service: "TestService",
                }),
            )
            .await;
        assert!(resp.is_ok());
        let resp = resp.unwrap().into_inner();
        assert_serving_status(resp.status, ServingStatus::Serving);
    }

    #[monoio::test_all]
    async fn test_service_watch() {
        let arena = defiant::Arena::new();
        let (mut reporter, service) = make_test_service();

        // Overall server health
        let resp = service
            .watch(
                &arena,
                Request::new(HealthCheckRequest { service: "" }),
            )
            .await;
        assert!(resp.is_ok());
        let mut resp = resp.unwrap().into_inner();
        let item = resp
            .next()
            .await
            .expect("streamed response is Some")
            .expect("response is ok");
        assert_serving_status(item.status, ServingStatus::Serving);

        // Unregistered service
        let resp = service
            .watch(
                &arena,
                Request::new(HealthCheckRequest {
                    service: "Unregistered",
                }),
            )
            .await;
        assert!(resp.is_err());
        assert_grpc_status(resp.err(), Code::NotFound);

        // Registered service
        let resp = service
            .watch(
                &arena,
                Request::new(HealthCheckRequest {
                    service: "TestService",
                }),
            )
            .await;
        assert!(resp.is_ok());
        let mut resp = resp.unwrap().into_inner();

        // Registered service - initial state (first poll yields current value)
        let item = resp
            .next()
            .await
            .expect("streamed response is Some")
            .expect("response is ok");
        assert_serving_status(item.status, ServingStatus::Unknown);

        // Registered service - updated state
        reporter.set_service_status("TestService", ServingStatus::NotServing);

        let item = resp
            .next()
            .await
            .expect("streamed response is Some")
            .expect("response is ok");
        assert_serving_status(item.status, ServingStatus::NotServing);

        // Registered service - updated state
        reporter.set_service_status("TestService", ServingStatus::Serving);
        let item = resp
            .next()
            .await
            .expect("streamed response is Some")
            .expect("response is ok");
        assert_serving_status(item.status, ServingStatus::Serving);

        // De-registered service
        reporter.clear_service_status("TestService");
        let item = resp.next().await;
        assert!(item.is_none());
    }
}
