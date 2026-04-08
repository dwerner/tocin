use std::sync::Arc;

use futures_core::Stream;
use tocin::{Request, Response, Status};

use super::ReflectionServiceState;
use crate::pb::v1alpha::server_reflection_request::MessageRequest;
use crate::pb::v1alpha::server_reflection_response::MessageResponse;
pub use crate::pb::v1alpha::server_reflection_server::{ServerReflection, ServerReflectionServer};
use crate::pb::v1alpha::{
    ExtensionNumberResponse, FileDescriptorResponse, ListServiceResponse, ServerReflectionRequest,
    ServerReflectionResponse, ServiceResponse,
};
use crate::prost_codec::ProstStdDecoder;

/// An implementation for `ServerReflection`.
#[derive(Debug)]
pub struct ReflectionService {
    state: Arc<ReflectionServiceState>,
}

#[tocin::async_trait(?Send)]
impl ServerReflection for ReflectionService {
    type ServerReflectionInfoStream = ServerReflectionInfoStream;

    async fn server_reflection_info<'arena>(
        &self,
        _arena: &'arena defiant::Arena,
        req: Request<tocin::Streaming<'arena, ProstStdDecoder<ServerReflectionRequest>>>,
    ) -> Result<Response<Self::ServerReflectionInfoStream>, Status> {
        // Drain the incoming request stream into a Vec, since we need to return a
        // 'static response stream but the request Streaming borrows from 'arena.
        let mut req_rx = req.into_inner();
        let mut requests = Vec::new();
        while let Some(item) = futures_util::StreamExt::next(&mut req_rx).await {
            match item {
                Ok(req) => requests.push(req),
                Err(_) => break,
            }
        }

        Ok(Response::new(ServerReflectionInfoStream::new(
            self.state.clone(),
            requests,
        )))
    }
}

impl From<ReflectionServiceState> for ReflectionService {
    fn from(state: ReflectionServiceState) -> Self {
        Self {
            state: Arc::new(state),
        }
    }
}

/// A response stream that processes buffered requests and yields responses.
pub struct ServerReflectionInfoStream {
    state: Arc<ReflectionServiceState>,
    requests: std::vec::IntoIter<ServerReflectionRequest>,
    done: bool,
}

impl ServerReflectionInfoStream {
    fn new(state: Arc<ReflectionServiceState>, requests: Vec<ServerReflectionRequest>) -> Self {
        Self {
            state,
            requests: requests.into_iter(),
            done: false,
        }
    }
}

impl Stream for ServerReflectionInfoStream {
    type Item = Result<ServerReflectionResponse, Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.done {
            return std::task::Poll::Ready(None);
        }

        match self.requests.next() {
            None => std::task::Poll::Ready(None),
            Some(req) => {
                let resp_msg = match req.message_request.clone() {
                    None => Err(Status::invalid_argument("invalid MessageRequest")),
                    Some(msg) => match msg {
                        MessageRequest::FileByFilename(s) => {
                            self.state.file_by_filename(&s).map(|fd| {
                                MessageResponse::FileDescriptorResponse(FileDescriptorResponse {
                                    file_descriptor_proto: vec![fd],
                                })
                            })
                        }
                        MessageRequest::FileContainingSymbol(s) => {
                            self.state.symbol_by_name(&s).map(|fd| {
                                MessageResponse::FileDescriptorResponse(FileDescriptorResponse {
                                    file_descriptor_proto: vec![fd],
                                })
                            })
                        }
                        MessageRequest::FileContainingExtension(_) => {
                            Err(Status::not_found("extensions are not supported"))
                        }
                        MessageRequest::AllExtensionNumbersOfType(_) => {
                            Ok(MessageResponse::AllExtensionNumbersResponse(
                                ExtensionNumberResponse::default(),
                            ))
                        }
                        MessageRequest::ListServices(_) => {
                            Ok(MessageResponse::ListServicesResponse(ListServiceResponse {
                                service: self
                                    .state
                                    .list_services()
                                    .iter()
                                    .map(|s| ServiceResponse { name: s.clone() })
                                    .collect(),
                            }))
                        }
                    },
                };

                match resp_msg {
                    Ok(resp_msg) => {
                        let resp = ServerReflectionResponse {
                            valid_host: req.host.clone(),
                            original_request: Some(req),
                            message_response: Some(resp_msg),
                        };
                        std::task::Poll::Ready(Some(Ok(resp)))
                    }
                    Err(status) => {
                        self.done = true;
                        std::task::Poll::Ready(Some(Err(status)))
                    }
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.requests.size_hint()
    }
}

impl std::fmt::Debug for ServerReflectionInfoStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ServerReflectionInfoStream").finish()
    }
}
