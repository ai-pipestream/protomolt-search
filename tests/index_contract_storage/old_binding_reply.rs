//! A node whose `ApplyWalBinding` reply can leave the index contract out.

use pipestream_search::pb;

/// A real receiver with an older response shape, to exercise the sender's
/// capability check independently of whether the receiver stored the binding.
#[derive(Clone)]
pub(super) struct OldBindingReply {
    pub(super) node: pipestream_search::node::NodeServiceImpl,
    pub(super) omit_policy: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
impl tonic::server::NamedService for OldBindingReply {
    const NAME: &'static str = "ai.protomolt.search.v1.NodeService";
}
impl<B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for OldBindingReply
where
    B: http_body::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;
    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let node = self.node.clone();
        let omit_policy = self.omit_policy.load(std::sync::atomic::Ordering::SeqCst);
        if !omit_policy || !request.uri().path().ends_with("/ApplyWalBinding") {
            return Box::pin(pb::node_service_server::NodeServiceServer::new(node).call(request));
        }
        Box::pin(async move {
            struct Unary(pipestream_search::node::NodeServiceImpl);
            impl tonic::server::UnaryService<pb::ApplyWalBindingRequest> for Unary {
                type Response = pb::ApplyWalBindingResponse;
                type Future = std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<tonic::Response<Self::Response>, tonic::Status>,
                            > + Send,
                    >,
                >;
                fn call(
                    &mut self,
                    request: tonic::Request<pb::ApplyWalBindingRequest>,
                ) -> Self::Future {
                    use pb::node_service_server::NodeService;
                    let node = self.0.clone();
                    Box::pin(async move {
                        let mut response = node.apply_wal_binding(request).await?;
                        response.get_mut().index_contract.clear();
                        Ok(response)
                    })
                }
            }
            Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                .unary(Unary(node), request)
                .await)
        })
    }
}
