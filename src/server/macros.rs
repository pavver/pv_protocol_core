/// Server dispatch impl for `service!` (enabled with the `server` feature).
#[doc(hidden)]
#[macro_export]
macro_rules! __service_dispatch {
    ($service:ident, $enum:ident, [$($req:ident),*], [$($stream:ident),*], [$($upload:ident),*]) => {
        impl<H, Ctx> $crate::server::Dispatch<H, Ctx> for $service
        where
            H: Send + Sync + 'static
                $(+ $crate::server::Handler<$req, Ctx>)*
                $(+ $crate::server::StreamHandler<$stream, Ctx>)*
                $(+ $crate::server::UploadHandler<$upload, Ctx>)*,
            Ctx: Clone + Send + Sync + 'static,
        {
            #[allow(unused_variables)]
            fn meta(request: &$enum) -> $crate::server::RequestMeta {
                match *request {
                    $($enum::$req(_) => $crate::server::RequestMeta {
                        concurrent: <$req as $crate::request::Request>::CONCURRENT,
                        has_body: false,
                    },)*
                    $($enum::$stream(_) => $crate::server::RequestMeta {
                        concurrent: true,
                        has_body: false,
                    },)*
                    $($enum::$upload(_) => $crate::server::RequestMeta {
                        concurrent: true,
                        has_body: true,
                    },)*
                }
            }

            #[allow(unused_variables)]
            fn dispatch(
                handler: ::std::sync::Arc<H>,
                cx: $crate::server::RequestContext<Ctx>,
                request: $enum,
            ) -> $crate::__private::BoxFuture<'static, $crate::server::Reply> {
                match request {
                    $($enum::$req(r) => ::std::boxed::Box::pin(async move {
                        $crate::server::reply_unary::<$req>(
                            <H as $crate::server::Handler<$req, Ctx>>::handle(&*handler, &cx, r).await,
                        )
                    }),)*
                    $($enum::$stream(r) => ::std::boxed::Box::pin(async move {
                        $crate::server::reply_stream::<$stream>(
                            <H as $crate::server::StreamHandler<$stream, Ctx>>::handle_stream(&*handler, &cx, r).await,
                        )
                    }),)*
                    $($enum::$upload(_) => ::std::boxed::Box::pin(async move {
                        $crate::server::reply_bad_request()
                    }),)*
                }
            }

            #[allow(unused_variables)]
            fn dispatch_upload(
                handler: ::std::sync::Arc<H>,
                cx: $crate::server::RequestContext<Ctx>,
                request: $enum,
                body: $crate::server::RawBodyRx,
            ) -> $crate::__private::BoxFuture<'static, $crate::server::Reply> {
                match request {
                    $($enum::$upload(r) => ::std::boxed::Box::pin(async move {
                        let stream = $crate::server::BodyStream::<$upload>::new(body);
                        $crate::server::reply_upload::<$upload>(
                            <H as $crate::server::UploadHandler<$upload, Ctx>>::handle_upload(&*handler, &cx, r, stream).await,
                        )
                    }),)*
                    _ => ::std::boxed::Box::pin(async move {
                        $crate::server::reply_bad_request()
                    }),
                }
            }
        }
    };
}

/// Server dispatch impl for `protocol!` (enabled with the `server` feature).
#[doc(hidden)]
#[macro_export]
macro_rules! __protocol_dispatch {
    ($protocol:ident, $enum:ident, [$($variant:ident($service:ty)),+]) => {
        impl<H, Ctx> $crate::server::ProtocolDispatch<H, Ctx> for $protocol
        where
            H: Send + Sync + 'static,
            Ctx: Clone + Send + Sync + 'static,
            $($service: $crate::server::Dispatch<H, Ctx>,)+
        {
            fn meta(request: &$enum) -> $crate::server::RequestMeta {
                match request {
                    $($enum::$variant(r) => <$service as $crate::server::Dispatch<H, Ctx>>::meta(r),)+
                }
            }

            fn dispatch(
                handler: ::std::sync::Arc<H>,
                cx: $crate::server::RequestContext<Ctx>,
                request: $enum,
            ) -> $crate::__private::BoxFuture<'static, $crate::server::Reply> {
                match request {
                    $($enum::$variant(r) => <$service as $crate::server::Dispatch<H, Ctx>>::dispatch(handler, cx, r),)+
                }
            }

            fn dispatch_upload(
                handler: ::std::sync::Arc<H>,
                cx: $crate::server::RequestContext<Ctx>,
                request: $enum,
                body: $crate::server::RawBodyRx,
            ) -> $crate::__private::BoxFuture<'static, $crate::server::Reply> {
                match request {
                    $($enum::$variant(r) => <$service as $crate::server::Dispatch<H, Ctx>>::dispatch_upload(handler, cx, r, body),)+
                }
            }
        }
    };
}

/// Implement `Handler` / `StreamHandler` / `UploadHandler` for `$host` by forwarding to another handler.
#[macro_export]
macro_rules! delegate_handlers {
    (
        $host:ty, $ctx:ty, |$h:ident| $target:expr,
        requests: [$($req:ty),* $(,)?],
        streams: [$($stream:ty),* $(,)?] $(,)?
    ) => {
        $crate::delegate_handlers!($host, $ctx, |$h| $target,
            requests: [$($req),*],
            streams: [$($stream),*],
            uploads: [],
        );
    };
    (
        $host:ty, $ctx:ty, |$h:ident| $target:expr,
        requests: [$($req:ty),* $(,)?],
        streams: [$($stream:ty),* $(,)?],
        uploads: [$($upload:ty),* $(,)?] $(,)?
    ) => {
        $(
            #[$crate::__private::async_trait]
            impl $crate::server::Handler<$req, $ctx> for $host {
                async fn handle(
                    &self,
                    cx: &$crate::server::RequestContext<$ctx>,
                    request: $req,
                ) -> ::std::result::Result<
                    <$req as $crate::request::Request>::Response,
                    $crate::error::Fault<<$req as $crate::request::Request>::Error>,
                > {
                    let $h = self;
                    $crate::server::Handler::<$req, $ctx>::handle($target, cx, request).await
                }
            }
        )*
        $(
            #[$crate::__private::async_trait]
            impl $crate::server::StreamHandler<$stream, $ctx> for $host {
                async fn handle_stream(
                    &self,
                    cx: &$crate::server::RequestContext<$ctx>,
                    request: $stream,
                ) -> ::std::result::Result<
                    $crate::server::ItemStream<$stream>,
                    $crate::error::Fault<<$stream as $crate::request::StreamRequest>::Error>,
                > {
                    let $h = self;
                    $crate::server::StreamHandler::<$stream, $ctx>::handle_stream($target, cx, request)
                        .await
                }
            }
        )*
        $(
            #[$crate::__private::async_trait]
            impl $crate::server::UploadHandler<$upload, $ctx> for $host {
                async fn handle_upload(
                    &self,
                    cx: &$crate::server::RequestContext<$ctx>,
                    request: $upload,
                    body: $crate::server::BodyStream<$upload>,
                ) -> ::std::result::Result<
                    <$upload as $crate::request::UploadRequest>::Response,
                    $crate::error::Fault<<$upload as $crate::request::UploadRequest>::Error>,
                > {
                    let $h = self;
                    $crate::server::UploadHandler::<$upload, $ctx>::handle_upload(
                        $target, cx, request, body,
                    )
                    .await
                }
            }
        )*
    };
}
