// Copyright 2026 Cloudflare, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{net::SocketAddr, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use pingora_core::{
    apps::HttpServerApp,
    protocols::{
        http::{server::Session as HttpSession, v2::server},
        Digest,
    },
    server::configuration::ServerConf,
    upstreams::peer::HttpPeer,
    Result,
};
use pingora_proxy::{http_proxy, ProxyHttp, Session};
use tokio::{net::TcpListener, sync::watch, time::timeout};

struct TestProxy(SocketAddr);

#[async_trait]
impl ProxyHttp for TestProxy {
    type CTX = ();

    fn new_ctx(&self) {}

    async fn upstream_peer(&self, _: &mut Session, _: &mut ()) -> Result<Box<HttpPeer>> {
        let mut peer = HttpPeer::new(self.0, false, String::new());
        peer.options.set_http_version(2, 2);
        Ok(Box::new(peer))
    }
}

#[tokio::test]
async fn bodyless_response_releases_empty_requests_and_preserves_uploads() {
    for (method, status, upload) in [("HEAD", 200, false), ("POST", 204, true)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = Arc::new(http_proxy(
            &Arc::new(ServerConf::default()),
            TestProxy(listener.local_addr().unwrap()),
        ));
        let (client, server) = tokio::io::duplex(65536);
        let (mut h2, connection) = h2::client::handshake(client).await.unwrap();
        tokio::spawn(connection);
        let request = http::Request::builder()
            .method(method)
            .uri("https://example.com/")
            .body(())
            .unwrap();
        let (response, mut writer) = h2.send_request(request, !upload).unwrap();
        let mut conn = server::handshake(Box::new(server), None).await.unwrap();
        let session = server::HttpSession::from_h2_conn(&mut conn, Arc::new(Digest::default()))
            .await
            .unwrap()
            .unwrap();

        tokio::spawn(async move { conn.accept().await });
        let (_shutdown, rx) = watch::channel(false);
        let request = proxy.process_new_http(HttpSession::new_http2(session), &rx);
        let exchange = async {
            let (stream, _) = listener.accept().await.unwrap();
            let mut origin = h2::server::handshake(stream).await.unwrap();
            let (request, mut respond) = origin.accept().await.unwrap().unwrap();
            tokio::spawn(async move { origin.accept().await });
            let headers = http::Response::builder().status(status).body(()).unwrap();
            let mut body = respond.send_response(headers, false).unwrap();
            let response = response.await.unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.body().is_end_stream(), !upload);
            if upload {
                // The origin can consume the upload even after its early response.
                writer
                    .send_data(Bytes::from_static(b"upload"), true)
                    .unwrap();
                let mut incoming = request.into_body();
                assert_eq!(incoming.data().await.unwrap().unwrap(), "upload");
                assert!(incoming.data().await.is_none());
                body.send_data(Bytes::from_static(b"ignored"), false)
                    .unwrap();
                let mut trailers = http::HeaderMap::new();
                trailers.insert("x-test", http::HeaderValue::from_static("ignored"));
                body.send_trailers(trailers).unwrap();
                let mut downstream = response.into_body();
                while let Some(chunk) = downstream.data().await {
                    assert!(chunk.unwrap().is_empty());
                }
                assert!(downstream.trailers().await.unwrap().is_none());
            } else {
                let reason = std::future::poll_fn(|cx| body.poll_reset(cx))
                    .await
                    .unwrap();
                assert_eq!(reason, h2::Reason::CANCEL);
            }
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(request, exchange);
        })
        .await
        .unwrap();
    }
}
