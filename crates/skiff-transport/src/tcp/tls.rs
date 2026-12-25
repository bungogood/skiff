use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use rustls::client::Resumption;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection};

use crate::Error;

pub(super) struct Tls {
    client: Arc<ClientConfig>,
    server: Arc<ServerConfig>,
    peers: BTreeMap<SocketAddr, CertificateDer<'static>>,
}

impl Tls {
    pub(super) fn load<P: AsRef<Path>>(
        ca: &Path,
        certificate: &Path,
        private_key: &Path,
        peers: impl IntoIterator<Item = (SocketAddr, P)>,
    ) -> Result<Self, Error> {
        let mut roots = RootCertStore::empty();
        for root in CertificateDer::pem_file_iter(ca).map_err(io::Error::other)? {
            roots
                .add(root.map_err(io::Error::other)?)
                .map_err(io::Error::other)?;
        }
        if roots.is_empty() {
            return Err(Error::InvalidInput("TCP TLS requires a CA certificate"));
        }
        let chain = certificates(certificate)?;
        let Some(leaf) = chain.first() else {
            return Err(Error::InvalidInput("TCP TLS requires a local certificate"));
        };
        let mut pins = BTreeMap::new();
        for (endpoint, path) in peers {
            let certs = certificates(path.as_ref())?;
            let [cert] = certs.as_slice() else {
                return Err(Error::InvalidInput(
                    "TCP TLS peer file must contain one leaf certificate",
                ));
            };
            if cert == leaf
                || pins.values().any(|pin| pin == cert)
                || pins.insert(endpoint, cert.clone()).is_some()
            {
                return Err(Error::InvalidInput(
                    "TCP TLS requires distinct peer certificates and endpoints",
                ));
            }
        }
        let key = PrivateKeyDer::from_pem_file(private_key).map_err(io::Error::other)?;
        #[expect(
            deprecated,
            reason = "the ring provider is available on the supported targets; this mode uses classical TLS 1.3"
        )]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let versions = &[&rustls::version::TLS13];
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots.clone()), provider.clone())
                .build()
                .map_err(io::Error::other)?;
        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(versions)
            .map_err(io::Error::other)?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain.clone(), key.clone_key())
            .map_err(io::Error::other)?;
        server.send_tls13_tickets = 0;
        let mut client = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .map_err(io::Error::other)?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(io::Error::other)?;
        client.resumption = Resumption::disabled();
        Ok(Self {
            client: Arc::new(client),
            server: Arc::new(server),
            peers: pins,
        })
    }

    pub(super) fn endpoints(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        self.peers.keys().copied()
    }

    pub(super) fn client(&self, peer: SocketAddr) -> io::Result<ClientConnection> {
        ClientConnection::new(self.client.clone(), ServerName::from(peer.ip()))
            .map_err(io::Error::other)
    }

    pub(super) fn server(&self) -> io::Result<ServerConnection> {
        ServerConnection::new(self.server.clone()).map_err(io::Error::other)
    }

    pub(super) fn authenticate(
        &self,
        peer: SocketAddr,
        chain: Option<&[CertificateDer<'_>]>,
    ) -> io::Result<()> {
        let leaf = chain.and_then(|chain| chain.first());
        if leaf.is_some() && leaf == self.peers.get(&peer) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "TCP TLS peer certificate does not match its endpoint",
            ))
        }
    }
}

fn certificates(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_file_iter(path)
        .map_err(io::Error::other)?
        .collect::<Result<_, _>>()
        .map_err(io::Error::other)
}
