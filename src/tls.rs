// Copyright 2023-2026 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::IoError;
#[cfg(feature = "tls")]
use pyo3::exceptions::PyValueError;
#[cfg(feature = "tls")]
use pyo3::types::{PyBytes, PyInt};
#[cfg(feature = "tls")]
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
#[cfg(feature = "tls")]
use rustls::client::{verify_server_name, WebPkiServerVerifier};
#[cfg(feature = "tls")]
use rustls::crypto::CryptoProvider;
#[cfg(feature = "tls")]
use rustls::pki_types::pem::{self, PemObject};
#[cfg(feature = "tls")]
use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
#[cfg(feature = "tls")]
use rustls::server::ParsedCertificate;
#[cfg(feature = "tls")]
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
#[cfg(feature = "tls")]
use std::sync::Arc;

    ////////////////////////////////////////////////////////////////////////////////////////////
    //
    //  TlsConfig
    //
    ////////////////////////////////////////////////////////////////////////////////////////////

    #[cfg(feature = "tls")]
    #[gen_stub_pyclass]
    #[pyclass(from_py_object, 
        name = "TlsConfig",
        module = "aerospike_native._native",
        subclass,
    )]
    #[cfg_attr(not(Py_GIL_DISABLED), pyo3(freelist = 100))]
    #[derive(Clone)]
    pub struct TlsConfig {
        pub(crate) _as: std::sync::Arc<rustls::ClientConfig>,
        /// Encrypt only the login exchange; data connections are cleartext.
        pub(crate) for_login_only: bool,
    }

    // Type alias to allow function signatures to compile when TLS is disabled
    #[cfg(not(feature = "tls"))]
    type TlsConfig = ();


    // ----------------------------------------------------------------------
    // Shared construction
    //
    // The parts both constructors share, so each TLS option is implemented
    // once rather than per constructor.
    // ----------------------------------------------------------------------

    /// Build the trust anchors.
    ///
    /// With *cafile*, only the certificates in that file are trusted: a
    /// cluster signed by a private CA must not also accept a certificate from
    /// every public one. Without it, the server is verified against the public
    /// roots compiled into the client, which is what a `tls_name`-only setup
    /// needs. Those roots are fixed at build time; OS certificate updates do
    /// not reach them.
    #[cfg(feature = "tls")]
    fn build_root_store(cafile: Option<&str>) -> PyResult<rustls::RootCertStore> {
        let Some(cafile) = cafile else {
            return Ok(rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.into(),
            });
        };

        let mut root_store = rustls::RootCertStore::empty();
        for cert in load_pem_certs(cafile, "CA file")? {
            root_store.add(cert).map_err(|e| {
                PyErr::new::<IoError, _>(format!("Cannot add CA certificate: {}", e))
            })?;
        }
        // An empty store fails every handshake with an unknown-issuer error
        // that never mentions the file, so refuse it here instead.
        if root_store.is_empty() {
            return Err(PyErr::new::<IoError, _>(format!(
                "No CA certificates found in {}",
                cafile
            )));
        }

        Ok(root_store)
    }

    /// Read every certificate in the PEM file at *path*; *what* names the file
    /// in error messages.
    #[cfg(feature = "tls")]
    fn load_pem_certs(path: &str, what: &str) -> PyResult<Vec<CertificateDer<'static>>> {
        CertificateDer::pem_file_iter(path)
            .map_err(|e| pem_error(e, path, what))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| pem_error(e, path, what))
    }

    /// Read the first PKCS#8 private key in the PEM file at *path*.
    #[cfg(feature = "tls")]
    fn load_pem_pkcs8_key(path: &str) -> PyResult<PrivatePkcs8KeyDer<'static>> {
        PrivatePkcs8KeyDer::from_pem_file(path).map_err(|e| match e {
            pem::Error::NoItemsFound => match std::fs::read_to_string(path) {
                Ok(text) if encrypted_key_block(&text).is_some() => {
                    PyErr::new::<PyValueError, _>(format!(
                        "Key file {} is encrypted; pass keyfile_password",
                        path
                    ))
                }
                _ => PyErr::new::<IoError, _>(format!("No private key found in {}", path)),
            },
            e => pem_error(e, path, "key file"),
        })
    }

    /// The encrypted-key schemes `load_encrypted_pkcs8_key` can decrypt.
    #[cfg(feature = "tls")]
    const SUPPORTED_KEY_ENCRYPTION: &str =
        "PBES2 with AES, keyed by PBKDF2-HMAC-SHA-2 or scrypt";

    /// Decrypt the encrypted PKCS#8 (PBES2) private key in the PEM file at *path*.
    ///
    /// A file without an encrypted key is refused rather than read as plain:
    /// a password that is silently ignored hides a mixed-up key file. Any
    /// scheme other than [`SUPPORTED_KEY_ENCRYPTION`] fails to parse, except
    /// PBKDF2-HMAC-SHA1, which is caught before decrypting so that a failure
    /// to decrypt means a wrong password.
    #[cfg(feature = "tls")]
    fn load_encrypted_pkcs8_key(
        path: &str,
        password: &str,
    ) -> PyResult<PrivatePkcs8KeyDer<'static>> {
        let parse_error = |e: &dyn std::fmt::Display| {
            PyErr::new::<IoError, _>(format!(
                "Cannot parse key file {}: {}; supported encryption: {}",
                path, e, SUPPORTED_KEY_ENCRYPTION
            ))
        };
        let text = std::fs::read_to_string(path).map_err(|e| {
            PyErr::new::<IoError, _>(format!("Cannot open key file {}: {}", path, e))
        })?;
        let block = encrypted_key_block(&text).ok_or_else(|| {
            PyErr::new::<PyValueError, _>(format!(
                "keyfile_password is set but {} holds no encrypted private key",
                path
            ))
        })?;
        let (_, doc) = pkcs8::Document::from_pem(block).map_err(|e| parse_error(&e))?;
        let info = pkcs8::EncryptedPrivateKeyInfoOwned::try_from(doc.as_bytes())
            .map_err(|e| parse_error(&e))?;
        let sha1_kdf = info
            .encryption_algorithm
            .pbes2()
            .and_then(|params| params.kdf.pbkdf2())
            .is_some_and(|kdf| kdf.prf == pkcs8::pkcs5::pbes2::Pbkdf2Prf::HmacWithSha1);
        if sha1_kdf {
            return Err(PyErr::new::<PyValueError, _>(format!(
                "Key file {} is encrypted with PBKDF2-HMAC-SHA1, which is not supported \
                 (supported: {}); re-encrypt it with \
                 `openssl pkcs8 -topk8 -v2 aes-256-cbc -in <key> -out <new key>`",
                path, SUPPORTED_KEY_ENCRYPTION
            )));
        }
        let key = info.decrypt(password).map_err(|_| {
            PyErr::new::<PyValueError, _>(format!(
                "Cannot decrypt key file {}: wrong keyfile_password",
                path
            ))
        })?;
        Ok(PrivatePkcs8KeyDer::from(key.as_bytes().to_vec()))
    }

    /// The `ENCRYPTED PRIVATE KEY` PEM block in *text*, if there is one.
    #[cfg(feature = "tls")]
    fn encrypted_key_block(text: &str) -> Option<&str> {
        const BEGIN: &str = "-----BEGIN ENCRYPTED PRIVATE KEY-----";
        const END: &str = "-----END ENCRYPTED PRIVATE KEY-----";
        let start = text.find(BEGIN)?;
        let end = start + text[start..].find(END)? + END.len();
        Some(&text[start..end])
    }

    /// Big-endian bytes of each serial number with no leading zero bytes,
    /// the form `cert_serial` returns.
    #[cfg(feature = "tls")]
    fn serial_bytes(serials: &[Bound<'_, PyInt>]) -> PyResult<Vec<Vec<u8>>> {
        serials
            .iter()
            .map(|n| {
                if n.lt(0)? {
                    return Err(PyErr::new::<PyValueError, _>(format!(
                        "Certificate serial numbers are not negative; got {}",
                        n
                    )));
                }
                let bits: usize = n.call_method0("bit_length")?.extract()?;
                let bytes = n.call_method1("to_bytes", (bits.div_ceil(8), "big"))?;
                Ok(bytes.cast::<PyBytes>()?.as_bytes().to_vec())
            })
            .collect()
    }

    /// The serial number of a DER certificate, big-endian with leading zero
    /// bytes stripped.
    ///
    /// `Certificate ::= SEQUENCE { tbsCertificate SEQUENCE { [0] version
    /// OPTIONAL, serialNumber INTEGER, ... }, ... }`
    #[cfg(feature = "tls")]
    fn cert_serial(cert: &[u8]) -> Option<&[u8]> {
        let (0x30, cert, _) = der_tlv(cert)? else {
            return None;
        };
        let (0x30, tbs, _) = der_tlv(cert)? else {
            return None;
        };
        let (mut tag, mut value, rest) = der_tlv(tbs)?;
        if tag == 0xA0 {
            (tag, value, _) = der_tlv(rest)?;
        }
        if tag != 0x02 {
            return None;
        }
        let zeros = value.iter().take_while(|&&b| b == 0).count();
        Some(&value[zeros..])
    }

    /// Split one DER tag-length-value off the front of *buf*: `(tag, value, rest)`.
    #[cfg(feature = "tls")]
    fn der_tlv(buf: &[u8]) -> Option<(u8, &[u8], &[u8])> {
        let (&tag, rest) = buf.split_first()?;
        let (&first, rest) = rest.split_first()?;
        let (len, rest) = if first < 0x80 {
            (usize::from(first), rest)
        } else {
            let n = usize::from(first & 0x7f);
            if n == 0 || n > std::mem::size_of::<usize>() || rest.len() < n {
                return None;
            }
            let (len_bytes, rest) = rest.split_at(n);
            let len = len_bytes.iter().fold(0usize, |len, &b| (len << 8) | usize::from(b));
            (len, rest)
        };
        (rest.len() >= len).then(|| (tag, &rest[..len], &rest[len..]))
    }

    /// Server-certificate check with trust-all and serial revocation layered
    /// over the standard one.
    ///
    /// Trust-all skips the issuer chain and, with it, the validity dates: the
    /// certificate must still name the server and the handshake signatures are
    /// still verified. Revoked serials are refused on every connection,
    /// trust-all or not.
    #[cfg(feature = "tls")]
    #[derive(Debug)]
    struct ServerVerifier {
        standard: Arc<WebPkiServerVerifier>,
        trust_all: bool,
        revoked_serials: Vec<Vec<u8>>,
    }

    #[cfg(feature = "tls")]
    impl ServerCertVerifier for ServerVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            server_name: &ServerName<'_>,
            ocsp_response: &[u8],
            now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            if self.trust_all {
                verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)?;
            } else {
                self.standard.verify_server_cert(
                    end_entity,
                    intermediates,
                    server_name,
                    ocsp_response,
                    now,
                )?;
            }
            if !self.revoked_serials.is_empty() {
                let serial = cert_serial(end_entity)
                    .ok_or(rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
                if self.revoked_serials.iter().any(|s| s.as_slice() == serial) {
                    return Err(rustls::Error::InvalidCertificate(CertificateError::Revoked));
                }
            }
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            self.standard.verify_tls12_signature(message, cert, dss)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            self.standard.verify_tls13_signature(message, cert, dss)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.standard.supported_verify_schemes()
        }
    }

    /// The process-wide crypto provider, or `ring` when none is installed.
    #[cfg(feature = "tls")]
    fn default_provider() -> Arc<CryptoProvider> {
        CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(rustls::crypto::ring::default_provider()))
    }

    /// Convert a PEM read failure on the file at *path* into an `IoError`.
    #[cfg(feature = "tls")]
    fn pem_error(e: pem::Error, path: &str, what: &str) -> PyErr {
        let message = match e {
            pem::Error::Io(e) => format!("Cannot open {} {}: {}", what, path, e),
            e => format!("Cannot parse {} {}: {}", what, path, e),
        };
        PyErr::new::<IoError, _>(message)
    }

    /// Resolve protocol-version names to rustls versions.
    ///
    /// Unknown names are rejected rather than ignored: silently dropping a
    /// version restriction is how a caller ends up negotiating something they
    /// explicitly excluded.
    #[cfg(feature = "tls")]
    fn resolve_protocols(
        protocols: &[String],
    ) -> PyResult<Vec<&'static rustls::SupportedProtocolVersion>> {
        protocols
            .iter()
            .map(|name| match name.trim().to_ascii_uppercase().as_str() {
                "TLSV1.2" | "TLSV12" | "TLS1.2" => Ok(&rustls::version::TLS12),
                "TLSV1.3" | "TLSV13" | "TLS1.3" => Ok(&rustls::version::TLS13),
                other => Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                    "Unsupported TLS protocol {:?}; supported: TLSv1.2, TLSv1.3",
                    other
                ))),
            })
            .collect()
    }

    /// Resolve cipher-suite names against the default provider's suites.
    ///
    /// Rejects unknown names for the same reason as `resolve_protocols`, and
    /// names the available suites in the error so the caller can correct it
    /// without going to the rustls docs.
    #[cfg(feature = "tls")]
    fn resolve_cipher_suites(
        ciphers: &[String],
    ) -> PyResult<Vec<rustls::SupportedCipherSuite>> {
        let available: Vec<rustls::SupportedCipherSuite> = default_provider().cipher_suites.clone();
        ciphers
            .iter()
            .map(|name| {
                let want = name.trim().to_ascii_uppercase();
                available
                    .iter()
                    .find(|suite: &&rustls::SupportedCipherSuite| {
                        format!("{:?}", suite.suite()).to_ascii_uppercase() == want
                    })
                    .copied()
                    .ok_or_else(|| {
                        let names: Vec<String> = available
                            .iter()
                            .map(|s| format!("{:?}", s.suite()))
                            .collect();
                        PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                            "Unknown cipher suite {:?}; supported: {}",
                            name,
                            names.join(", ")
                        ))
                    })
            })
            .collect()
    }

    /// Assemble a `ClientConfig` from resolved parts.
    ///
    /// The standard verifier is replaced only when trust-all or revocation is
    /// asked for, so a plain config keeps the stock rustls path.
    #[cfg(feature = "tls")]
    fn build_client_config(
        root_store: rustls::RootCertStore,
        protocols: Option<&[String]>,
        ciphers: Option<&[String]>,
        client_auth: Option<(
            Vec<rustls::pki_types::CertificateDer<'static>>,
            rustls::pki_types::PrivateKeyDer<'static>,
        )>,
        trust_all: bool,
        revoked_serials: Vec<Vec<u8>>,
    ) -> PyResult<rustls::ClientConfig> {
        use rustls::ClientConfig;

        let versions = match protocols {
            Some(names) => resolve_protocols(names)?,
            None => rustls::ALL_VERSIONS.to_vec(),
        };

        let builder = match ciphers {
            Some(names) => {
                let suites = resolve_cipher_suites(names)?;
                let provider = CryptoProvider {
                    cipher_suites: suites,
                    ..(*default_provider()).clone()
                };
                ClientConfig::builder_with_provider(provider.into())
                    .with_protocol_versions(&versions)
                    .map_err(|e| {
                        PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
                            "Cannot build TLS config: {}",
                            e
                        ))
                    })?
            }
            None => ClientConfig::builder_with_protocol_versions(&versions),
        };

        let builder = if trust_all || !revoked_serials.is_empty() {
            if trust_all {
                log::warn!(
                    "TLS trusts server certificates from any issuer; the connection is \
                     encrypted but the server is not authenticated"
                );
            }
            let roots = Arc::new(root_store);
            let standard = WebPkiServerVerifier::builder_with_provider(roots, default_provider())
                .build()
                .map_err(|e| {
                    PyErr::new::<IoError, _>(format!("Cannot build TLS verifier: {}", e))
                })?;
            builder.dangerous().with_custom_certificate_verifier(Arc::new(ServerVerifier {
                standard,
                trust_all,
                revoked_serials,
            }))
        } else {
            builder.with_root_certificates(root_store)
        };

        match client_auth {
            Some((certs, key)) => builder.with_client_auth_cert(certs, key).map_err(|e| {
                PyErr::new::<IoError, _>(format!(
                    "Cannot build TLS config with client auth: {}",
                    e
                ))
            }),
            None => Ok(builder.with_no_client_auth()),
        }
    }

    #[cfg(feature = "tls")]
    #[gen_stub_pymethods]
    #[pymethods]
    impl TlsConfig {
        /// Create a TlsConfig.
        ///
        /// Args:
        ///     cafile: Path to a CA certificate file (PEM). When given, only
        ///         the CAs in this file are trusted. Optional -- when omitted
        ///         the server is verified against the public roots compiled
        ///         into the client (not the OS trust store), which is what a
        ///         ``tls_name``-only setup needs.
        ///     protocols: Allowed TLS versions, e.g. ``["TLSv1.3"]``. Omit for
        ///         the rustls default (TLS 1.2 and 1.3).
        ///     ciphers: Allowed cipher suites by rustls name, e.g.
        ///         ``["TLS13_AES_256_GCM_SHA384"]``. Omit for the provider
        ///         default. Unknown names raise rather than being ignored.
        ///     for_login_only: Use TLS for the login exchange only; every
        ///         other connection to the server is cleartext. The login
        ///         connection is closed once the session token is held and
        ///         a new cleartext connection is opened to the node's
        ///         cleartext address, so no socket is ever downgraded.
        ///         Requires authentication; the client refuses it with no
        ///         credentials, where it would only mean "no TLS at all".
        ///         Default ``False``: TLS for all communication.
        ///     trust_all_certificates: Accept a server certificate from any
        ///         issuer and outside its validity dates, so *cafile* and the
        ///         public roots are not consulted and an expired certificate
        ///         is accepted. The certificate must still carry the server's
        ///         TLS name and revoked serials are still refused. The connection is
        ///         encrypted but the server is not authenticated, so this is
        ///         for development and testing only; a warning is logged.
        ///         Default ``False``.
        ///     revoked_serials: Serial numbers of server certificates to
        ///         refuse even when they are otherwise valid, as ``int`` values.
        ///         Checked on every TLS connection.
        ///
        /// Returns:
        ///     TlsConfig
        ///
        /// Raises:
        ///     ValueError: An unknown protocol or cipher name, or a negative
        ///         serial number.
        ///     IoError: A CA file that cannot be read or holds no certificates.
        #[new]
        #[pyo3(signature = (
            cafile=None,
            *,
            protocols=None,
            ciphers=None,
            for_login_only=false,
            trust_all_certificates=false,
            revoked_serials=None,
        ))]
        pub fn new(
            cafile: Option<String>,
            protocols: Option<Vec<String>>,
            ciphers: Option<Vec<String>>,
            for_login_only: bool,
            trust_all_certificates: bool,
            revoked_serials: Option<Vec<Bound<'_, PyInt>>>,
        ) -> PyResult<Self> {
            let root_store = build_root_store(cafile.as_deref())?;
            let config = build_client_config(
                root_store,
                protocols.as_deref(),
                ciphers.as_deref(),
                None,
                trust_all_certificates,
                serial_bytes(revoked_serials.as_deref().unwrap_or_default())?,
            )?;
            Ok(TlsConfig { _as: Arc::new(config), for_login_only })
        }

        /// Whether TLS covers the login exchange only; see the constructor.
        #[getter]
        pub fn get_for_login_only(&self) -> bool {
            self.for_login_only
        }

        #[setter]
        pub fn set_for_login_only(&mut self, value: bool) {
            self.for_login_only = value;
        }

        /// Create a TlsConfig with client (mutual) authentication.
        ///
        /// Args:
        ///     cafile: Path to a CA certificate file (PEM), or ``None`` to
        ///         verify against the public roots compiled into the client;
        ///         see :meth:`TlsConfig`.
        ///     certfile: Path to the client certificate file (PEM).
        ///     keyfile: Path to the client private key file (PEM, PKCS#8),
        ///         either plain (``BEGIN PRIVATE KEY``) or encrypted
        ///         (``BEGIN ENCRYPTED PRIVATE KEY``).
        ///     keyfile_password: Password that decrypts an encrypted
        ///         *keyfile*. Required for an encrypted key; refused for a
        ///         plain one. The key must use PBES2 with AES, keyed by
        ///         PBKDF2-HMAC-SHA-2 or scrypt, as OpenSSL 1.1 and later
        ///         write by default.
        ///     protocols: Allowed TLS versions; see :meth:`TlsConfig`.
        ///     ciphers: Allowed cipher suites; see :meth:`TlsConfig`.
        ///     for_login_only: TLS for the login exchange only; see
        ///         :meth:`TlsConfig`.
        ///     trust_all_certificates: Accept a server certificate from any
        ///         issuer and outside its validity dates; see :meth:`TlsConfig`.
        ///     revoked_serials: Server certificate serial numbers to refuse;
        ///         see :meth:`TlsConfig`.
        ///
        /// Returns:
        ///     TlsConfig
        ///
        /// Raises:
        ///     ValueError: An encrypted key without *keyfile_password*, a
        ///         password for a plain key, a wrong password, a key encrypted
        ///         with PBKDF2-HMAC-SHA1, an unknown protocol or cipher name,
        ///         or a negative serial number.
        ///     IoError: A certificate or key file that cannot be read,
        ///         including a key encrypted with a scheme other than PBES2
        ///         with AES.
        #[staticmethod]
        #[pyo3(signature = (
            cafile,
            certfile,
            keyfile,
            *,
            keyfile_password=None,
            protocols=None,
            ciphers=None,
            for_login_only=false,
            trust_all_certificates=false,
            revoked_serials=None,
        ))]
        #[allow(clippy::too_many_arguments)]
        pub fn with_client_auth(
            cafile: Option<String>,
            certfile: String,
            keyfile: String,
            keyfile_password: Option<String>,
            protocols: Option<Vec<String>>,
            ciphers: Option<Vec<String>>,
            for_login_only: bool,
            trust_all_certificates: bool,
            revoked_serials: Option<Vec<Bound<'_, PyInt>>>,
        ) -> PyResult<Self> {
            let root_store = build_root_store(cafile.as_deref())?;
            let client_certs = load_pem_certs(&certfile, "client cert file")?;
            let client_key = match keyfile_password.as_deref() {
                Some(password) => load_encrypted_pkcs8_key(&keyfile, password)?,
                None => load_pem_pkcs8_key(&keyfile)?,
            };

            let config = build_client_config(
                root_store,
                protocols.as_deref(),
                ciphers.as_deref(),
                Some((client_certs, client_key.into())),
                trust_all_certificates,
                serial_bytes(revoked_serials.as_deref().unwrap_or_default())?,
            )?;
            Ok(TlsConfig { _as: Arc::new(config), for_login_only })
        }
    }

    // These never unwrap an `Err` or format a `PyErr`: its `Debug` needs a
    // live interpreter, which this test binary does not start.
    #[cfg(all(test, feature = "tls"))]
    mod tests {
        use super::{
            build_root_store, cert_serial, default_provider, load_encrypted_pkcs8_key,
            load_pem_pkcs8_key, ServerVerifier,
        };
        use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
        use rustls::client::WebPkiServerVerifier;
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
        use rustls::CertificateError;
        use std::sync::Arc;

        const TEST_CA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/test-ca.pem");
        /// Self-signed for `leaf.test` (not by TEST_CA), serial 0x8BADF00D.
        const TEST_LEAF: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/test-leaf.pem");
        const TEST_KEY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/test-key.pem");
        const TEST_KEY_ENCRYPTED: &str =
            concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/test-key-encrypted.pem");
        /// TEST_KEY under PBES2 / PBKDF2-HMAC-SHA1 / AES-256-CBC, same password.
        const TEST_KEY_ENCRYPTED_SHA1: &str =
            concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/test-key-encrypted-sha1.pem");
        const TEST_KEY_PASSWORD: &str = "testdata-pass";
        const LEAF_SERIAL: [u8; 4] = [0x8B, 0xAD, 0xF0, 0x0D];

        fn leaf() -> CertificateDer<'static> {
            CertificateDer::from_pem_file(TEST_LEAF).expect("test leaf must load")
        }

        fn verifier(trust_all: bool, revoked_serials: Vec<Vec<u8>>) -> ServerVerifier {
            let Ok(roots) = build_root_store(Some(TEST_CA)) else {
                panic!("test CA must load");
            };
            let roots = Arc::new(roots);
            let standard = WebPkiServerVerifier::builder_with_provider(roots, default_provider())
                .build()
                .expect("verifier must build");
            ServerVerifier { standard, trust_all, revoked_serials }
        }

        fn check(
            v: &ServerVerifier,
            name: &'static str,
        ) -> Result<ServerCertVerified, rustls::Error> {
            let name = ServerName::try_from(name).expect("valid DNS name");
            v.verify_server_cert(&leaf(), &[], &name, &[], UnixTime::now())
        }

        #[test]
        fn cafile_is_the_only_trust_anchor() {
            let Ok(store) = build_root_store(Some(TEST_CA)) else {
                panic!("test CA must load");
            };
            assert_eq!(store.len(), 1);
        }

        #[test]
        fn bundled_roots_load_without_cafile() {
            let Ok(store) = build_root_store(None) else {
                panic!("bundled roots must load");
            };
            assert!(!store.is_empty());
        }

        #[test]
        fn cafile_without_certificates_is_rejected() {
            let path = std::env::temp_dir()
                .join(format!("pnc-empty-ca-{}.pem", std::process::id()));
            std::fs::write(&path, "").expect("write empty CA file");
            let result = build_root_store(path.to_str());
            let _ = std::fs::remove_file(&path);
            assert!(result.is_err());
        }

        #[test]
        fn key_file_without_a_key_is_rejected() {
            assert!(load_pem_pkcs8_key(TEST_CA).is_err());
        }

        #[test]
        fn serial_drops_the_der_sign_byte() {
            assert_eq!(cert_serial(leaf().as_ref()), Some(&LEAF_SERIAL[..]));
        }

        #[test]
        fn truncated_certificate_has_no_serial() {
            assert_eq!(cert_serial(&leaf().as_ref()[..20]), None);
        }

        #[test]
        fn standard_check_refuses_an_unknown_issuer() {
            assert!(check(&verifier(false, vec![]), "leaf.test").is_err());
        }

        #[test]
        fn trust_all_accepts_any_issuer() {
            assert!(check(&verifier(true, vec![]), "leaf.test").is_ok());
        }

        #[test]
        fn trust_all_still_checks_the_name() {
            assert!(check(&verifier(true, vec![]), "other.test").is_err());
        }

        #[test]
        fn revoked_serial_is_refused_even_under_trust_all() {
            let result = check(&verifier(true, vec![LEAF_SERIAL.to_vec()]), "leaf.test");
            assert!(matches!(
                result,
                Err(rustls::Error::InvalidCertificate(CertificateError::Revoked))
            ));
        }

        #[test]
        fn unlisted_serial_is_accepted() {
            assert!(check(&verifier(true, vec![vec![0x01]]), "leaf.test").is_ok());
        }

        #[test]
        fn encrypted_key_decrypts_to_the_plain_key() {
            let decrypted = load_encrypted_pkcs8_key(TEST_KEY_ENCRYPTED, TEST_KEY_PASSWORD);
            let Ok(decrypted) = decrypted else {
                panic!("encrypted test key must decrypt");
            };
            let Ok(plain) = load_pem_pkcs8_key(TEST_KEY) else {
                panic!("plain test key must load");
            };
            assert_eq!(decrypted.secret_pkcs8_der(), plain.secret_pkcs8_der());
        }

        #[test]
        fn wrong_key_password_is_rejected() {
            assert!(load_encrypted_pkcs8_key(TEST_KEY_ENCRYPTED, "wrong").is_err());
        }

        #[test]
        fn sha1_kdf_key_is_rejected_with_the_right_password() {
            assert!(load_encrypted_pkcs8_key(TEST_KEY_ENCRYPTED_SHA1, TEST_KEY_PASSWORD).is_err());
        }

        #[test]
        fn password_for_a_plain_key_is_rejected() {
            assert!(load_encrypted_pkcs8_key(TEST_KEY, TEST_KEY_PASSWORD).is_err());
        }

        #[test]
        fn encrypted_key_without_a_password_is_rejected() {
            assert!(load_pem_pkcs8_key(TEST_KEY_ENCRYPTED).is_err());
        }
    }
