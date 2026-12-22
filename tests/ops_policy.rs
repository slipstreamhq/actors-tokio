#![cfg(all(feature = "cluster", feature = "tls"))]
#![forbid(unsafe_code)]

use std::{net::SocketAddr, time::Duration};

use actors_tokio::{
    ClusterConfig, ClusterError, ClusterNode, ClusterPolicy, ClusterProfile, IpCidr, NodeId,
    PolicyViolation, ShardedSystem,
    tls::{DEFAULT_CLUSTER_ALPN, TlsTransportConfig},
};
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};

fn build_mtls() -> TlsTransportConfig {
    let mut ca_params = CertificateParams::new(Vec::new()).expect("ca params");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_key = KeyPair::generate().expect("ca key");
    let ca_cert = ca_params.self_signed(&ca_key).expect("ca cert");
    let ca_pem = ca_cert.pem().into_bytes();
    let issuer = Issuer::new(ca_params, ca_key);

    let mut leaf = CertificateParams::new(vec![
        String::from("localhost"),
        String::from("127.0.0.1"),
    ])
    .expect("leaf params");
    leaf.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let leaf_key = KeyPair::generate().expect("leaf key");
    let leaf_cert = leaf.signed_by(&leaf_key, &issuer).expect("sign leaf");

    TlsTransportConfig::from_pem_mtls(
        &ca_pem,
        leaf_cert.pem().as_bytes(),
        leaf_key.serialize_pem().as_bytes(),
        "localhost",
        &[DEFAULT_CLUSTER_ALPN],
    )
    .expect("valid mTLS config")
}

#[tokio::test]
async fn tokio_ops_policy_rejects_plaintext_and_enforces_cidr_allowlist() {
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();

    // 1. Fail-closed: ZeroTrustMtls rejects plaintext TCP before spawning shards.
    let bad_cfg =
        ClusterConfig::new(NodeId(1), listen).with_profile(ClusterProfile::ZeroTrustMtls);
    let err = ClusterNode::start(ShardedSystem::builder(1), bad_cfg)
        .await
        .expect_err("ZeroTrustMtls must reject plaintext TCP");
    assert!(
        matches!(
            err,
            ClusterError::Policy(PolicyViolation::UnencryptedTransportRejected { .. })
        ),
        "unexpected error: {err:?}"
    );

    // 2. ZeroTrustMtls accepts mTLS transport.
    let mtls_cfg = ClusterConfig::new(NodeId(1), listen)
        .with_profile(ClusterProfile::ZeroTrustMtls)
        .with_tls(build_mtls())
        .with_zone("eu-north-1a")
        .with_label("tier", "core");
    let mtls_node = ClusterNode::start(ShardedSystem::builder(1), mtls_cfg)
        .await
        .expect("ZeroTrustMtls must accept mTLS");
    mtls_node.shutdown().await;

    // 3. CIDR allowlist rejects inbound connections from 127.0.0.1 before handshake.
    let mut cidr_policy = ClusterPolicy::from_profile(ClusterProfile::AirGappedOnPrem);
    cidr_policy.security.allowed_peer_cidrs = vec![IpCidr::parse("10.0.0.0/8").unwrap()];
    let cidr_cfg = ClusterConfig::new(NodeId(2), listen).with_policy(cidr_policy);
    let cidr_node = ClusterNode::start(ShardedSystem::builder(1), cidr_cfg)
        .await
        .expect("CIDR node start");
    let bound = cidr_node.listen_addr();

    let _conn = tokio::net::TcpStream::connect(bound)
        .await
        .expect("connect TCP");
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while cidr_node.metrics().rejected_inbound_connections == 0
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        cidr_node.metrics().rejected_inbound_connections >= 1,
        "expected disallowed 127.0.0.1 peer to be rejected by CIDR policy"
    );
    cidr_node.shutdown().await;
}
