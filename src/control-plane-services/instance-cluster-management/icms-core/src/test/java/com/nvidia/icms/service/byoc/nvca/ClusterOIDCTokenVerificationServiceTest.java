/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.nvidia.icms.service.byoc.nvca;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.when;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.nvidia.icms.configuration.nvca.NvcaConfigurationProperties;
import com.nvidia.icms.configuration.security.AuthManagerResolverConfiguration;
import com.nvidia.icms.configuration.security.TrustedJwtIssuerProperties;
import com.nvidia.icms.outbound.apikeys.ApiKeysService;
import com.nvidia.icms.outbound.cassandra.byoc.ClusterRepository;
import com.nvidia.icms.outbound.cassandra.byoc.entity.ClusterEntity;
import com.nvidia.icms.service.byoc.nvca.ClusterOIDCTokenVerificationService.Outcome;
import com.nvidia.icms.service.byoc.nvca.ClusterOIDCTokenVerificationService.RejectReason;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Real signature verification against a generated JWKS, covering the worker-only issuer and
 * single-audience checks and showing that the NVCA path keeps its existing behavior.
 */
@ExtendWith(MockitoExtension.class)
class ClusterOIDCTokenVerificationServiceTest {

    private static final String CLUSTER_ID = "cluster-a";
    private static final String CLUSTER_AUD = "nvcf-icms:" + CLUSTER_ID;
    private static final String ISSUER = "https://kubernetes.default.svc.cluster.local";
    private static final String WORKER_SUB = "system:serviceaccount:fn-ns:nvcf-worker";
    private static final String NVCA_SUB = "system:serviceaccount:nvca-system:nvca";

    @Mock
    private ClusterRepository clusterRepository;
    @Mock
    private ApiKeysService apiKeysService;
    @Mock
    private ClusterOidcIdentityService clusterOidcIdentityService;

    private RSAKey signingKey;
    private ClusterOIDCTokenVerificationService service;

    @BeforeEach
    void setUp() throws Exception {
        NvcaConfigurationProperties nvcaConfig = new NvcaConfigurationProperties();
        nvcaConfig.setOidcClusterIdentityEnabled(true);
        AuthManagerResolverConfiguration resolver = new AuthManagerResolverConfiguration(
                apiKeysService, clusterRepository, nvcaConfig, "ES256",
                "https://kubernetes.default.svc", "https://kubernetes.default.svc/openid/v1/jwks",
                "", "", new TrustedJwtIssuerProperties(), true);
        service = new ClusterOIDCTokenVerificationService(resolver, clusterOidcIdentityService);

        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        var kp = gen.generateKeyPair();
        signingKey = new RSAKey.Builder((RSAPublicKey) kp.getPublic())
                .privateKey((RSAPrivateKey) kp.getPrivate())
                .algorithm(JWSAlgorithm.RS256)
                .keyID("kid-1")
                .build();
    }

    private void registerCluster(String oidcIssuer) {
        ClusterEntity cluster = new ClusterEntity();
        cluster.setClusterId(CLUSTER_ID);
        cluster.setJwks(new JWKSet(signingKey.toPublicJWK()).toString());
        cluster.setOidcIssuer(oidcIssuer);
        when(clusterOidcIdentityService.findByClusterId(CLUSTER_ID)).thenReturn(Optional.of(cluster));
    }

    private String sign(String issuer, String subject, List<String> audiences) throws Exception {
        JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder()
                .subject(subject)
                .audience(audiences)
                .issueTime(new Date())
                .expirationTime(new Date(System.currentTimeMillis() + 60_000));
        if (issuer != null) {
            claims.issuer(issuer);
        }
        SignedJWT jwt = new SignedJWT(
                new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("kid-1").build(), claims.build());
        jwt.sign(new RSASSASigner(signingKey));
        return jwt.serialize();
    }

    private Outcome verifyWorker(String token) {
        return service.verify(token, AuthManagerResolverConfiguration.workerSubjectValidator());
    }

    @Test
    void workerToken_registeredIssuerAndSingleAudience_isActive() throws Exception {
        registerCluster(ISSUER);

        Outcome outcome = verifyWorker(sign(ISSUER, WORKER_SUB, List.of(CLUSTER_AUD)));

        assertTrue(outcome.isActive());
        assertEquals(CLUSTER_ID, outcome.getClusterId());
    }

    @Test
    void workerToken_issuerDiffersFromRegistered_isRejected() throws Exception {
        registerCluster(ISSUER);

        Outcome outcome = verifyWorker(sign("https://other-issuer.example.com", WORKER_SUB, List.of(CLUSTER_AUD)));

        assertFalse(outcome.isActive());
        assertEquals(RejectReason.SIGNATURE_INVALID, outcome.getReason());
    }

    @Test
    void workerToken_missingIssuer_isRejected() throws Exception {
        registerCluster(ISSUER);

        Outcome outcome = verifyWorker(sign(null, WORKER_SUB, List.of(CLUSTER_AUD)));

        assertFalse(outcome.isActive());
        assertEquals(RejectReason.SIGNATURE_INVALID, outcome.getReason());
    }

    @Test
    void workerToken_clusterWithoutRegisteredIssuer_isRejected() throws Exception {
        registerCluster(null);

        Outcome outcome = verifyWorker(sign(ISSUER, WORKER_SUB, List.of(CLUSTER_AUD)));

        assertFalse(outcome.isActive());
        assertEquals(RejectReason.SIGNATURE_INVALID, outcome.getReason());
    }

    @Test
    void workerToken_repeatedClusterAudience_isRejected() throws Exception {
        registerCluster(ISSUER);

        Outcome outcome = verifyWorker(sign(ISSUER, WORKER_SUB, List.of(CLUSTER_AUD, CLUSTER_AUD)));

        assertFalse(outcome.isActive());
        assertEquals(RejectReason.SIGNATURE_INVALID, outcome.getReason());
    }

    @Test
    void workerToken_extraNonClusterAudience_isActive() throws Exception {
        registerCluster(ISSUER);

        Outcome outcome = verifyWorker(sign(ISSUER, WORKER_SUB, List.of(CLUSTER_AUD, "other-audience")));

        assertTrue(outcome.isActive());
    }

    @Test
    void nvcaToken_pathUnchanged_doesNotRequireRegisteredIssuer() throws Exception {
        registerCluster(null);

        Outcome outcome = service.verify(sign("https://any-issuer.example.com", NVCA_SUB, List.of(CLUSTER_AUD)));

        assertTrue(outcome.isActive());
    }
}
