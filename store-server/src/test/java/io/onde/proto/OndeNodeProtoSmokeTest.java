/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Onde commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package io.onde.proto;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.jupiter.api.Test;

/**
 * Smoke test for the generated protobuf + gRPC sources. Verifies the three acceptance criteria from
 * prompt 02.01:
 *
 * <ol>
 *   <li>{@code mvn clean compile} generates Java classes from .proto (verified by the fact that
 *       this test compiles at all — it imports the generated classes)
 *   <li>generated classes are importable from Java code (the imports above)
 *   <li>{@code AppendRequest.newBuilder().setProducerId("x").build()} builder pattern works
 * </ol>
 *
 * <p>Also pins:
 *
 * <ul>
 *   <li>round-trip serialisation byte-for-byte equality
 *   <li>gRPC service stub class generation (references {@link OndeNodeServiceGrpc})
 *   <li>nested enum visibility ({@link AppendResponse.Durability}, {@link
 *       AppendResponse.WriteThrottleHint})
 *   <li>{@code repeated bytes} round-trip for {@code intended_after}
 * </ul>
 */
class OndeNodeProtoSmokeTest {

    private static ByteString fillBytes(int length, int value) {
        byte[] b = new byte[length];
        for (int i = 0; i < length; i++) {
            b[i] = (byte) value;
        }
        return ByteString.copyFrom(b);
    }

    @Test
    void appendRequestBuilderRoundTrip() throws InvalidProtocolBufferException {
        AppendRequest request =
                AppendRequest.newBuilder()
                        .setProducerId("payments")
                        .setShardId(0)
                        .setParentHash(fillBytes(32, 0x11))
                        .setHlc(0xCAFEBABEDEADBEEFL)
                        .setSchemaHash(fillBytes(32, 0x22))
                        .setProducerKeyFingerprint(fillBytes(32, 0x33))
                        .setPayload(ByteString.copyFromUtf8("payload-bytes"))
                        .setSignature(fillBytes(64, 0x44))
                        .setIdempotencyToken(ByteString.copyFromUtf8("txn-2026-001"))
                        .addIntendedAfter(fillBytes(32, 0xAA))
                        .addIntendedAfter(fillBytes(32, 0xBB))
                        .build();

        // Field-by-field assertions.
        assertThat(request.getProducerId()).isEqualTo("payments");
        assertThat(request.getShardId()).isZero();
        assertThat(request.getParentHash()).isEqualTo(fillBytes(32, 0x11));
        assertThat(request.getHlc()).isEqualTo(0xCAFEBABEDEADBEEFL);
        assertThat(request.getSchemaHash()).isEqualTo(fillBytes(32, 0x22));
        assertThat(request.getProducerKeyFingerprint()).isEqualTo(fillBytes(32, 0x33));
        assertThat(request.getPayload().toStringUtf8()).isEqualTo("payload-bytes");
        assertThat(request.getSignature()).isEqualTo(fillBytes(64, 0x44));
        assertThat(request.getIdempotencyToken().toStringUtf8()).isEqualTo("txn-2026-001");
        assertThat(request.getIntendedAfterCount()).isEqualTo(2);
        assertThat(request.getIntendedAfter(0)).isEqualTo(fillBytes(32, 0xAA));
        assertThat(request.getIntendedAfter(1)).isEqualTo(fillBytes(32, 0xBB));

        // Wire round-trip — encode and decode must produce an equal message.
        byte[] wire = request.toByteArray();
        AppendRequest decoded = AppendRequest.parseFrom(wire);
        assertThat(decoded).isEqualTo(request);
    }

    @Test
    void appendResponseEnumsAreNested() {
        AppendResponse response =
                AppendResponse.newBuilder()
                        .setEventHash(fillBytes(32, 0x55))
                        .setDurability(AppendResponse.Durability.REGIONAL)
                        .setThrottleHint(AppendResponse.WriteThrottleHint.SLOW_DOWN)
                        .build();
        assertThat(response.getDurability()).isEqualTo(AppendResponse.Durability.REGIONAL);
        assertThat(response.getThrottleHint())
                .isEqualTo(AppendResponse.WriteThrottleHint.SLOW_DOWN);
        // The proto3 default for the first enum value (LOCAL=0, NONE=0) round-trips correctly.
        AppendResponse defaults =
                AppendResponse.newBuilder().setEventHash(fillBytes(32, 0x00)).build();
        assertThat(defaults.getDurability()).isEqualTo(AppendResponse.Durability.LOCAL);
        assertThat(defaults.getThrottleHint()).isEqualTo(AppendResponse.WriteThrottleHint.NONE);
    }

    @Test
    void ondeEventProtoRoundTrip() throws InvalidProtocolBufferException {
        OndeEventProto event =
                OndeEventProto.newBuilder()
                        .setHash(fillBytes(32, 0x99))
                        .setParentHash(fillBytes(32, 0x11))
                        .setHlc(42L)
                        .setSchemaHash(fillBytes(32, 0x22))
                        .setProducerKeyFingerprint(fillBytes(32, 0x33))
                        .setPayload(ByteString.copyFromUtf8("event body"))
                        .setSignature(fillBytes(64, 0x44))
                        .addIntendedAfter(fillBytes(32, 0xAA))
                        .build();
        OndeEventProto decoded = OndeEventProto.parseFrom(event.toByteArray());
        assertThat(decoded).isEqualTo(event);
    }

    @Test
    void replicateMessagesRoundTrip() throws InvalidProtocolBufferException {
        OndeEventProto event =
                OndeEventProto.newBuilder()
                        .setHash(fillBytes(32, 0xAA))
                        .setParentHash(fillBytes(32, 0x11))
                        .setHlc(7L)
                        .setSchemaHash(fillBytes(32, 0x22))
                        .setProducerKeyFingerprint(fillBytes(32, 0x33))
                        .setPayload(ByteString.copyFromUtf8("p"))
                        .setSignature(ByteString.copyFromUtf8("sig"))
                        .build();
        ReplicateRequest req =
                ReplicateRequest.newBuilder()
                        .setProducerId("payments")
                        .setShardId(0)
                        .setEvent(event)
                        .build();
        assertThat(ReplicateRequest.parseFrom(req.toByteArray())).isEqualTo(req);

        ReplicateAck ack =
                ReplicateAck.newBuilder()
                        .setEventHash(fillBytes(32, 0xAA))
                        .setFsynced(true)
                        .setReplicaNodeId("backup-node-2")
                        .build();
        assertThat(ReplicateAck.parseFrom(ack.toByteArray())).isEqualTo(ack);
    }

    @Test
    void pullAndHeartbeatRoundTrip() throws InvalidProtocolBufferException {
        PullRequest pull =
                PullRequest.newBuilder()
                        .setProducerId("orders")
                        .setFromHash(fillBytes(32, 0xCC))
                        .setMaxEvents(1000)
                        .setMaxBytes(1 << 20)
                        .build();
        assertThat(PullRequest.parseFrom(pull.toByteArray())).isEqualTo(pull);

        PullResponse response =
                PullResponse.newBuilder()
                        .addEvents(
                                OndeEventProto.newBuilder()
                                        .setHash(fillBytes(32, 0xDD))
                                        .setParentHash(fillBytes(32, 0xCC))
                                        .setHlc(1L)
                                        .setSchemaHash(fillBytes(32, 0x22))
                                        .setProducerKeyFingerprint(fillBytes(32, 0x33))
                                        .setPayload(ByteString.copyFromUtf8("a"))
                                        .setSignature(ByteString.copyFromUtf8("s"))
                                        .build())
                        .setNextHash(fillBytes(32, 0xDD))
                        .build();
        assertThat(PullResponse.parseFrom(response.toByteArray())).isEqualTo(response);

        HeartbeatRequest hbReq =
                HeartbeatRequest.newBuilder().setNodeId("node-1").setHlc(99L).build();
        assertThat(HeartbeatRequest.parseFrom(hbReq.toByteArray())).isEqualTo(hbReq);

        HeartbeatResponse hbResp = HeartbeatResponse.newBuilder().setServerHlc(101L).build();
        assertThat(HeartbeatResponse.parseFrom(hbResp.toByteArray())).isEqualTo(hbResp);
    }

    @Test
    void grpcServiceStubsAreGenerated() {
        // Reference the generated gRPC class — this fails to compile if the
        // grpc-java code generator did not run.
        assertThat(OndeNodeServiceGrpc.SERVICE_NAME).isEqualTo("io.onde.proto.OndeNodeService");
        assertThat(OndeNodeServiceGrpc.getAppendMethod().getFullMethodName())
                .isEqualTo("io.onde.proto.OndeNodeService/Append");
        assertThat(OndeNodeServiceGrpc.getReplicateMethod().getFullMethodName())
                .isEqualTo("io.onde.proto.OndeNodeService/Replicate");
        assertThat(OndeNodeServiceGrpc.getPullMethod().getFullMethodName())
                .isEqualTo("io.onde.proto.OndeNodeService/Pull");
        assertThat(OndeNodeServiceGrpc.getHeartbeatMethod().getFullMethodName())
                .isEqualTo("io.onde.proto.OndeNodeService/Heartbeat");
    }
}
