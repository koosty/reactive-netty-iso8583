package io.github.koosty.iso8583;

import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.jpos.iso.ISOException;
import org.jpos.iso.ISOMsg;
import org.jpos.iso.ISOPackager;
import org.jpos.iso.packager.PostPackager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import reactor.core.publisher.Mono;
import reactor.netty.Connection;
import reactor.netty.tcp.TcpClient;

import java.time.Duration;

@SpringBootTest
class MainTest {
    private static final ISOPackager ISO_PACKAGER = new PostPackager();
    @Test
    void contextLoads(@Value("${server.host:localhost}") String host, @Value("${server.port:8888}") int port) throws ISOException {
        // Assume ISO_PACKAGER is injected or defined
        ISOMsg isoMsg = new ISOMsg();
        isoMsg.setPackager(ISO_PACKAGER);
        isoMsg.set(0, "0100");
        isoMsg.set(2, "1234567890123456");
        isoMsg.set(4, "000000010000");
        isoMsg.set(7, "0907123456");
        byte[] packedMessage = isoMsg.pack();

        Connection connection = TcpClient.create()
                .host(host)
                .port(port)
                .doOnConnected(conn -> conn.addHandlerFirst(new LengthFieldBasedFrameDecoder(65535, 0, 2, 0, 2))
                        .addHandlerFirst(new LengthFieldPrepender(2))) // Add 2-byte length header)
                .handle((nettyInbound, nettyOutbound) -> {
                    return nettyInbound
                            .receive()
                            .asByteArray()
                            .map(bytes -> {
                                ISOMsg msg = new ISOMsg();
                                msg.setPackager(ISO_PACKAGER);
                                try {
                                    msg.unpack(bytes);
                                    msg.dump(System.out, "");
                                    return msg;
                                } catch (ISOException e) {
                                    throw new RuntimeException("Failed to unpack response", e);
                                }
                            }).then();
                })
                .connectNow(Duration.ofSeconds(5));


        // Send message
        connection.outbound()
                .sendByteArray(Mono.just(packedMessage))
                .then()
                .subscribe(null, null, connection::dispose);// Wait for send completion
        // Wait for connection disposal
        connection.onDispose()
                .block();
    }
}
