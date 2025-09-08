package io.github.koosty.iso8583;

import org.jpos.iso.ISOException;
import org.jpos.iso.ISOMsg;
import org.jpos.iso.ISOPackager;
import org.jpos.iso.packager.PostPackager;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import reactor.core.publisher.Mono;
import reactor.netty.NettyOutbound;

/**
 * A simple ISO 8583 server using Spring Boot and Reactor Netty.
 */
@SpringBootApplication
public class Main {
    private static final ISOPackager ISO_PACKAGER = new PostPackager();

    public static void main(String[] args) {
        SpringApplication.run(Main.class, args);
    }

    /**
     * Creates a TCP server factory bean that listens on localhost:2222 and processes incoming ISO 8583 messages.
     * @return the TCP server factory bean
     */
    @Bean
    TcpServerFactoryBean tcpServerFactoryBean(@Value("${server.host:8888}") String host, @Value("${server.port:2222}") int port) {
        return new TcpServerFactoryBean(host, port,
                (inbound, outbound) ->
                        inbound.receive()
                                .asByteArray()
                                .doOnNext(message -> System.out.println("Received: " + message))
                                .doOnError(e -> System.err.println("Server pipeline error: " + e.getMessage()))
                                .flatMap(m -> processMessage(m, outbound))
                                .then()
        );
    }

    private NettyOutbound processMessage(byte[] message, NettyOutbound outbound) {
        ISOMsg isoMsg = new ISOMsg();
        isoMsg.setPackager(ISO_PACKAGER);
        try {
            isoMsg.unpack(message);
            isoMsg.dump(System.out, "");
            isoMsg.set(0, "0110");
            return outbound.sendByteArray(Mono.just(isoMsg.pack()));
        } catch (ISOException e) {
            throw new RuntimeException(e);
        }
    }
}
