package io.github.koosty.iso8583;

import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.context.SmartLifecycle;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.NettyInbound;
import reactor.netty.NettyOutbound;
import reactor.netty.tcp.TcpServer;

import java.util.function.BiFunction;

/**
 * A FactoryBean that creates and manages a Reactor Netty TCP server with length-field-based framing.
 * The server is started and stopped in accordance with the Spring lifecycle.
 */
public class TcpServerFactoryBean implements FactoryBean<DisposableServer>, SmartLifecycle {
    private DisposableServer disposableServer;
    private final TcpServer tcpServer;
    private boolean isRunning = false;

    /**
     * Constructs a TcpServerFactoryBean.
     *
     * @param host    the host to bind the server to
     * @param port    the port to bind the server to
     * @param handler a BiFunction that handles incoming connections
     */
    public TcpServerFactoryBean(String host, int port, BiFunction<NettyInbound, NettyOutbound, Mono<Void>> handler) {
        tcpServer = TcpServer.create()
                .host(host)
                .port(port)
                .doOnConnection(conn ->
                        conn.addHandlerFirst(new LengthFieldBasedFrameDecoder(
                                65535, // maxFrameLength
                                0,     // lengthFieldOffset
                                2,     // lengthFieldLength (2 bytes)
                                0,     // lengthAdjustment
                                2      // initialBytesToStrip (strip the header)
                        )).addHandlerFirst(new LengthFieldPrepender(2))
                )
                .handle(handler);
    }

    /**
     * Returns the created DisposableServer instance.
     *
     * @return the DisposableServer instance
     * @throws Exception if an error occurs during server creation
     */
    @Override
    public DisposableServer getObject() throws Exception {
        return disposableServer;
    }

    /**
     * Returns the type of object created by this FactoryBean.
     *
     * @return the class type of DisposableServer
     */
    @Override
    public Class<?> getObjectType() {
        return DisposableServer.class;
    }

    /**
     * Starts the TCP server.
     */
    @Override
    public void start() {
        disposableServer = tcpServer.bindNow();
        isRunning = true;
        doStart(disposableServer);
    }

    /**
     * Stops the TCP server.
     */
    @Override
    public void stop() {
        disposableServer.disposeNow();
        disposableServer = null;
        isRunning = false;
    }

    /**
     * Checks if the TCP server is running.
     *
     * @return true if the server is running, false otherwise
     */
    @Override
    public boolean isRunning() {
        return isRunning;
    }

    private void doStart(DisposableServer disposableServer){
        Thread awaitThread = new Thread("server") {
            @Override
            public void run() {
                disposableServer.onDispose().block();
            }
        };
        awaitThread.setContextClassLoader(getClass().getClassLoader());
        awaitThread.setDaemon(false);
        awaitThread.start();
        System.out.println("Server started on port: " + disposableServer.port());
    }
}
