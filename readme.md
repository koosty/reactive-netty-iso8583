# reactive-netty-iso8583

A modern, reactive ISO 8583 TCP server built with Java 21, Spring Boot, Reactor Netty, and jPOS.

## Overview
This project implements a TCP server for ISO 8583 financial transaction messages using a reactive, non-blocking architecture. It leverages Spring Boot for configuration and lifecycle management, Reactor Netty for high-performance networking, and jPOS for ISO 8583 message parsing and packing.

## Features
- Reactive, non-blocking TCP server
- Length-prefixed message framing (Netty)
- ISO 8583 message parsing and response (jPOS)
- Spring Boot integration for easy configuration
- Configurable host and port via `application.yaml`
- Example test client included

## Dependencies
- Java 21
- Spring Boot 3.5.x
- Reactor Netty
- jPOS
- JUnit 5 (for testing)

## Configuration
Edit `src/main/resources/application.yaml` to set the server host and port:

```yaml
spring:
  application:
    name: iso8583-server
server:
  host: localhost
  port: 8888
```

## Running the Server
```
./mvnw spring-boot:run
```

## How it Works
- The server listens for TCP connections on the configured host/port.
- Incoming messages are framed using a 2-byte length prefix.
- Each message is parsed as ISO 8583, logged, and a response is sent back.
- The response message type is set to 0110 (response to 0100 authorization request).

## Testing
A test client is provided in `MainTest.java` that:
- Connects to the server
- Sends a sample ISO 8583 message
- Receives and prints the response

Run tests with:
```
./mvnw test
```

## License
MIT
