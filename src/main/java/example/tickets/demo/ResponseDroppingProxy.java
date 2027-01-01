package example.tickets.demo;

import example.tickets.InfrastructureException;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Sits between a producer and Kafka, and can lose one acknowledgement: Kafka stores the record, but the producer sees
 * only a closed connection and has to send it again.
 *
 * <p>Requests and responses both start with their length, and a request continues with its type. Nothing else of
 * Kafka's protocol is read here. Kafka answers the requests of one connection in order, so they are passed on one at a
 * time. This relies on every request having a response, which is true unless a producer uses {@code acks=0}.
 */
public final class ResponseDroppingProxy implements AutoCloseable {

    private static final short PRODUCE = 0;

    private final InetSocketAddress kafka;
    private final ServerSocket server;
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean armed = new AtomicBoolean();

    public ResponseDroppingProxy(int port, InetSocketAddress kafka) {
        this.kafka = kafka;
        try {
            server = new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
        } catch (IOException e) {
            throw new InfrastructureException("Cannot listen on port " + port, e);
        }
        Thread.ofVirtual().start(this::acceptConnections);
    }

    public String address() {
        return "127.0.0.1:" + server.getLocalPort();
    }

    public void dropNextProduceResponse() {
        armed.set(true);
    }

    /** False once the response has been dropped. */
    public boolean isArmed() {
        return armed.get();
    }

    private void acceptConnections() {
        while (!server.isClosed()) {
            try {
                Socket client = server.accept();
                Thread.ofVirtual().start(() -> forward(client));
            } catch (IOException e) {
                // Closed, or the client has already gone.
            }
        }
    }

    private void forward(Socket client) {
        try (client; var broker = new Socket()) {
            sockets.add(client);
            sockets.add(broker);
            if (server.isClosed()) {
                return; // close() may have missed these two
            }
            broker.connect(kafka, 3_000);
            client.setTcpNoDelay(true);
            broker.setTcpNoDelay(true);
            var fromClient = new DataInputStream(client.getInputStream());
            var toClient = new DataOutputStream(client.getOutputStream());
            var fromBroker = new DataInputStream(broker.getInputStream());
            var toBroker = new DataOutputStream(broker.getOutputStream());
            while (true) {
                byte[] request = readMessage(fromClient);
                writeMessage(toBroker, request);
                byte[] response = readMessage(fromBroker); // Kafka has now handled the request
                if (ByteBuffer.wrap(request).getShort() == PRODUCE && armed.compareAndSet(true, false)) {
                    return; // closes both connections
                }
                writeMessage(toClient, response);
            }
        } catch (IOException e) {
            // One side closed the connection, so the other is closed too. Kafka clients reconnect.
        } finally {
            sockets.removeIf(Socket::isClosed);
        }
    }

    private static byte[] readMessage(DataInputStream in) throws IOException {
        byte[] message = new byte[in.readInt()];
        in.readFully(message);
        return message;
    }

    private static void writeMessage(DataOutputStream out, byte[] message) throws IOException {
        // In one write, so that the length is not sent as a packet of its own.
        out.write(ByteBuffer.allocate(Integer.BYTES + message.length).putInt(message.length).put(message).array());
        out.flush();
    }

    @Override
    public void close() {
        try {
            server.close();
            for (Socket socket : sockets) {
                socket.close();
            }
        } catch (IOException e) {
            throw new IllegalStateException("Cannot close the proxy", e);
        }
    }
}
