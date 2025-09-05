package org.example.websocket.client;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;
import java.util.Scanner;

/**
 * @author Administrator
 */
public class WebSocketClientApp extends WebSocketClient {

    public WebSocketClientApp(URI serverURI) {
        super(serverURI);
    }

    @Override
    public void onOpen(ServerHandshake serverHandshake) {
        System.out.println("Connected to server");
        send("Hello WebSocket Server");
    }



    @Override
    public void onMessage(String message) {
        System.out.println("Received message: " + message);
    }

    @Override
    public void onClose(int code, String reason, boolean remote) {
        System.out.println("Closed with exit code " + code + " and reason: " + reason);
    }

    @Override
    public void onError(Exception ex) {
        ex.printStackTrace();
    }

    public static void main(String[] args) throws Exception {
        WebSocketClientApp client = new WebSocketClientApp(new URI("ws://localhost:8080/websocket"));
        client.connect();
        Scanner in = new Scanner(System.in);

        while(true){
            String str = in.next();
            if("exit".equals(str)){
                client.close();
                break;
            }else{
                System.out.println();
                client.send(str);
            }
        }
    }
}
