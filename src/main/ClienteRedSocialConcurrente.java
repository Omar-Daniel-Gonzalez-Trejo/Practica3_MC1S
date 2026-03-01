package main;

import java.io.*;
import java.net.*;
import java.util.Scanner;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;

public class ClienteRedSocialConcurrente {

    private static final String HOST = "localhost";
    private static final int PUERTO = 5000;

    // Productor–Consumidor
    private static BlockingQueue<String> colaEnvio =
            new LinkedBlockingQueue<>();

    // Exclusión mutua
    private static Lock lockEnvio = new ReentrantLock();

    public static void main(String[] args) throws Exception {

        Socket socket = new Socket(HOST, PUERTO);

        BufferedReader entrada = new BufferedReader(
                new InputStreamReader(socket.getInputStream()));
        PrintWriter salida = new PrintWriter(
                socket.getOutputStream(), true);

        Scanner scanner = new Scanner(System.in);

        // Consumidor (envía mensajes al servidor)
        new Thread(() -> {
            while (true) {
                try {
                    String mensaje = colaEnvio.take();
                    lockEnvio.lock();
                    try {
                        salida.println(mensaje);
                    } finally {
                        lockEnvio.unlock();
                    }
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
        }).start();

        // Receptor
        new Thread(() -> {
            try {
                String respuesta;
                while ((respuesta = entrada.readLine()) != null) {
                    System.out.println("Servidor: " + respuesta);
                }
            } catch (IOException e) {
                System.out.println("Conexión cerrada.");
            }
        }).start();

        // Productor (usuario)
        while (true) {
            System.out.print("Escribe una publicación: ");
            String mensaje = scanner.nextLine();
            colaEnvio.put(mensaje);
        }
    }
}