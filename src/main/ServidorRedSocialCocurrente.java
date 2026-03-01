package main;

import java.io.*;
import java.net.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.*;

public class ServidorRedSocialCocurrente {

    private static final int PUERTO = 5000;

    // Pool para clientes
    private static ExecutorService poolClientes =
            Executors.newCachedThreadPool();

    // Pool para notificaciones (como ejemplo original)
    private static ExecutorService poolNotificaciones =
            Executors.newFixedThreadPool(5);

    // Productor–Consumidor
    private static BlockingQueue<Publicacion> colaPublicaciones =
            new LinkedBlockingQueue<>();

    // Semáforo para limitar publicaciones simultáneas
    private static Semaphore semaforoPublicaciones =
            new Semaphore(20);

    // Exclusión mutua para impresión
    private static Lock lockConsola = new ReentrantLock();

    public static void main(String[] args) throws IOException {

        ServerSocket servidor = new ServerSocket(PUERTO);
        System.out.println("Servidor iniciado...");

        // Consumidor central de publicaciones
        new Thread(() -> {
            while (true) {
                try {
                    Publicacion pub = colaPublicaciones.take();
                    procesarPublicacion(pub);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            }
        }).start();

        while (true) {
            Socket socket = servidor.accept();
            poolClientes.execute(new ManejadorCliente(socket));
        }
    }

    static class Publicacion {
        String mensaje;
        PrintWriter salida;

        Publicacion(String mensaje, PrintWriter salida) {
            this.mensaje = mensaje;
            this.salida = salida;
        }
    }

    static class ManejadorCliente implements Runnable {

        private Socket socket;

        public ManejadorCliente(Socket socket) {
            this.socket = socket;
        }

        @Override
        public void run() {

            try (
                BufferedReader entrada = new BufferedReader(
                        new InputStreamReader(socket.getInputStream()));
                PrintWriter salida = new PrintWriter(
                        socket.getOutputStream(), true)
            ) {

                String mensaje;

                while ((mensaje = entrada.readLine()) != null) {

                    semaforoPublicaciones.acquire(); // controla carga

                    colaPublicaciones.put(
                            new Publicacion(mensaje, salida));
                }

            } catch (Exception e) {
                System.out.println("Cliente desconectado.");
            }
        }
    }

    private static void procesarPublicacion(Publicacion pub) {

        String[] seguidores = {"Ana", "Luis", "Carlos", "Marta"};

        for (String seguidor : seguidores) {

            final String seg = seguidor;
            final String mensaje = pub.mensaje;

            poolNotificaciones.execute(() -> {

                lockConsola.lock();
                try {
                    System.out.println("Notificando a " + seg +
                            " sobre: " + mensaje);
                } finally {
                    lockConsola.unlock();
                }

                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    e.printStackTrace();
                }
            });
        }

        pub.salida.println("Publicación procesada correctamente.");
        semaforoPublicaciones.release();
    }
}