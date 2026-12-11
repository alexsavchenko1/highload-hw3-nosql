import java.io.*;
import java.net.Socket;

public class RateLimiter {

    private static long command(BufferedWriter writer,
                                BufferedReader reader,
                                String command) throws IOException {
        writer.write(command + "\r\n");
        writer.flush();

        String response = reader.readLine();

        if (response == null || !response.startsWith(":")) {
            throw new IOException("Redis response: " + response);
        }

        return Long.parseLong(response.substring(1));
    }

    public static void main(String[] args) throws IOException {

        int users = 100;
        int requestsPerUser = 50;
        int limit = Integer.parseInt(args[0]);
        int window = 60;

        int allowed = 0;
        int rejected = 0;

        String prefix = "rate:" + System.currentTimeMillis() + ":";

        long start = System.nanoTime();

        try (Socket socket = new Socket("127.0.0.1", 6379);
             BufferedReader reader = new BufferedReader(
                     new InputStreamReader(socket.getInputStream()));
             BufferedWriter writer = new BufferedWriter(
                     new OutputStreamWriter(socket.getOutputStream()))) {

            for (int user = 1; user <= users; user++) {
                String key = prefix + user;

                for (int request = 0; request < requestsPerUser; request++) {

                    long count = command(writer, reader, "INCR " + key);

                    if (count == 1) {
                        command(writer, reader, "EXPIRE " + key + " " + window);
                    }

                    if (count <= limit) {
                        allowed++;
                    } else {
                        rejected++;
                    }
                }
            }

            System.out.println("Users: " + users);
            System.out.println("Requests: " + users * requestsPerUser);
            System.out.println("Limit per user: " + limit);
            System.out.println("Window: " + window + " seconds");
            System.out.println("Allowed: " + allowed);
            System.out.println("Rejected: " + rejected);
            System.out.println("TTL: " +
                    command(writer, reader, "TTL " + prefix + users));
        }

        long elapsed = (System.nanoTime() - start) / 1_000_000;

        System.out.println("Elapsed: " + elapsed + " ms");
    }
}
