import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;

public class EventGenerator {

    public static void main(String[] args) throws IOException {

        String[] types = {
                "view",
                "click",
                "add_to_cart",
                "purchase",
                "refund"
        };

        try (BufferedWriter writer =
                     Files.newBufferedWriter(Paths.get(args[0]))) {

            for (int i = 1; i <= 5_000_000; i++) {

                if (i % 10_000 == 0) {
                    writer.write("broken_line");
                    writer.newLine();
                    continue;
                }

                String event = i + ","
                        + (i % 100_000 + 1) + ","
                        + types[i % types.length] + ","
                        + "2026-12-01T12:00:00Z" + ","
                        + (i % 10_000) + ".25";

                writer.write(event);
                writer.newLine();
            }
        }

        System.out.println("Generation completed");
    }
}
